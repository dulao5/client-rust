// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::sync::atomic;
use std::sync::atomic::AtomicU8;
use std::sync::Arc;
use std::time::Duration;

use log::debug;

use super::apply_read_context;
use super::OwnedReadContext;
use super::Transaction;
use super::TransactionOptions;
use super::TransactionStatus;
use crate::backoff::Backoff;
use crate::metrics::BackoffType;
use crate::pd::PdClient;
use crate::pd::PdRpcClient;
use crate::proto::errorpb;
use crate::proto::kvrpcpb;
use crate::proto::pdpb::Timestamp;
use crate::region::RegionWithLeader;
use crate::request::plan::check_store_liveness;
use crate::request::plan::grpc_error_action;
use crate::request::plan::is_deadline_exceeded_server_is_busy;
use crate::request::plan::is_grpc_deadline_exceeded;
use crate::request::plan::is_grpc_error;
use crate::request::plan::load_selector_store_labels;
use crate::request::plan::not_leader_hint_is_unreachable;
use crate::request::plan::GrpcErrorAction;
use crate::request::plan::ReadTimeout;
use crate::request::replica::ReplicaRead;
use crate::request::replica::ReplicaSelector;
use crate::request::replica::SelectedReplica;
use crate::request::EncodeKeyspace;
use crate::request::KeyMode;
use crate::request::Keyspace;
use crate::request::Plan;
use crate::request::PlanBuilder;
use crate::request::RetryOptions;
use crate::request::TruncateKeyspace;
use crate::store::is_leader_peer;
use crate::store::patch_request_source;
use crate::store::HasRegionError;
use crate::store::Liveness;
use crate::store::RegionStore;
use crate::store::RequestSourceState;
use crate::timestamp::TimestampExt;
use crate::transaction::buffer::MutationIterator;
use crate::transaction::requests::new_scan_request as raw_new_scan_request;
use crate::transaction::resolve_locks_with_expiry;
use crate::transaction::LockBackoff;
use crate::transaction::snapshot_read::SnapshotRead;
use crate::transaction::ReadLockHints;
use crate::BoundRange;
use crate::Error;
use crate::Key;
use crate::KvPair;
use crate::Result;
use crate::Value;

/// Options controlling a streaming transactional range scan ([`KVScanner`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanOptions {
    /// Scan keys in descending order when `true` (covering `[lower_bound, upper_bound)`).
    pub reverse: bool,
    /// Number of pairs requested per page RPC. Values `<= 1` fall back to `256`.
    pub batch_size: u32,
    /// Return only keys (`ScanRequest.key_only`).
    pub key_only: bool,
    /// Sample step (`ScanRequest.sample_step`); skips `sample_step - 1` keys after each returned key.
    pub sample_step: u32,
    /// Skip filling TiKV block cache (`Context.not_fill_cache`).
    pub not_fill_cache: bool,
    /// Optional per-page scan read deadline (`Context.max_execution_duration_ms` and first-attempt
    /// timeout). Unlike `get` / `batch_get`, scans default to `None` and do not inherit
    /// `TransactionOptions::read_timeout` (matching client-go `scan.go:265`); set this explicitly
    /// to enforce a per-page scan timeout.
    pub read_timeout: Option<Duration>,
    /// Task identifier forwarded in `Context.task_id`.
    pub task_id: u64,
    /// Resource group tag forwarded in `Context.resource_group_tag`.
    pub resource_group_tag: Vec<u8>,
    /// Resource group name forwarded in `Context.resource_control_context.resource_group_name`.
    pub resource_group_name: String,
    /// Optional explicit override for `Context.resource_control_context.override_priority`
    /// (`0` falls back to `TransactionOptions::override_priority`).
    pub override_priority: u64,
    /// Optional override for `Context.priority` (falls back to `TransactionOptions::priority` when `None`).
    pub priority: Option<kvrpcpb::CommandPri>,
    /// Optional override for `Context.isolation_level` (falls back to
    /// `TransactionOptions::isolation_level` when `None`).
    pub isolation_level: Option<kvrpcpb::IsolationLevel>,
    /// Optional override for `Context.request_source` (falls back to `TransactionOptions::request_source` when `None`).
    pub request_source: Option<String>,
    /// Optional override for replica-read routing (falls back to
    /// `TransactionOptions::replica_read` when `None`).
    pub replica_read: Option<ReplicaRead>,
}

impl Default for ScanOptions {
    fn default() -> Self {
        Self {
            reverse: false,
            batch_size: SCANNER_BATCH_SIZE,
            key_only: false,
            sample_step: 0,
            not_fill_cache: false,
            read_timeout: None,
            task_id: 0,
            resource_group_tag: Vec::new(),
            resource_group_name: String::new(),
            override_priority: 0,
            priority: None,
            isolation_level: None,
            request_source: None,
            replica_read: None,
        }
    }
}

impl ScanOptions {
    /// Create a default [`ScanOptions`] (forward scan, batch size 256).
    pub fn new() -> Self {
        Self::default()
    }

    /// Set whether to scan in reverse (descending) key order.
    #[must_use]
    pub fn reverse(mut self, reverse: bool) -> Self {
        self.reverse = reverse;
        self
    }

    // go: client-go txnsnapshot.KVSnapshot.SetScanBatchSize L2
    /// Set the scan batch size per page RPC (values `<= 1` fall back to `256`).
    #[must_use]
    pub fn batch_size(mut self, batch_size: u32) -> Self {
        self.batch_size = batch_size;
        self
    }

    // go: client-go txnsnapshot.KVSnapshot.SetKeyOnly L2
    /// Set whether TiKV may omit values (`ScanRequest.key_only`).
    #[must_use]
    pub fn key_only(mut self, key_only: bool) -> Self {
        self.key_only = key_only;
        self
    }

    // go: client-go txnsnapshot.KVSnapshot.SetSampleStep L2
    /// Set `ScanRequest.sample_step`.
    #[must_use]
    pub fn sample_step(mut self, sample_step: u32) -> Self {
        self.sample_step = sample_step;
        self
    }

    /// Set `Context.not_fill_cache`.
    #[must_use]
    pub fn not_fill_cache(mut self, not_fill_cache: bool) -> Self {
        self.not_fill_cache = not_fill_cache;
        self
    }

    /// Set the first-attempt per-page scan timeout (`Context.max_execution_duration_ms`).
    ///
    /// Unlike `get` / `batch_get`, scans do not inherit `TransactionOptions::read_timeout`
    /// (matching client-go `scan.go:265`) and default to `None` unless opted in here.
    #[must_use]
    pub fn read_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.read_timeout = timeout.filter(|d| !d.is_zero());
        self
    }

    /// Set `Context.task_id`.
    #[must_use]
    pub fn task_id(mut self, task_id: u64) -> Self {
        self.task_id = task_id;
        self
    }

    /// Set `Context.resource_group_tag`.
    #[must_use]
    pub fn resource_group_tag(mut self, tag: impl Into<Vec<u8>>) -> Self {
        self.resource_group_tag = tag.into();
        self
    }

    /// Set `Context.resource_control_context.resource_group_name`.
    #[must_use]
    pub fn resource_group_name(mut self, name: impl Into<String>) -> Self {
        self.resource_group_name = name.into();
        self
    }

    /// Set `Context.resource_control_context.override_priority` (`0` inherits transaction default).
    #[must_use]
    pub fn override_priority(mut self, priority: u64) -> Self {
        self.override_priority = priority;
        self
    }

    /// Override `Context.priority` for this scan.
    #[must_use]
    pub fn priority(mut self, priority: Option<kvrpcpb::CommandPri>) -> Self {
        self.priority = priority;
        self
    }

    /// Override `Context.isolation_level` for this scan.
    #[must_use]
    pub fn isolation_level(mut self, isolation_level: Option<kvrpcpb::IsolationLevel>) -> Self {
        self.isolation_level = isolation_level;
        self
    }

    /// Override `Context.request_source` for this scan.
    #[must_use]
    pub fn request_source(mut self, source: Option<String>) -> Self {
        self.request_source = source.filter(|s| !s.is_empty());
        self
    }

    /// Override replica-read routing (`Leader`, `Follower`, `Mixed`, `PreferLeader`, and
    /// optional store label filters) for this scan.
    #[must_use]
    pub fn replica_read(mut self, replica_read: Option<ReplicaRead>) -> Self {
        self.replica_read = replica_read;
        self
    }

    /// Return the normalized batch size (`256` when `batch_size <= 1`).
    pub fn effective_batch_size(&self) -> u32 {
        normalize_batch_size(self.batch_size)
    }
}

/// Outcome of fetching one scan page via [`KVScanner::next_page`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageStatus {
    /// A scan RPC executed (its page buffer may contain zero or more pairs).
    Fetched {
        /// Number of raw pairs returned by the RPC before bounds checks and per-pair lock handling.
        raw_pairs: usize,
        /// Whether additional page RPCs may still be required to finish the range.
        has_more_pages: bool,
    },
    /// The scanner already reached end-of-range; no RPC was issued.
    Exhausted,
}

#[derive(Clone, Debug)]
struct BufferedScanPair {
    key: Key,
    value: Value,
    error: Option<Box<kvrpcpb::KeyError>>,
}

/// Owned, configurable forward/reverse streaming TiKV scanner with `O(batch_size)` memory.
///
/// Created via [`Snapshot::into_scanner`](crate::Snapshot::into_scanner),
/// [`Snapshot::scanner_with_options`](crate::Snapshot::scanner_with_options), or
/// [`TransactionClient::scanner`](crate::TransactionClient::scanner). Unlike [`Scanner`], it does
/// not borrow any snapshot or transaction, so callers holding a [`Snapshot`](crate::Snapshot)
/// behind a mutex can construct the scanner (0 RPCs at construction), drop the lock, and stream
/// pairs or pages asynchronously.
///
/// Owned scanners snapshot the transaction's status at creation and are intended for read-only
/// snapshots: an owned scanner created from an active writable [`Transaction`](crate::Transaction)
/// will not automatically reject reads after the parent commits or rolls back.
pub struct KVScanner<PdC: PdClient = PdRpcClient> {
    status: Arc<AtomicU8>,
    pd_client: Arc<PdC>,
    keyspace: Keyspace,
    // go: client-go txnsnapshot.Scanner.startTS L1
    timestamp: Timestamp,
    retry_options: RetryOptions,
    lock_hints: ReadLockHints,
    read_context: OwnedReadContext,
    runtime_stats: Option<Arc<crate::SnapshotRuntimeStats>>,
    rpc_target_observer: Option<crate::RpcTargetObserver>,
    rpc_trace_observer: Option<crate::RpcTraceObserver>,
    source_stmt: Option<crate::SourceStmtInfo>,
    read_timeout: Option<Duration>,
    point_get_read_timeout: Option<Duration>,
    batch_size: u32,
    key_only: bool,
    sample_step: u32,
    reverse: bool,
    lower_bound: Key,
    upper_bound: Option<Key>,
    next_start: Key,
    next_end: Option<Key>,
    cache: VecDeque<BufferedScanPair>,
    eof: bool,
    valid: bool,
}

struct ScanRegionError {
    region_store: RegionStore,
    error: errorpb::Error,
    target: SelectedReplica,
}

enum ScanRoundOutcome {
    Page(Box<kvrpcpb::ScanResponse>),
    RegionError(Box<ScanRegionError>),
    RetrySameRegion,
    RetrySameRegionBackoff {
        error: Error,
        backoff_type: BackoffType,
    },
    ReloadRegion {
        region: Box<RegionWithLeader>,
        error: Error,
        invalidate: bool,
    },
    ReloadRegionBackoff {
        region: Box<RegionWithLeader>,
        error: Error,
        backoff_type: BackoffType,
    },
}

impl<PdC: PdClient> KVScanner<PdC> {
    // go: client-go txnsnapshot.newScanner L2
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        pd_client: Arc<PdC>,
        keyspace: Keyspace,
        timestamp: Timestamp,
        txn_options: &TransactionOptions,
        lock_hints: ReadLockHints,
        runtime_stats: Option<Arc<crate::SnapshotRuntimeStats>>,
        rpc_target_observer: Option<crate::RpcTargetObserver>,
        rpc_trace_observer: Option<crate::RpcTraceObserver>,
        source_stmt: Option<crate::SourceStmtInfo>,
        status: Arc<AtomicU8>,
        range: BoundRange,
        scan_options: ScanOptions,
    ) -> Self {
        let (lower_bound, upper_bound) = range.into_keys();
        let range_empty = upper_bound
            .as_ref()
            .is_some_and(|end| !end.is_empty() && &lower_bound >= end);

        let batch_size = scan_options.effective_batch_size();
        // Match client-go scan.go:265: scan pages do not inherit TransactionOptions::read_timeout;
        // only explicit ScanOptions::read_timeout applies to ScanRequest, while single-key lock
        // resolution via point get (`resolveCurrentLock`) still uses TransactionOptions::read_timeout.
        let read_timeout = scan_options.read_timeout.filter(|d| !d.is_zero());
        let point_get_read_timeout = txn_options.read_timeout;
        let priority = scan_options.priority.or(txn_options.priority);
        let isolation_level = scan_options.isolation_level.or(txn_options.isolation_level);
        let request_source = scan_options
            .request_source
            .filter(|s| !s.is_empty())
            .or_else(|| txn_options.request_source.clone());
        let not_fill_cache = scan_options.not_fill_cache || txn_options.not_fill_cache;
        let task_id = if scan_options.task_id != 0 {
            scan_options.task_id
        } else {
            txn_options.task_id
        };
        let resource_group_tag = if !scan_options.resource_group_tag.is_empty() {
            scan_options.resource_group_tag
        } else {
            txn_options.resource_group_tag.clone()
        };
        let resource_group_name = if !scan_options.resource_group_name.is_empty() {
            scan_options.resource_group_name
        } else {
            txn_options.resource_group_name.clone()
        };
        let override_priority = if scan_options.override_priority != 0 {
            scan_options.override_priority
        } else {
            txn_options.override_priority
        };
        let replica_read = scan_options
            .replica_read
            .unwrap_or_else(|| txn_options.replica_read.clone());

        let read_context = OwnedReadContext {
            priority,
            isolation_level,
            request_source,
            not_fill_cache,
            task_id,
            resource_group_tag,
            resource_group_name,
            override_priority,
            replica_read,
            // client-go's `Scanner` never sends stale reads (txnsnapshot/scan.go:245).
            stale_read: false,
        };

        KVScanner {
            status,
            pd_client,
            keyspace,
            timestamp,
            retry_options: txn_options.retry_options.clone(),
            lock_hints,
            read_context,
            runtime_stats,
            rpc_target_observer,
            rpc_trace_observer,
            source_stmt,
            read_timeout,
            point_get_read_timeout,
            batch_size,
            key_only: scan_options.key_only,
            sample_step: scan_options.sample_step,
            reverse: scan_options.reverse,
            next_start: lower_bound.clone(),
            next_end: upper_bound.clone(),
            lower_bound,
            upper_bound,
            cache: VecDeque::new(),
            eof: range_empty,
            valid: true,
        }
    }

    pub(crate) fn from_transaction(
        txn: &Transaction<PdC>,
        range: BoundRange,
        options: ScanOptions,
    ) -> Self {
        let status = match txn.get_status() {
            // Owned read-only scanners survive dropping the parent Snapshot/Transaction.
            TransactionStatus::ReadOnly => {
                Arc::new(AtomicU8::new(TransactionStatus::ReadOnly as u8))
            }
            other => Arc::new(AtomicU8::new(other as u8)),
        };
        Self::new(
            txn.rpc.clone(),
            txn.keyspace,
            txn.timestamp.clone(),
            &txn.options,
            txn.lock_hints.clone(),
            txn.runtime_stats.clone(),
            txn.rpc_target_observer.clone(),
            txn.rpc_trace_observer.clone(),
            txn.source_stmt.clone(),
            status,
            range,
            options,
        )
    }

    fn from_borrowed_transaction(
        txn: &Transaction<PdC>,
        range: BoundRange,
        options: ScanOptions,
    ) -> Self {
        Self::new(
            txn.rpc.clone(),
            txn.keyspace,
            txn.timestamp.clone(),
            &txn.options,
            txn.lock_hints.clone(),
            txn.runtime_stats.clone(),
            txn.rpc_target_observer.clone(),
            txn.rpc_trace_observer.clone(),
            txn.source_stmt.clone(),
            txn.status.clone(),
            range,
            options,
        )
    }

    // go: client-go txnsnapshot.Scanner.Valid L1
    /// Return whether the scanner is still valid (not closed, exhausted, or failed).
    pub fn is_valid(&self) -> bool {
        self.valid
    }

    /// Return whether more page RPCs may be needed after draining buffered pairs.
    pub fn has_more_pages(&self) -> bool {
        self.valid && !self.eof
    }

    /// Return the number of buffered pairs remaining in the current page.
    pub fn current_page_remaining(&self) -> usize {
        self.cache.len()
    }

    /// Return `true` if the next buffered pair carries a per-pair error requiring remote resolution.
    pub fn next_pair_needs_lock_resolution(&self) -> bool {
        self.cache.front().is_some_and(|pair| pair.error.is_some())
    }

    // go: client-go txnsnapshot.Scanner.Close L1
    /// Close and invalidate the scanner, releasing any buffered page entries immediately.
    pub fn close(&mut self) {
        self.cache.clear();
        self.eof = true;
        self.valid = false;
    }

    // go: client-go txnsnapshot.Scanner.Key L3
    // go: client-go txnsnapshot.Scanner.Next L2
    // go: client-go txnsnapshot.Scanner.Value L3
    /// Advance to the next pair in scan order, fetching pages lazily from TiKV as needed.
    ///
    /// Returns `Ok(None)` upon reaching EOF and invalidates the scanner. Calling `next` again after
    /// EOF, cancellation via [`KVScanner::close`], or an error returns an invalid-scanner error.
    pub async fn next(&mut self) -> Result<Option<KvPair>> {
        if !self.valid {
            return Err(invalid_scanner_error());
        }
        loop {
            match self.next_in_page().await {
                Ok(Some(pair)) => return Ok(Some(pair)),
                Ok(None) => {}
                Err(err) => {
                    self.valid = false;
                    return Err(err);
                }
            }
            match self.next_page().await {
                Ok(PageStatus::Fetched { .. }) => continue,
                Ok(PageStatus::Exhausted) => {
                    self.valid = false;
                    return Ok(None);
                }
                Err(err) => {
                    self.valid = false;
                    return Err(err);
                }
            }
        }
    }

    /// Consume the next pair from the already-fetched page buffer without issuing a new scan RPC.
    ///
    /// If a buffered pair carries a per-pair lock (`pair.error`), resolves it with a single-key
    /// `Get` and skips the pair if the resolved value is absent or empty (including when
    /// `key_only` is enabled), matching client-go `resolveCurrentLock`. Returns `Ok(None)` when
    /// the current page buffer is empty or the stream hit its key bound.
    pub async fn next_in_page(&mut self) -> Result<Option<KvPair>> {
        if !self.valid {
            return Err(invalid_scanner_error());
        }
        while let Some(pair) = self.cache.pop_front() {
            let out_of_range = if !self.reverse {
                self.upper_bound
                    .as_ref()
                    .is_some_and(|end| !end.is_empty() && pair.key >= *end)
            } else {
                !self.lower_bound.is_empty() && pair.key < self.lower_bound
            };
            if out_of_range {
                self.cache.clear();
                self.eof = true;
                return Ok(None);
            }

            if let Some(key_err) = pair.error {
                if key_err.locked.is_none() {
                    self.cache.clear();
                    self.valid = false;
                    return Err(Error::KeyError(key_err));
                }
                match self.resolve_current_lock(pair.key.clone()).await {
                    Ok(Some(value)) if !value.is_empty() => {
                        return Ok(Some(KvPair::new(pair.key, value)));
                    }
                    Ok(_) => continue,
                    Err(err) => {
                        self.cache.clear();
                        self.valid = false;
                        return Err(err);
                    }
                }
            }

            return Ok(Some(KvPair::new(pair.key, pair.value)));
        }
        Ok(None)
    }

    /// Execute at most one page `ScanRequest` RPC and replace the internal page buffer.
    ///
    /// Precondition: all buffered pairs from the current page must be drained
    /// (`current_page_remaining() == 0`) before calling `next_page`. Calling `next_page` while
    /// pairs remain returns an error without discarding buffered pairs or invalidating the scanner.
    ///
    /// Returns [`PageStatus::Exhausted`] without sending an RPC when already at EOF. Empty pages
    /// returned by TiKV return [`PageStatus::Fetched`] so callers can run per-RPC checks (such as
    /// GC safepoint visibility) on every response.
    pub async fn next_page(&mut self) -> Result<PageStatus> {
        if !self.valid {
            return Err(invalid_scanner_error());
        }
        if !self.cache.is_empty() {
            return Err(Error::StringError(
                "next_page called with unconsumed pairs in current page".to_owned(),
            ));
        }
        if let Err(err) = self.check_allow_operation() {
            self.valid = false;
            return Err(err);
        }
        if self.eof {
            return Ok(PageStatus::Exhausted);
        }

        match self.fetch_remote_page().await {
            Ok((pairs, raw_pairs)) => {
                self.cache = pairs;
                Ok(PageStatus::Fetched {
                    raw_pairs,
                    has_more_pages: !self.eof,
                })
            }
            Err(err) => {
                self.valid = false;
                Err(err)
            }
        }
    }

    // go: client-go txnsnapshot.Scanner.resolveCurrentLock L2
    async fn resolve_current_lock(&self, key: Key) -> Result<Option<Value>> {
        let encoded_key = key.encode_keyspace(self.keyspace, KeyMode::Txn);
        let read = SnapshotRead {
            rpc: self.pd_client.clone(),
            keyspace: self.keyspace,
            timestamp: self.timestamp.clone(),
            retry_options: self.retry_options.for_read(),
            hints: self.lock_hints.clone(),
            read_timeout: self.point_get_read_timeout,
            read_ctx: self.read_context.clone(),
            runtime_stats: self.runtime_stats.clone(),
            rpc_target_observer: self.rpc_target_observer.clone(),
            rpc_trace_observer: self.rpc_trace_observer.clone(),
            source_stmt: self.source_stmt.clone(),
        };
        read.get(encoded_key).await
    }

    // go: client-go txnsnapshot.Scanner.getData L2
    /// Fetch one TiKV page, scanning a single currently located region with retries for region
    /// errors and response-level locks, while preserving per-pair errors.
    async fn fetch_remote_page(&mut self) -> Result<(VecDeque<BufferedScanPair>, usize)> {
        let keyspace = self.keyspace;
        // One budget per page, matching client-go `Scanner.getData` (`scannerNextMaxBackoff`,
        // txnsnapshot/scan.go:115), shared by region retries and response-level lock resolution.
        let retry_options = self.retry_options.for_read();
        let mut region_backoff = retry_options.region_backoff.clone();
        let mut lock_backoff = LockBackoff::new(retry_options.lock_backoff);
        let page_read_timeout = self.read_timeout.map(|d| ReadTimeout::new(d, false));
        let mut is_retry_request = false;
        // client-go `readType`, kept across this page's attempts (`scan.go:207`).
        let mut request_source = RequestSourceState::default();
        let mut trace_send_seq = 0u64;
        let mut trace_attempt = 0u32;
        let mut resolving_guard: Option<crate::transaction::ResolvingLocksGuard<PdC>> = None;

        'locate: loop {
            let (enc_lower, enc_upper) = if !self.reverse {
                encode_txn_bounds(&self.next_start, self.upper_bound.as_ref(), keyspace)
            } else {
                encode_txn_bounds(&self.lower_bound, self.next_end.as_ref(), keyspace)
            };

            let region_res = if !self.reverse {
                self.pd_client
                    .region_for_key(&Key::from(enc_lower.clone()))
                    .await
            } else {
                self.pd_client
                    .region_for_end_key(&Key::from(enc_upper.clone()))
                    .await
            };
            let region = match region_res {
                Ok(region) => region,
                Err(err) if err.is_pd_rpc_error() => {
                    region_backoff
                        .backoff(crate::metrics::BackoffType::PdRpc, err)
                        .await?;
                    continue 'locate;
                }
                Err(err) => return Err(err),
            };

            let (req_lower, req_upper) = if !self.reverse {
                let region_end = region.region.end_key.clone();
                let span_end =
                    if region_end.is_empty() || (!enc_upper.is_empty() && region_end > enc_upper) {
                        enc_upper.clone()
                    } else {
                        region_end
                    };
                (enc_lower.clone(), span_end)
            } else {
                let region_start = region.region.start_key.clone();
                let span_start = if region_start.is_empty()
                    || (!enc_lower.is_empty() && enc_lower > region_start)
                {
                    enc_lower.clone()
                } else {
                    region_start
                };
                (span_start, enc_upper.clone())
            };

            let mut selector = ReplicaSelector::new_with_mode(
                region.clone(),
                true,
                self.read_context.replica_read.clone(),
            );
            load_selector_store_labels(&*self.pd_client, &mut selector).await;

            if trace_send_seq == 0 && self.rpc_trace_observer.is_some() {
                trace_send_seq = crate::util::exec_details::next_rpc_trace_send_seq();
                trace_attempt = 0;
            }

            let mut response = 'attempt: loop {
                match self
                    .scan_round(
                        &mut selector,
                        &region,
                        &req_lower,
                        &req_upper,
                        &page_read_timeout,
                        &mut is_retry_request,
                        &mut request_source,
                        &mut trace_send_seq,
                        &mut trace_attempt,
                    )
                    .await?
                {
                    ScanRoundOutcome::Page(response) => {
                        // Outer post-lock retries build a fresh ScanRequest with `is_retry_request = false`
                        // (`scan.go:245-259`).
                        is_retry_request = false;
                        break 'attempt *response;
                    }
                    ScanRoundOutcome::RetrySameRegion => {
                        is_retry_request = true;
                        continue 'attempt;
                    }
                    ScanRoundOutcome::RetrySameRegionBackoff {
                        error,
                        backoff_type,
                    } => {
                        region_backoff.backoff(backoff_type, error).await?;
                        is_retry_request = true;
                        continue 'attempt;
                    }
                    ScanRoundOutcome::ReloadRegion {
                        region: err_region,
                        error,
                        invalidate,
                    } => {
                        self.retry_region_client_error(
                            &err_region,
                            &mut region_backoff,
                            error,
                            invalidate,
                        )
                        .await?;
                        is_retry_request = false;
                        trace_send_seq = 0;
                        trace_attempt = 0;
                        continue 'locate;
                    }
                    ScanRoundOutcome::ReloadRegionBackoff {
                        region: err_region,
                        error,
                        backoff_type,
                    } => {
                        self.pd_client
                            .invalidate_region_cache(err_region.ver_id())
                            .await;
                        region_backoff.backoff(backoff_type, error).await?;
                        is_retry_request = false;
                        trace_send_seq = 0;
                        trace_attempt = 0;
                        continue 'locate;
                    }
                    ScanRoundOutcome::RegionError(region_err) => {
                        let ScanRegionError {
                            region_store,
                            error,
                            target,
                        } = *region_err;
                        if target.is_fallback
                            && target.replica_read
                            && error.flashback_in_progress.is_some()
                            && selector.leader_has_deadline()
                            && selector.can_retry_leader_on_flashback(|store_id| {
                                self.pd_client
                                    .store_liveness()
                                    .map_or(Liveness::Reachable, |l| l.get(store_id))
                            })
                        {
                            selector.clear_deadline_for_retry();
                            selector.switch_to_leader_mode();
                            is_retry_request = true;
                            continue 'attempt;
                        }
                        let non_leader_busy =
                            error.server_is_busy.is_some() && selector.is_non_leader_mode();
                        let deadline_fallback_busy = error.server_is_busy.is_some()
                            && target.is_fallback
                            && selector.has_deadline_error();
                        if deadline_fallback_busy {
                            selector.clear_deadline_for_retry();
                        } else if non_leader_busy {
                            if selector.has_deadline_error() {
                                selector.clear_deadline_for_retry();
                            } else {
                                selector.reset_round();
                            }
                        }
                        let in_place_region_err = error.read_index_not_ready.is_some()
                            || error.proposal_in_merging_mode.is_some()
                            || error.region_not_initialized.is_some()
                            || error.max_timestamp_not_synced.is_some()
                            || error.disk_full.is_some();
                        let stay_on_region = deadline_fallback_busy
                            || non_leader_busy
                            || in_place_region_err
                            || (error
                                .server_is_busy
                                .as_ref()
                                .is_some_and(|b| b.estimated_wait_ms == 0)
                                && (!target.is_fallback || selector.is_followers_only_round()));
                        // Only region errors that `client-go`'s `RegionRequestSender.onRegionError`
                        // retries internally (`region_request.go:1831, 1958, 1975`) set
                        // `is_retry_request = true`; outer reloads (`EpochNotMatch`, `RegionNotFound`,
                        // `KeyNotInRegion`, `StoreNotMatch`, `NotLeader(None)`) start a fresh
                        // `ScanRequest` with `is_retry_request = false` (`scan.go:245-259`).
                        let next_is_retry = stay_on_region
                            || error
                                .not_leader
                                .as_ref()
                                .is_some_and(|nl| nl.leader.is_some())
                            || error.server_is_busy.is_some()
                            || error.stale_command.is_some();
                        let hint_unreachable =
                            not_leader_hint_is_unreachable(&*self.pd_client, &error);
                        crate::request::plan::retry_on_region_error(
                            self.pd_client.clone(),
                            &mut region_backoff,
                            error,
                            region_store,
                            hint_unreachable,
                            || {},
                        )
                        .await?;
                        if in_place_region_err
                            && selector.is_non_leader_mode()
                            && !selector.has_deadline_error()
                            && !selector.has_untried_candidate(|store_id| {
                                self.pd_client
                                    .store_liveness()
                                    .map_or(Liveness::Reachable, |l| l.get(store_id))
                            })
                        {
                            selector.reset_round();
                        }
                        is_retry_request = next_is_retry;
                        if stay_on_region {
                            continue 'attempt;
                        }
                        if !next_is_retry {
                            trace_send_seq = 0;
                            trace_attempt = 0;
                        }
                        continue 'locate;
                    }
                }
            };

            if let Some(key_err) = response.error.take() {
                let Some(lock) = key_err.locked else {
                    return Err(Error::KeyError(key_err));
                };
                resolving_guard
                    .get_or_insert_with(|| {
                        crate::transaction::ResolvingLocksGuard::new(self.pd_client.clone())
                    })
                    .record_or_update(
                        self.timestamp.version(),
                        std::slice::from_ref(&lock),
                        keyspace,
                    );
                let found = resolve_locks_with_expiry(
                    vec![lock],
                    self.timestamp.clone(),
                    self.pd_client.clone(),
                    keyspace,
                    retry_options.region_backoff.clone(),
                    self.rpc_target_observer.clone(),
                    self.rpc_trace_observer.clone(),
                    self.source_stmt.clone(),
                )
                .await?;
                if !found.live.is_empty() {
                    lock_backoff
                        .wait_or_exhausted(
                            found.ms_before_expired,
                            self.pd_client.clone(),
                            found.live,
                        )
                        .await?;
                }
                trace_send_seq = 0;
                trace_attempt = 0;
                continue 'locate;
            }

            for pair in &mut response.pairs {
                if pair.key.is_empty() {
                    if let Some(ref key_err) = pair.error {
                        if let Some(ref lock) = key_err.locked {
                            pair.key = lock.key.clone();
                        } else {
                            return Err(Error::KeyError(key_err.clone()));
                        }
                    }
                }
            }

            let raw_pairs = response.pairs.len();
            if raw_pairs as u32 == self.batch_size {
                let last_enc_key = response
                    .pairs
                    .last()
                    .expect("a full page is never empty")
                    .key
                    .clone();
                if !self.reverse {
                    let next_enc_start = Key::from(last_enc_key).next_key();
                    let next_enc_slice: &[u8] = &next_enc_start;
                    if !enc_upper.is_empty() && next_enc_slice >= enc_upper.as_slice() {
                        self.eof = true;
                    }
                    self.next_start = next_enc_start.truncate_keyspace(keyspace);
                } else {
                    if last_enc_key.is_empty()
                        || (!enc_lower.is_empty()
                            && last_enc_key.as_slice() <= enc_lower.as_slice())
                    {
                        self.eof = true;
                    }
                    self.next_end = Some(Key::from(last_enc_key).truncate_keyspace(keyspace));
                }
            } else if !self.reverse {
                if req_upper.is_empty()
                    || (!enc_upper.is_empty() && req_upper.as_slice() >= enc_upper.as_slice())
                {
                    self.eof = true;
                } else {
                    self.next_start = Key::from(req_upper).truncate_keyspace(keyspace);
                }
            } else if region.region.start_key.is_empty()
                || (!enc_lower.is_empty() && req_lower.as_slice() <= enc_lower.as_slice())
            {
                self.eof = true;
            } else {
                self.next_end = Some(Key::from(req_lower).truncate_keyspace(keyspace));
            }

            let page = response
                .pairs
                .into_iter()
                .map(|pair| BufferedScanPair {
                    key: Key::from(pair.key).truncate_keyspace(keyspace),
                    value: pair.value,
                    error: pair.error,
                })
                .collect();
            return Ok((page, raw_pairs));
        }
    }

    #[allow(clippy::too_many_arguments)]
    #[allow(clippy::too_many_arguments)]
    async fn scan_round(
        &self,
        selector: &mut ReplicaSelector,
        region: &RegionWithLeader,
        req_lower: &[u8],
        req_upper: &[u8],
        page_read_timeout: &Option<ReadTimeout>,
        is_retry_request: &mut bool,
        request_source: &mut RequestSourceState,
        trace_send_seq: &mut u64,
        trace_attempt: &mut u32,
    ) -> Result<ScanRoundOutcome> {
        let result = self
            .scan_round_inner(
                selector,
                region,
                req_lower,
                req_upper,
                page_read_timeout,
                is_retry_request,
                request_source,
                trace_send_seq,
                trace_attempt,
            )
            .await;
        // Short read timeout applies across one selector round (including immediate follower
        // failover on replica timeouts); exiting the round consumes it so subsequent rounds
        // revert to the default RPC timeout and max_execution_duration_ms = 0.
        if let Some(read_timeout) = page_read_timeout {
            read_timeout.consume();
        }
        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn scan_round_inner(
        &self,
        selector: &mut ReplicaSelector,
        region: &RegionWithLeader,
        req_lower: &[u8],
        req_upper: &[u8],
        page_read_timeout: &Option<ReadTimeout>,
        is_retry_request: &mut bool,
        request_source: &mut RequestSourceState,
        trace_send_seq: &mut u64,
        trace_attempt: &mut u32,
    ) -> Result<ScanRoundOutcome> {
        let followers_only = selector.begin_round();
        let mut last_map_error: Option<(RegionWithLeader, Error)> = None;
        let mut last_routing_error: Option<(RegionWithLeader, Error, bool)> = None;
        let mut invalidate_region = false;
        let mut saw_fallback_not_leader = false;
        let mut last_server_busy: Option<(RegionStore, errorpb::Error, SelectedReplica)> = None;
        let mut saw_deadline_timeout = false;
        let mut dispatched_in_round = 0usize;

        while let Some(target) = selector.next(|store_id| {
            self.pd_client
                .store_liveness()
                .map_or(Liveness::Reachable, |l| l.get(store_id))
        }) {
            let mut candidate_region = region.clone();
            candidate_region.leader = Some(target.peer.clone());

            let region_store = match self
                .pd_client
                .clone()
                .map_region_to_store(candidate_region.clone())
                .await
            {
                Ok(store) => store,
                Err(error) => {
                    if is_grpc_error(&error) {
                        check_store_liveness(&self.pd_client, target.peer.store_id).await;
                    }
                    self.pd_client
                        .invalidate_store_cache(target.peer.store_id)
                        .await;
                    last_map_error = Some((candidate_region, error));
                    continue;
                }
            };

            let mut request = raw_new_scan_request(
                req_lower.to_vec(),
                req_upper.to_vec(),
                self.timestamp.version(),
                self.batch_size,
                self.key_only,
                self.reverse,
            );
            request.sample_step = self.sample_step;
            apply_read_context(&self.read_context, &mut request.context);
            // A page whose first attempt carried a request source sends every later attempt,
            // reloads and lock retries included, as a retry: client-go keeps `readType` across
            // them (`scan.go:254-257`, `:274`).
            if *is_retry_request || dispatched_in_round > 0 || request_source.has_read_type() {
                request
                    .context
                    .get_or_insert_with(Default::default)
                    .is_retry_request = true;
            }
            // go: client-go locate.RegionRequestSender.SendReqCtx L2
            // `region_request.go:990-992`.
            patch_request_source(
                &mut request.context,
                request_source,
                is_leader_peer(region, &target.peer),
            );

            let attempt = *trace_attempt;
            if *trace_send_seq != 0 {
                *trace_attempt = trace_attempt.saturating_add(1);
            }
            let plan = PlanBuilder::new(self.pd_client.clone(), self.keyspace, request)
                .read_lock_hints(self.lock_hints.clone())
                .read_timeout_state(page_read_timeout.clone())
                .rpc_target_observer(self.rpc_target_observer.clone())
                .rpc_trace_observer(self.rpc_trace_observer.clone())
                .source_stmt(self.source_stmt.clone())
                .rpc_trace_send(*trace_send_seq, attempt)
                .single_region_with_target(
                    region_store.clone(),
                    region,
                    &target.peer,
                    target.replica_read,
                )
                .plan();

            let attempt_start = tokio::time::Instant::now();
            let result = plan.execute().await;
            selector.record_attempt_duration(attempt_start.elapsed());
            dispatched_in_round += 1;
            let sent_with_read_timeout = plan.sent_with_read_timeout();
            plan.clear_last_read_timeout();

            match result {
                Ok(mut response) => {
                    if let Some(region_error) = response.region_error() {
                        if sent_with_read_timeout
                            && is_deadline_exceeded_server_is_busy(Some(&region_error))
                        {
                            selector.on_read_timeout();
                            saw_deadline_timeout = true;
                            continue;
                        }
                        if region_error.not_leader.is_some() {
                            let hint = region_error
                                .not_leader
                                .as_ref()
                                .and_then(|nl| nl.leader.clone());
                            if selector.is_non_leader_mode() {
                                selector.on_not_leader();
                                if let Some(leader_peer) = hint {
                                    if !selector.contains_peer(&leader_peer) {
                                        crate::metrics::region_error(
                                            &region_error,
                                            target.peer.store_id,
                                        );
                                        return Ok(ScanRoundOutcome::ReloadRegionBackoff {
                                            region: Box::new(region.clone()),
                                            error: Error::RegionError(Box::new(region_error)),
                                            backoff_type: BackoffType::RegionMiss,
                                        });
                                    }
                                    if selector.can_switch_to_leader_hint(
                                        &leader_peer,
                                        |store_id| {
                                            self.pd_client
                                                .store_liveness()
                                                .map_or(Liveness::Reachable, |l| l.get(store_id))
                                        },
                                    ) {
                                        let _ = self
                                            .pd_client
                                            .update_leader(region.ver_id(), leader_peer.clone())
                                            .await;
                                        selector.switch_to_leader_mode_with_hint(&leader_peer);
                                        continue;
                                    }
                                }
                                let has_untried = selector.has_untried_candidate(|store_id| {
                                    self.pd_client
                                        .store_liveness()
                                        .map_or(Liveness::Reachable, |l| l.get(store_id))
                                });
                                crate::metrics::region_error(&region_error, target.peer.store_id);
                                let err = Error::RegionError(Box::new(region_error));
                                return if has_untried {
                                    Ok(ScanRoundOutcome::RetrySameRegionBackoff {
                                        error: err,
                                        backoff_type: BackoffType::RegionScheduling,
                                    })
                                } else {
                                    Ok(ScanRoundOutcome::ReloadRegionBackoff {
                                        region: Box::new(region.clone()),
                                        error: err,
                                        backoff_type: BackoffType::RegionScheduling,
                                    })
                                };
                            }
                            if target.is_fallback {
                                selector.on_not_leader();
                                if target.replica_read {
                                    if let Some(leader_peer) = hint {
                                        if selector.contains_peer(&leader_peer)
                                            && selector.can_switch_to_leader_hint(
                                                &leader_peer,
                                                |store_id| {
                                                    self.pd_client
                                                        .store_liveness()
                                                        .map_or(Liveness::Reachable, |l| {
                                                            l.get(store_id)
                                                        })
                                                },
                                            )
                                        {
                                            let _ = self
                                                .pd_client
                                                .update_leader(region.ver_id(), leader_peer.clone())
                                                .await;
                                            selector.switch_to_leader_mode_with_hint(&leader_peer);
                                            continue;
                                        }
                                    }
                                } else if hint.is_some() {
                                    // Non-replica-read fallback got an explicit leader hint; let the
                                    // region-error handler update the cached leader or back off if
                                    // that hint points at a dead store.
                                    return Ok(ScanRoundOutcome::RegionError(Box::new(
                                        ScanRegionError {
                                            region_store,
                                            error: region_error,
                                            target,
                                        },
                                    )));
                                }
                                saw_fallback_not_leader = true;
                                continue;
                            }
                            selector.on_not_leader();
                            return Ok(ScanRoundOutcome::RegionError(Box::new(ScanRegionError {
                                region_store,
                                error: region_error,
                                target,
                            })));
                        }
                        if selector.is_non_leader_mode()
                            && target.is_fallback
                            && region_error.region_not_found.is_some()
                            && selector.can_retry_leader_on_follower_error(|store_id| {
                                self.pd_client
                                    .store_liveness()
                                    .map_or(Liveness::Reachable, |l| l.get(store_id))
                            })
                        {
                            // Hard-invalidate the cached region immediately so concurrent and
                            // subsequent requests stop hitting the stale follower, while allowing
                            // this in-flight selector to retry the cached leader once on the
                            // current route (`client-go` `onRegionNotFound` +
                            // `regionInvalidatedForRetry`, `replica_selector.go:513-528`).
                            crate::metrics::region_error(&region_error, target.peer.store_id);
                            self.pd_client
                                .invalidate_region_cache(region.ver_id())
                                .await;
                            selector.switch_to_leader_mode();
                            continue;
                        }
                        if target.is_fallback
                            && target.replica_read
                            && !selector.leader_has_deadline()
                            && region_error.flashback_in_progress.is_some()
                            && selector.can_retry_leader_on_flashback(|store_id| {
                                self.pd_client
                                    .store_liveness()
                                    .map_or(Liveness::Reachable, |l| l.get(store_id))
                            })
                        {
                            selector.switch_to_leader_mode();
                            continue;
                        }
                        if (target.is_fallback || selector.is_non_leader_mode())
                            && region_error.server_is_busy.is_some()
                        {
                            let wait_ms = region_error
                                .server_is_busy
                                .as_ref()
                                .map_or(0, |busy| busy.estimated_wait_ms);
                            selector.on_server_is_busy(wait_ms);
                            last_server_busy = Some((region_store, region_error, target));
                            continue;
                        }
                        if region_error.stale_command.is_some() {
                            // go: client-go locate.RegionRequestSender.onRegionError L2
                            // Retry `StaleCommand` in place with 0 ms backoff while bounded by
                            // `ReplicaSelector::on_stale_command()` (`region_request.go:1969-1981`).
                            crate::metrics::region_error(&region_error, target.peer.store_id);
                            last_routing_error = Some((
                                candidate_region,
                                Error::RegionError(Box::new(region_error)),
                                false,
                            ));
                            selector.on_stale_command();
                            continue;
                        }
                        if region_error.data_is_not_ready.is_some() {
                            crate::metrics::region_error(&region_error, target.peer.store_id);
                            last_routing_error = Some((
                                candidate_region,
                                Error::RegionError(Box::new(region_error)),
                                false,
                            ));
                            selector.on_data_is_not_ready();
                            continue;
                        }
                        if !target.is_fallback {
                            if let Some(busy) = region_error.server_is_busy.as_ref() {
                                selector.on_server_is_busy(busy.estimated_wait_ms);
                            }
                        }
                        return Ok(ScanRoundOutcome::RegionError(Box::new(ScanRegionError {
                            region_store,
                            error: region_error,
                            target,
                        })));
                    }
                    if target.is_fallback && !target.replica_read {
                        // A non-replica-read peer handled a leader request and becomes cached leader.
                        // Follower reads (`replica_read = true`) never overwrite cached leader.
                        if let Err(error) = self
                            .pd_client
                            .update_leader(region.ver_id(), target.peer.clone())
                            .await
                        {
                            debug!(error:? = error; "scanner: failed to update leader after fallback");
                        }
                    }
                    return Ok(ScanRoundOutcome::Page(Box::new(response)));
                }
                Err(error) if is_grpc_error(&error) => match grpc_error_action(&error) {
                    GrpcErrorAction::TryNextPeerAndInvalidate => {
                        check_store_liveness(&self.pd_client, target.peer.store_id).await;
                        self.pd_client
                            .invalidate_store_cache(target.peer.store_id)
                            .await;
                        invalidate_region = true;
                        last_routing_error = Some((candidate_region, error, true));
                    }
                    GrpcErrorAction::TryNextPeer => {
                        if sent_with_read_timeout && is_grpc_deadline_exceeded(&error) {
                            selector.on_read_timeout();
                            saw_deadline_timeout = true;
                            continue;
                        }
                        last_routing_error = Some((candidate_region, error, false));
                    }
                    GrpcErrorAction::Return => return Err(error),
                },
                Err(error) => return Err(error),
            }
        }

        if invalidate_region {
            if let Some((err_region, error, _)) = last_routing_error.take() {
                return Ok(ScanRoundOutcome::ReloadRegion {
                    region: Box::new(err_region),
                    error,
                    invalidate: true,
                });
            }
        }

        if saw_fallback_not_leader && !followers_only {
            if selector.has_deadline_error() {
                selector.clear_deadline_for_retry();
                return Ok(ScanRoundOutcome::RetrySameRegionBackoff {
                    error: Error::LeaderNotFound {
                        region: region.ver_id(),
                    },
                    backoff_type: BackoffType::RegionScheduling,
                });
            }
            return Ok(ScanRoundOutcome::ReloadRegion {
                region: Box::new(region.clone()),
                error: Error::LeaderNotFound {
                    region: region.ver_id(),
                },
                invalidate: true,
            });
        }

        if let Some((region_store, error, target)) = last_server_busy {
            Ok(ScanRoundOutcome::RegionError(Box::new(ScanRegionError {
                region_store,
                error,
                target,
            })))
        } else if let Some((err_region, error, invalidate)) = last_routing_error {
            if followers_only || (!invalidate && selector.has_deadline_error()) {
                if selector.has_deadline_error() {
                    selector.clear_deadline_for_retry();
                }
                return Ok(ScanRoundOutcome::RetrySameRegionBackoff {
                    error,
                    backoff_type: BackoffType::TikvRpc,
                });
            }
            Ok(ScanRoundOutcome::ReloadRegion {
                region: Box::new(err_region),
                error,
                invalidate,
            })
        } else if let Some((err_region, error)) = last_map_error {
            if followers_only || selector.has_deadline_error() {
                if selector.has_deadline_error() {
                    selector.clear_deadline_for_retry();
                }
                return Ok(ScanRoundOutcome::RetrySameRegionBackoff {
                    error,
                    backoff_type: BackoffType::TikvRpc,
                });
            }
            Ok(ScanRoundOutcome::ReloadRegion {
                region: Box::new(err_region),
                error,
                invalidate: true,
            })
        } else if selector.has_deadline_error() {
            selector.clear_deadline_for_retry();
            if saw_deadline_timeout {
                Ok(ScanRoundOutcome::RetrySameRegionBackoff {
                    error: Error::LeaderNotFound {
                        region: region.ver_id(),
                    },
                    backoff_type: BackoffType::RegionMiss,
                })
            } else {
                Ok(ScanRoundOutcome::RetrySameRegion)
            }
        } else if followers_only {
            Ok(ScanRoundOutcome::RetrySameRegion)
        } else {
            Ok(ScanRoundOutcome::ReloadRegion {
                region: Box::new(region.clone()),
                error: Error::LeaderNotFound {
                    region: region.ver_id(),
                },
                invalidate: true,
            })
        }
    }

    async fn retry_region_client_error(
        &self,
        region: &RegionWithLeader,
        backoff: &mut Backoff,
        error: Error,
        invalidate: bool,
    ) -> Result<()> {
        if invalidate {
            self.pd_client
                .invalidate_region_cache(region.ver_id())
                .await;
            if is_grpc_error(&error) {
                if let Ok(store_id) = region.get_store_id() {
                    self.pd_client.invalidate_store_cache(store_id).await;
                }
            }
        }
        let t = if is_grpc_error(&error) {
            BackoffType::TikvRpc
        } else {
            BackoffType::RegionMiss
        };
        backoff.backoff(t, error).await
    }

    fn check_allow_operation(&self) -> Result<()> {
        match TransactionStatus::from(self.status.load(atomic::Ordering::Acquire)) {
            TransactionStatus::ReadOnly | TransactionStatus::Active => Ok(()),
            TransactionStatus::Committed
            | TransactionStatus::Rolledback
            | TransactionStatus::StartedCommit
            | TransactionStatus::StartedRollback
            | TransactionStatus::Dropped => Err(Error::OperationAfterCommitError),
        }
    }
}

// go: client-go apicodec.codecV2.EncodeRange L2
fn encode_txn_bounds(lower: &Key, upper: Option<&Key>, keyspace: Keyspace) -> (Vec<u8>, Vec<u8>) {
    let enc_lower: Vec<u8> = lower.clone().encode_keyspace(keyspace, KeyMode::Txn).into();
    let enc_upper: Vec<u8> = match upper {
        Some(u) if !u.is_empty() => u.clone().encode_keyspace(keyspace, KeyMode::Txn).into(),
        _ => match keyspace {
            Keyspace::Enable { keyspace_id } => {
                crate::request::keyspace::keyspace_end_prefix(keyspace_id, KeyMode::Txn).to_vec()
            }
            _ => Vec::new(),
        },
    };
    (enc_lower, enc_upper)
}

fn normalize_batch_size(batch_size: u32) -> u32 {
    if batch_size <= 1 {
        SCANNER_BATCH_SIZE
    } else {
        batch_size
    }
}

impl<PdC: PdClient> Transaction<PdC> {
    // go: client-go unionstore.KVUnionStore.Iter L2
    // go: client-go transaction.KVTxn.Iter L2
    /// Create a paginated transactional scanner over a range, the equivalent
    /// of client-go's `KVTxn.Iter(start, end)`.
    ///
    /// The returned [`Scanner`] fetches region-sequentially: each page is one
    /// scan request clamped to a single region and limited to
    /// `SCANNER_BATCH_SIZE` pairs. Construction fetches the first non-empty
    /// page, later pages are fetched only as the scanner is advanced.
    /// Fetched pairs are not inserted into the transaction's read
    /// cache; beyond the transaction's existing buffer, the scanner retains at
    /// most one fetched batch and one buffered mutation.
    ///
    /// Construction fetches the first non-empty page, so it fails with an RPC
    /// or lock-resolution error when that fetch fails. It also fails fast if
    /// the transaction no longer allows operations (e.g. it is already
    /// committed or rolled back), or if the range is reversed (start key
    /// greater than end key): reverse iteration is not supported, use
    /// [`Transaction::scan_reverse`] for a bounded reverse scan instead.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Key, KvPair, Value, Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// #   let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// #   let mut txn = client.begin_optimistic().await.unwrap();
    /// #   let key1: Key = b"bar".to_vec().into();
    /// #   let key2: Key = b"foo".to_vec().into();
    /// #   let mut scanner = txn.scanner(key1..key2).await.unwrap();
    /// #   while let Some(_pair) = scanner.next().await.unwrap() {
    ///       // Process the pair...
    /// #   }
    /// #   // Finish the transaction...
    /// #   txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn scanner(&mut self, range: impl Into<BoundRange>) -> Result<Scanner<'_, PdC>> {
        debug!("creating transactional scanner");
        self.check_allow_operation().await?;
        let (start, end) = range.into().into_keys();
        if let Some(end) = &end {
            if !end.is_empty() && start > *end {
                return Err(Error::StringError(format!(
                    "scanner does not support reverse ranges (start key {start:?} is greater than end key {end:?}); use scan_reverse for a bounded reverse scan"
                )));
            }
        }
        let mut scanner = Scanner::new(self, start, end);
        scanner.initialize().await?;
        Ok(scanner)
    }
}

// go: client-go unionstore.UnionIter.Close L3
/// A paginated transactional range scanner. Its TiKV side is the equivalent
/// of client-go's `Scanner` (txnkv/txnsnapshot/scan.go), while its merge with
/// buffered mutations corresponds to client-go's `UnionIter`.
///
/// Fetches are region-sequential: each page is a single scan request clamped
/// to one region with a limit of `SCANNER_BATCH_SIZE` pairs, so a page
/// never fans out to every region overlapping the range. Fetched pairs are
/// not inserted into the transaction's read cache either. Buffered mutations
/// are merged one at a time with the TiKV page, so the scanner's additional
/// memory stays bounded regardless of the range size.
///
/// Created by [`Transaction::scanner`]. It borrows the transaction
/// buffer until dropped, preventing mutations from invalidating its local
/// iterator. As in client-go, reaching EOF or returning an error invalidates
/// the scanner; another [`Scanner::next`] call then returns an invalid-scanner
/// error.
pub struct Scanner<'a, PdC: PdClient = PdRpcClient> {
    local: MutationCursor<'a>,
    remote: RemoteCursor<PdC>,
    // go: client-go unionstore.UnionIter.Valid L3
    valid: bool,
}

/// The transaction buffer side of the union iterator.
///
/// It stays positioned on at most one mutation and advances the underlying
/// `BTreeMap` range linearly as entries are consumed.
struct MutationCursor<'a> {
    mutations: Option<MutationIterator<'a>>,
    current: Option<(Key, Option<Value>)>,
    keyspace: Keyspace,
}

/// The TiKV side of the union iterator backed by [`KVScanner`].
struct RemoteCursor<PdC: PdClient> {
    inner: KVScanner<PdC>,
    current: Option<KvPair>,
}

impl<'a, PdC: PdClient> Scanner<'a, PdC> {
    // go: client-go unionstore.NewUnionIter L2
    fn new(txn: &'a mut Transaction<PdC>, start: Key, end: Option<Key>) -> Scanner<'a, PdC> {
        let range_empty = end
            .as_ref()
            .is_some_and(|end| !end.is_empty() && &start >= end);
        let keyspace = txn.keyspace;
        let bound_range = BoundRange::new(
            std::ops::Bound::Included(start.clone()),
            match end.clone() {
                Some(e) if !e.is_empty() => std::ops::Bound::Excluded(e),
                _ => std::ops::Bound::Unbounded,
            },
        );
        let inner =
            KVScanner::from_borrowed_transaction(txn, bound_range.clone(), ScanOptions::default());
        let remote = RemoteCursor {
            inner,
            current: None,
        };
        let mutations = if range_empty {
            None
        } else {
            let range = bound_range.encode_keyspace(keyspace, KeyMode::Txn);
            Some(txn.buffer.mutation_iter(range))
        };

        Scanner {
            local: MutationCursor::new(mutations, keyspace),
            remote,
            valid: true,
        }
    }

    /// Position both sides of the union iterator. Like client-go's
    /// `newScanner`, this eagerly fetches the first non-empty TiKV page.
    async fn initialize(&mut self) -> Result<()> {
        if let Err(error) = self.remote.ensure_current().await {
            self.valid = false;
            return Err(error);
        }
        Ok(())
    }

    // go: client-go unionstore.UnionIter.Key L3
    // go: client-go unionstore.UnionIter.Next L2
    // go: client-go unionstore.UnionIter.Value L3
    /// Advance to the next pair, fetching the next batch from TiKV only when
    /// the buffered batch is exhausted. The first observation of EOF returns
    /// `Ok(None)` and invalidates the scanner. Calling `next` again after EOF,
    /// or after an earlier call returned an error, returns an invalid-scanner
    /// error.
    pub async fn next(&mut self) -> Result<Option<KvPair>> {
        if !self.valid {
            return Err(invalid_scanner_error());
        }

        // go: client-go unionstore.UnionIter.updateCur L2
        loop {
            if let Err(error) = self.remote.ensure_current().await {
                self.valid = false;
                return Err(error);
            }

            let ordering = match (self.remote.current_key(), self.local.current_key()) {
                (None, None) => {
                    self.valid = false;
                    return Ok(None);
                }
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (Some(remote_key), Some(local_key)) => remote_key.cmp(local_key),
            };

            match ordering {
                Ordering::Less => return Ok(Some(self.remote.take_current())),
                Ordering::Greater => {
                    if let Some(pair) = self.local.take_current() {
                        return Ok(Some(pair));
                    }
                }
                Ordering::Equal => {
                    // A buffered mutation overrides the value at the same key.
                    self.remote.take_current();
                    if let Some(pair) = self.local.take_current() {
                        return Ok(Some(pair));
                    }
                }
            }
        }
    }
}

impl<'a> MutationCursor<'a> {
    fn new(mutations: Option<MutationIterator<'a>>, keyspace: Keyspace) -> Self {
        let mut cursor = MutationCursor {
            mutations,
            current: None,
            keyspace,
        };
        cursor.advance();
        cursor
    }

    // go: client-go unionstore.UnionIter.dirtyNext L2
    fn advance(&mut self) {
        let next = self.mutations.as_mut().and_then(Iterator::next);
        match next {
            Some((key, value)) => {
                let key = key.truncate_keyspace(self.keyspace);
                self.current = Some((key, value));
            }
            None => {
                self.current = None;
                self.mutations = None;
            }
        }
    }

    fn current_key(&self) -> Option<&Key> {
        self.current.as_ref().map(|(key, _)| key)
    }

    fn take_current(&mut self) -> Option<KvPair> {
        let (key, value) = self
            .current
            .take()
            .expect("local cursor must be valid when it is selected");
        self.advance();
        value.map(|value| KvPair::new(key, value))
    }
}

impl<PdC: PdClient> RemoteCursor<PdC> {
    // go: client-go unionstore.UnionIter.snapshotNext L2
    async fn ensure_current(&mut self) -> Result<()> {
        if self.current.is_none() && self.inner.is_valid() {
            self.current = self.inner.next().await?;
        }
        Ok(())
    }

    fn current_key(&self) -> Option<&Key> {
        self.current.as_ref().map(KvPair::key)
    }

    fn take_current(&mut self) -> KvPair {
        self.current
            .take()
            .expect("remote cursor must be valid when selected")
    }
}

fn invalid_scanner_error() -> Error {
    Error::StringError("scanner iterator is invalid".to_owned())
}

/// Batch size used internally by `scanner` to paginate through a range.
/// Matches client-go's `DefaultScanBatchSize` (txnkv/txnsnapshot/snapshot.go).
const SCANNER_BATCH_SIZE: u32 = 256;

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use std::sync::Mutex;

    use async_trait::async_trait;

    use super::super::Transaction;
    use super::super::TransactionOptions;
    use std::time::Duration;

    use crate::metrics::BackoffType;
    use crate::mock::DeadLeaderFixture;
    use crate::mock::MockKvClient;
    use crate::mock::MockPdClient;
    use crate::pd::PdClient;
    use crate::proto::errorpb;
    use crate::proto::keyspacepb;
    use crate::proto::kvrpcpb;
    use crate::proto::metapb;
    use crate::proto::pdpb::Timestamp;
    use crate::region::RegionId;
    use crate::region::RegionVerId;
    use crate::region::RegionWithLeader;
    use crate::request::EncodeKeyspace;
    use crate::request::KeyMode;
    use crate::request::Keyspace;
    use crate::store::Liveness;
    use crate::store::RegionStore;
    use crate::store::Store;
    use crate::timestamp::TimestampExt;
    use crate::BoundRange;
    use crate::Key;
    use crate::KvPair;

    fn mock_scan_response(
        data: &BTreeMap<Vec<u8>, Vec<u8>>,
        scan: &kvrpcpb::ScanRequest,
    ) -> kvrpcpb::ScanResponse {
        let step = usize::try_from(scan.sample_step.max(1)).unwrap_or(1);
        let to_pair = |(key, value): (&Vec<u8>, &Vec<u8>)| kvrpcpb::KvPair {
            key: key.clone(),
            value: if scan.key_only {
                Vec::new()
            } else {
                value.clone()
            },
            ..Default::default()
        };
        let pairs = if !scan.reverse {
            data.range(scan.start_key.clone()..)
                .take_while(|(key, _)| {
                    scan.end_key.is_empty() || key.as_slice() < scan.end_key.as_slice()
                })
                .step_by(step)
                .take(scan.limit as usize)
                .map(to_pair)
                .collect()
        } else {
            let iter: Box<dyn Iterator<Item = (&Vec<u8>, &Vec<u8>)>> = if scan.start_key.is_empty()
            {
                Box::new(data.range(scan.end_key.clone()..).rev())
            } else if scan.end_key.as_slice() < scan.start_key.as_slice() {
                Box::new(
                    data.range(scan.end_key.clone()..scan.start_key.clone())
                        .rev(),
                )
            } else {
                Box::new(std::iter::empty())
            };
            iter.step_by(step)
                .take(scan.limit as usize)
                .map(to_pair)
                .collect()
        };
        kvrpcpb::ScanResponse {
            pairs,
            ..Default::default()
        }
    }

    fn assert_invalid_scanner(result: crate::Result<Option<KvPair>>) {
        assert!(matches!(
            result,
            Err(crate::Error::StringError(message))
                if message == "scanner iterator is invalid"
        ));
    }

    fn scanner_test_region(
        id: RegionId,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        version: u64,
    ) -> RegionWithLeader {
        RegionWithLeader::new(
            metapb::Region {
                id,
                start_key,
                end_key,
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 0,
                    version,
                }),
                ..Default::default()
            },
            Some(metapb::Peer {
                store_id: 100 + id,
                ..Default::default()
            }),
        )
    }

    struct SplitPdClient {
        inner: Arc<MockPdClient>,
        split: Arc<AtomicBool>,
    }

    impl SplitPdClient {
        const SPLIT_KEY: &'static [u8] = b"k0150";

        fn unsplit_region() -> RegionWithLeader {
            scanner_test_region(10, vec![10], vec![250, 250], 0)
        }

        fn left_region() -> RegionWithLeader {
            scanner_test_region(11, vec![10], Self::SPLIT_KEY.to_vec(), 1)
        }

        fn right_region() -> RegionWithLeader {
            scanner_test_region(12, Self::SPLIT_KEY.to_vec(), vec![250, 250], 1)
        }
    }

    #[async_trait]
    impl PdClient for SplitPdClient {
        type KvClient = MockKvClient;

        async fn map_region_to_store(
            self: Arc<Self>,
            region: RegionWithLeader,
        ) -> crate::Result<RegionStore> {
            self.inner.clone().map_region_to_store(region).await
        }

        async fn region_for_key(&self, key: &Key) -> crate::Result<RegionWithLeader> {
            if !self.split.load(Ordering::SeqCst) {
                return Ok(Self::unsplit_region());
            }
            let key: &[u8] = key.into();
            if key < Self::SPLIT_KEY {
                Ok(Self::left_region())
            } else {
                Ok(Self::right_region())
            }
        }

        async fn region_for_end_key(&self, end_key: &Key) -> crate::Result<RegionWithLeader> {
            if !self.split.load(Ordering::SeqCst) {
                return Ok(Self::unsplit_region());
            }
            if Self::left_region().contains_by_end(end_key) {
                Ok(Self::left_region())
            } else {
                Ok(Self::right_region())
            }
        }

        async fn region_for_id(&self, id: RegionId) -> crate::Result<RegionWithLeader> {
            match id {
                10 => Ok(Self::unsplit_region()),
                11 => Ok(Self::left_region()),
                12 => Ok(Self::right_region()),
                _ => Err(crate::Error::RegionNotFoundInResponse { region_id: id }),
            }
        }

        async fn all_stores(&self) -> crate::Result<Vec<Store>> {
            self.inner.all_stores().await
        }

        async fn get_timestamp(self: Arc<Self>) -> crate::Result<Timestamp> {
            Ok(Timestamp::default())
        }

        async fn update_safepoint(self: Arc<Self>, safepoint: u64) -> crate::Result<u64> {
            Ok(safepoint)
        }

        async fn get_external_timestamp(self: Arc<Self>) -> crate::Result<u64> {
            Ok(0)
        }

        async fn load_keyspace(&self, _keyspace: &str) -> crate::Result<keyspacepb::KeyspaceMeta> {
            unreachable!("scanner tests do not load keyspaces")
        }

        async fn update_leader(
            &self,
            _ver_id: RegionVerId,
            _leader: metapb::Peer,
        ) -> crate::Result<()> {
            Ok(())
        }

        async fn invalidate_region_cache(&self, _ver_id: RegionVerId) {}

        async fn invalidate_store_cache(&self, _store_id: u64) {}
    }

    #[tokio::test]
    async fn scanner_paginates_lazily_after_eager_initial_page() {
        // One pair beyond the batch boundary is enough to exercise pagination.
        let data: BTreeMap<Vec<u8>, Vec<u8>> = (0..257u32)
            .map(|i| {
                (
                    format!("k{i:04}").into_bytes(),
                    format!("v{i}").into_bytes(),
                )
            })
            .collect();
        let expected: Vec<KvPair> = data
            .iter()
            .map(|(key, value)| KvPair::new(key.clone(), value.clone()))
            .collect();
        let scan_calls = Arc::new(AtomicUsize::new(0));
        let scan_calls_cloned = scan_calls.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                let scan = req
                    .downcast_ref::<kvrpcpb::ScanRequest>()
                    .expect("only scan requests are expected");
                scan_calls_cloned.fetch_add(1, Ordering::SeqCst);
                Ok(Box::new(mock_scan_response(&data, scan)) as Box<dyn Any>)
            },
        )));

        let mut txn = Transaction::new(
            Timestamp::default(),
            pd_client,
            TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        );
        let mut scanner = txn
            .scanner("k0000".to_owned()..="k9999".to_owned())
            .await
            .unwrap();
        // Construction eagerly positions the remote iterator, like client-go.
        assert_eq!(scan_calls.load(Ordering::SeqCst), 1);
        let mut result: Vec<KvPair> = Vec::new();
        for _ in 0..super::SCANNER_BATCH_SIZE {
            result.push(scanner.next().await.unwrap().unwrap());
        }
        // Consuming the initial page does not prefetch the next one.
        assert_eq!(scan_calls.load(Ordering::SeqCst), 1);
        while let Some(pair) = scanner.next().await.unwrap() {
            result.push(pair);
        }

        assert_eq!(scan_calls.load(Ordering::SeqCst), 2);
        assert_eq!(result, expected);
    }

    #[tokio::test]
    async fn scanner_rejects_inverted_range() {
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |_req: &dyn Any| {
                panic!("an inverted range must not issue an RPC");
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::default(),
            pd_client,
            TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        );

        // A reversed range fails fast at construction instead of being
        // silently treated as empty.
        assert!(matches!(
            txn.scanner("z".to_owned().."a".to_owned()).await,
            Err(crate::Error::StringError(_))
        ));
        // An empty (but not reversed) range is still valid and yields nothing.
        let mut scanner = txn.scanner("a".to_owned().."a".to_owned()).await.unwrap();
        assert!(scanner.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn scanner_checks_transaction_status_at_construction() {
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |_req: &dyn Any| {
                panic!("a finished transaction must not issue an RPC");
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::default(),
            pd_client,
            TransactionOptions::new_optimistic(),
            Keyspace::Disable,
        );
        txn.rollback().await.unwrap();

        // Even an empty range, which fetches nothing, fails fast once the
        // transaction no longer allows operations.
        assert!(matches!(
            txn.scanner("a".to_owned().."a".to_owned()).await,
            Err(crate::Error::OperationAfterCommitError)
        ));
        assert!(matches!(
            txn.scanner("k0000".to_owned()..).await,
            Err(crate::Error::OperationAfterCommitError)
        ));
    }

    #[tokio::test]
    async fn scanner_returns_initial_page_error_from_construction() {
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |req: &dyn Any| {
                req.downcast_ref::<kvrpcpb::ScanRequest>()
                    .expect("only scan requests are expected");
                Err(crate::Error::StringError("initial scan failed".to_owned()))
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::default(),
            pd_client,
            TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        );

        assert!(matches!(
            txn.scanner("k0000".to_owned()..).await,
            Err(crate::Error::StringError(message)) if message == "initial scan failed"
        ));
    }

    #[tokio::test]
    async fn scanner_errors_when_range_has_no_region() {
        let pd_client = Arc::new(
            MockPdClient::new(MockKvClient::with_dispatch_hook(|_req: &dyn Any| {
                panic!("a range with no region must not issue an RPC");
            }))
            .with_region_for_key_hook(|key| {
                Err(crate::Error::StringError(format!(
                    "no region is found for key {key:?}"
                )))
            }),
        );
        let mut txn = Transaction::new(
            Timestamp::default(),
            pd_client,
            TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        );

        // A range whose start key has no region is an error, not an empty scan.
        assert!(matches!(
            txn.scanner("k0000".to_owned()..).await,
            Err(crate::Error::StringError(message)) if message.starts_with("no region is found for key")
        ));
    }

    #[tokio::test]
    async fn scanner_is_invalid_after_page_error() {
        let data: BTreeMap<Vec<u8>, Vec<u8>> = (0..super::SCANNER_BATCH_SIZE)
            .map(|i| {
                (
                    format!("k{i:04}").into_bytes(),
                    format!("v{i}").into_bytes(),
                )
            })
            .collect();
        let scan_calls = Arc::new(AtomicUsize::new(0));
        let scan_calls_cloned = scan_calls.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                let scan = req
                    .downcast_ref::<kvrpcpb::ScanRequest>()
                    .expect("only scan requests are expected");
                let call = scan_calls_cloned.fetch_add(1, Ordering::SeqCst);
                if call == 0 {
                    Ok(Box::new(mock_scan_response(&data, scan)) as Box<dyn Any>)
                } else {
                    Err(crate::Error::StringError("scan page failed".to_owned()))
                }
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::default(),
            pd_client,
            TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        );
        let mut scanner = txn.scanner("k0000".to_owned()..).await.unwrap();

        for _ in 0..super::SCANNER_BATCH_SIZE {
            assert!(scanner.next().await.unwrap().is_some());
        }
        assert!(matches!(
            scanner.next().await,
            Err(crate::Error::StringError(message)) if message == "scan page failed"
        ));
        assert_invalid_scanner(scanner.next().await);
        assert_eq!(scan_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn scanner_scans_region_sequentially() {
        // The mock PD client serves three regions: [.., [10]), [[10], [250, 250])
        // and [[250, 250], ..). The first is empty, the second holds more than
        // one batch, and the third is non-empty, exercising both pagination
        // and region transitions without treating a short page as global EOF.
        let mut data: BTreeMap<Vec<u8>, Vec<u8>> = (0..300u32)
            .map(|i| {
                (
                    format!("r2k{i:04}").into_bytes(),
                    format!("v{i}").into_bytes(),
                )
            })
            .collect();
        for i in 0..5u8 {
            data.insert(vec![250, 250, i], format!("r3v{i}").into_bytes());
        }
        let expected: Vec<KvPair> = data
            .iter()
            .map(|(key, value)| KvPair::new(key.clone(), value.clone()))
            .collect();

        let requests = Arc::new(Mutex::new(Vec::new()));
        let requests_cloned = requests.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                let scan = req
                    .downcast_ref::<kvrpcpb::ScanRequest>()
                    .expect("only scan requests are expected");
                requests_cloned
                    .lock()
                    .unwrap()
                    .push((scan.start_key.clone(), scan.end_key.clone()));
                Ok(Box::new(mock_scan_response(&data, scan)) as Box<dyn Any>)
            },
        )));

        let mut txn = Transaction::new(
            Timestamp::default(),
            pd_client,
            TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        );
        let mut scanner = txn.scanner(..).await.unwrap();
        // Construction skips the empty first region and positions on the
        // first non-empty page, like client-go.
        assert_eq!(requests.lock().unwrap().len(), 2);
        let mut result: Vec<KvPair> = Vec::new();
        while let Some(pair) = scanner.next().await.unwrap() {
            result.push(pair);
        }

        assert_eq!(result, expected);

        // Each page is clamped to a single region — pages never merge across
        // regions — and a short page does not terminate the scan: the empty
        // region1 page is followed by region2's two pages, then region3's page.
        let expected: Vec<(Vec<u8>, Vec<u8>)> = vec![
            (vec![], vec![10]),
            (vec![10], vec![250, 250]),
            (b"r2k0255\0".to_vec(), vec![250, 250]),
            (vec![250, 250], vec![]),
        ];
        assert_eq!(*requests.lock().unwrap(), expected);
    }

    #[tokio::test]
    async fn scanner_relocates_only_one_region_after_split() {
        let data: BTreeMap<Vec<u8>, Vec<u8>> = (0..300u32)
            .map(|i| {
                (
                    format!("k{i:04}").into_bytes(),
                    format!("v{i}").into_bytes(),
                )
            })
            .collect();
        let split = Arc::new(AtomicBool::new(false));
        let first_request = Arc::new(AtomicBool::new(true));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let split_cloned = split.clone();
        let first_request_cloned = first_request.clone();
        let requests_cloned = requests.clone();
        let kv_client = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req
                .downcast_ref::<kvrpcpb::ScanRequest>()
                .expect("only scan requests are expected");
            requests_cloned
                .lock()
                .unwrap()
                .push((scan.start_key.clone(), scan.end_key.clone()));

            if first_request_cloned.swap(false, Ordering::SeqCst) {
                // Simulate the located region splitting before it handles the
                // request. The retry must relocate only the child containing
                // the current start key.
                split_cloned.store(true, Ordering::SeqCst);
                return Ok(Box::new(kvrpcpb::ScanResponse {
                    region_error: Some(Box::new(errorpb::Error {
                        epoch_not_match: Some(Default::default()),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>);
            }

            Ok(Box::new(mock_scan_response(&data, scan)) as Box<dyn Any>)
        });
        let pd_client = Arc::new(SplitPdClient {
            inner: Arc::new(MockPdClient::new(kv_client)),
            split,
        });
        let mut txn = Transaction::new(
            Timestamp::default(),
            pd_client,
            TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        );
        let mut scanner = txn
            .scanner("k0000".to_owned()..="k0299".to_owned())
            .await
            .unwrap();

        let first = scanner.next().await.unwrap().unwrap();
        assert_eq!(first.key(), &"k0000".to_owned().into());
        // The failed old-region request and the left-child retry have run. A
        // fan-out retry would already have contacted the right child as well.
        assert_eq!(
            *requests.lock().unwrap(),
            vec![
                (b"k0000".to_vec(), b"k0299\0".to_vec()),
                (b"k0000".to_vec(), b"k0150".to_vec()),
            ]
        );

        let mut result = vec![first];
        while let Some(pair) = scanner.next().await.unwrap() {
            result.push(pair);
        }
        assert_eq!(result.len(), 300);
        assert_eq!(result.last().unwrap().key(), &"k0299".to_owned().into());
        assert_eq!(
            *requests.lock().unwrap(),
            vec![
                (b"k0000".to_vec(), b"k0299\0".to_vec()),
                (b"k0000".to_vec(), b"k0150".to_vec()),
                (b"k0150".to_vec(), b"k0299\0".to_vec()),
            ]
        );
    }

    #[rstest::rstest]
    #[case(Keyspace::Disable)]
    #[case(Keyspace::Enable { keyspace_id: 0 })]
    #[tokio::test]
    async fn scanner_overlays_buffer_without_caching_it(#[case] keyspace: Keyspace) {
        // 300 pairs, all in the mock's region2 ([10], [250, 250]).
        let data: BTreeMap<Vec<u8>, Vec<u8>> = (0..300u32)
            .map(|i| {
                (
                    Key::from(format!("k{i:04}"))
                        .encode_keyspace(keyspace, KeyMode::Txn)
                        .into(),
                    format!("v{i}").into_bytes(),
                )
            })
            .collect();
        let scan_calls = Arc::new(AtomicUsize::new(0));
        let get_calls = Arc::new(AtomicUsize::new(0));
        let scan_calls_cloned = scan_calls.clone();
        let get_calls_cloned = get_calls.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(scan) = req.downcast_ref::<kvrpcpb::ScanRequest>() {
                    scan_calls_cloned.fetch_add(1, Ordering::SeqCst);
                    assert_eq!(scan.limit, super::SCANNER_BATCH_SIZE);
                    Ok(Box::new(mock_scan_response(&data, scan)) as Box<dyn Any>)
                } else if let Some(get) = req.downcast_ref::<kvrpcpb::GetRequest>() {
                    get_calls_cloned.fetch_add(1, Ordering::SeqCst);
                    let value = data.get(&get.key).cloned().unwrap_or_default();
                    Ok(Box::new(kvrpcpb::GetResponse {
                        value,
                        ..Default::default()
                    }) as Box<dyn Any>)
                } else if req
                    .downcast_ref::<kvrpcpb::BatchRollbackRequest>()
                    .is_some()
                {
                    Ok(Box::new(kvrpcpb::BatchRollbackResponse::default()) as Box<dyn Any>)
                } else {
                    panic!("unexpected request type");
                }
            },
        )));

        let mut txn = Transaction::new(
            Timestamp::default(),
            pd_client,
            TransactionOptions::new_optimistic(),
            keyspace,
        );
        // Cover overriding puts, inserted keys, and deletes both with and
        // without a matching remote key. The request assertion above ensures
        // local mutations do not inflate the TiKV RPC limit.
        txn.put("k0005".to_owned(), "local".to_owned())
            .await
            .unwrap();
        txn.insert("k0005a".to_owned(), "inserted".to_owned())
            .await
            .unwrap();
        txn.delete("k0005b".to_owned()).await.unwrap();
        txn.delete("k0006".to_owned()).await.unwrap();

        let mut result: Vec<KvPair> = Vec::new();
        let mut scanner = txn
            .scanner("k0000".to_owned()..="k0299".to_owned())
            .await
            .unwrap();
        while let Some(pair) = scanner.next().await.unwrap() {
            result.push(pair);
        }
        drop(scanner);

        // Buffered puts/inserts win and deletes hide their keys.
        assert_eq!(result.len(), 300);
        assert_eq!(result[5].key(), &"k0005".to_owned().into());
        assert_eq!(result[5].value(), &b"local".to_vec());
        assert_eq!(result[6].key(), &"k0005a".to_owned().into());
        assert_eq!(result[6].value(), &b"inserted".to_vec());
        assert!(result.iter().all(|p| p.key() != &"k0006".to_owned().into()));
        // The remote stream still takes exactly two fixed-size pages; local
        // mutations are merged separately and never inflate an RPC limit.
        assert_eq!(scan_calls.load(Ordering::SeqCst), 2);

        // Fetched pairs must not be inserted into the read cache: a get for an
        // already-scanned key still goes to TiKV.
        let value = txn.get("k0010".to_owned()).await.unwrap();
        assert_eq!(value, Some(b"v10".to_vec()));
        assert_eq!(get_calls.load(Ordering::SeqCst), 1);

        txn.rollback().await.unwrap();
    }

    /// The store a scan request was sent to.
    fn scan_target_store(req: &dyn Any) -> crate::region::StoreId {
        req.downcast_ref::<kvrpcpb::ScanRequest>()
            .expect("only scan requests are expected")
            .context
            .as_ref()
            .and_then(|ctx| ctx.peer.as_ref())
            .expect("target peer")
            .store_id
    }

    fn scan_not_leader(hint_store_id: u64, hint_peer_id: u64) -> kvrpcpb::ScanResponse {
        kvrpcpb::ScanResponse {
            region_error: Some(Box::new(errorpb::Error {
                not_leader: Some(errorpb::NotLeader {
                    region_id: 1,
                    leader: Some(metapb::Peer {
                        id: hint_peer_id,
                        store_id: hint_store_id,
                        ..Default::default()
                    }),
                }),
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    fn scan_data() -> BTreeMap<Vec<u8>, Vec<u8>> {
        (0..3u32)
            .map(|i| {
                (
                    format!("k{i:04}").into_bytes(),
                    format!("v{i}").into_bytes(),
                )
            })
            .collect()
    }

    async fn scan_all(
        pd_client: &Arc<MockPdClient>,
        region_backoff: crate::Backoff,
    ) -> crate::Result<Vec<KvPair>> {
        let mut txn = Transaction::new(
            Timestamp::default(),
            pd_client.clone(),
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(crate::RetryOptions::new(
                    region_backoff,
                    crate::Backoff::no_backoff(),
                )),
            Keyspace::Disable,
        );
        let mut scanner = txn.scanner("k0000".to_owned()..="k9999".to_owned()).await?;
        let mut pairs = Vec::new();
        while let Some(pair) = scanner.next().await? {
            pairs.push(pair);
        }
        Ok(pairs)
    }

    /// client-go store liveness on the scanner path: a page sent to a dead leader store fails
    /// once, the store is found unreachable, and later pages go to another voter
    /// (`isLeaderCandidate`) instead of each rediscovering the dead store; once the
    /// health-check loop sees the store back, pages return to it.
    #[tokio::test(start_paused = true)]
    async fn scanner_skips_unreachable_leader_until_reachable() {
        let fixture = DeadLeaderFixture::new();
        let data = scan_data();
        let expected: Vec<KvPair> = data
            .iter()
            .map(|(key, value)| KvPair::new(key.clone(), value.clone()))
            .collect();
        let accesses = Arc::new(Mutex::new(Vec::new()));
        let accesses_c = accesses.clone();
        let down = fixture.down.clone();
        let client = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let store_id = scan_target_store(req);
            accesses_c.lock().unwrap().push(store_id);
            match store_id {
                41 if down.load(Ordering::SeqCst) => Err(crate::Error::GrpcAPI(
                    tonic::Status::unavailable("connection refused"),
                )),
                // A follower that knows the new leader.
                44 => Ok(Box::new(scan_not_leader(45, 3)) as Box<dyn Any>),
                _ => {
                    let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
                    Ok(Box::new(mock_scan_response(&data, scan)) as Box<dyn Any>)
                }
            }
        });
        let pd_client = Arc::new(fixture.pd_client(client));
        let liveness = pd_client.store_liveness().unwrap();
        let fast = || crate::Backoff::no_jitter_backoff(1, 1, 10);
        let take = || std::mem::take(&mut *accesses.lock().unwrap());

        assert_eq!(scan_all(&pd_client, fast()).await.unwrap(), expected);
        assert_eq!(take(), [41, 44, 45]);
        assert_eq!(fixture.probes.load(Ordering::SeqCst), 1);
        assert_eq!(liveness.get(41), Liveness::Unreachable);

        // PD keeps reporting the dead store as the leader: while it is unreachable it is not
        // tried, and no scan probes it again.
        for _ in 0..3 {
            fixture.reload_from_pd();
            assert_eq!(scan_all(&pd_client, fast()).await.unwrap(), expected);
            assert_eq!(take(), [44, 45]);
        }
        assert_eq!(fixture.probes.load(Ordering::SeqCst), 1);

        fixture.down.store(false, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(liveness.get(41), Liveness::Reachable);
        fixture.reload_from_pd();
        assert_eq!(scan_all(&pd_client, fast()).await.unwrap(), expected);
        assert_eq!(take(), [41]);
    }

    /// A voter answering in place of the unreachable leader becomes the cached leader; a
    /// NotLeader hint naming the unreachable store backs off before the next attempt.
    #[tokio::test(start_paused = true)]
    async fn scanner_backs_off_on_hint_to_unreachable_leader() {
        let fixture = DeadLeaderFixture::new();
        let data = scan_data();
        let accesses = Arc::new(Mutex::new(Vec::new()));
        let accesses_c = accesses.clone();
        let stale_hints = Arc::new(AtomicUsize::new(2));
        let client = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let store_id = scan_target_store(req);
            accesses_c.lock().unwrap().push(store_id);
            assert_ne!(store_id, 41, "the unreachable leader is not tried");
            if stale_hints
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                return Ok(Box::new(scan_not_leader(41, 1)) as Box<dyn Any>);
            }
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            Ok(Box::new(mock_scan_response(&data, scan)) as Box<dyn Any>)
        });
        let pd_client = Arc::new(fixture.pd_client(client));
        assert_eq!(
            pd_client.store_liveness().unwrap().check(41).await,
            Liveness::Unreachable
        );

        let start = tokio::time::Instant::now();
        let pairs = scan_all(&pd_client, crate::Backoff::no_jitter_backoff(100, 100, 10))
            .await
            .unwrap();
        assert_eq!(pairs.len(), 3);
        assert_eq!(*accesses.lock().unwrap(), [44, 44, 44]);
        // The hints to the unreachable leader are not written to the cache.
        assert_eq!(*fixture.leader_updates.lock().unwrap(), [44]);
        assert!(
            start.elapsed() >= Duration::from_millis(200),
            "{:?}",
            start.elapsed()
        );
    }

    struct RegionCacheBackedPdClient {
        cache: Arc<crate::region_cache::RegionCache<TestRetryPdClient>>,
        kv: MockKvClient,
    }

    struct TestRetryPdClient {
        regions: Mutex<Vec<RegionWithLeader>>,
        get_region_calls: AtomicUsize,
        get_prev_region_calls: AtomicUsize,
        get_store_calls: AtomicUsize,
    }

    #[async_trait]
    impl crate::pd::RetryClientTrait for TestRetryPdClient {
        async fn get_region(self: Arc<Self>, key: Vec<u8>) -> crate::Result<RegionWithLeader> {
            self.get_region_calls.fetch_add(1, Ordering::SeqCst);
            let k: Key = key.clone().into();
            self.regions
                .lock()
                .unwrap()
                .iter()
                .find(|r| r.contains(&k))
                .cloned()
                .ok_or(crate::Error::RegionForKeyNotFound { key })
        }

        async fn get_prev_region(self: Arc<Self>, key: Vec<u8>) -> crate::Result<RegionWithLeader> {
            self.get_prev_region_calls.fetch_add(1, Ordering::SeqCst);
            let k: Key = key.clone().into();
            let regions = self.regions.lock().unwrap();
            let current = regions
                .iter()
                .find(|r| r.contains(&k))
                .cloned()
                .ok_or_else(|| crate::Error::RegionForKeyNotFound { key: key.clone() })?;
            regions
                .iter()
                .find(|r| {
                    !current.region.start_key.is_empty()
                        && r.region.end_key == current.region.start_key
                })
                .cloned()
                .ok_or(crate::Error::RegionForKeyNotFound { key })
        }

        async fn get_region_by_id(
            self: Arc<Self>,
            id: RegionId,
        ) -> crate::Result<RegionWithLeader> {
            self.regions
                .lock()
                .unwrap()
                .iter()
                .find(|r| r.id() == id)
                .cloned()
                .ok_or(crate::Error::RegionNotFoundInResponse { region_id: id })
        }

        async fn get_store(
            self: Arc<Self>,
            id: crate::region::StoreId,
        ) -> crate::Result<Option<metapb::Store>> {
            self.get_store_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Some(metapb::Store {
                id,
                address: format!("127.0.0.1:{}", 20160 + id),
                ..Default::default()
            }))
        }

        async fn get_all_stores(self: Arc<Self>) -> crate::Result<Vec<metapb::Store>> {
            Ok(Vec::new())
        }

        async fn get_timestamp(self: Arc<Self>) -> crate::Result<Timestamp> {
            Ok(Timestamp::default())
        }

        async fn get_timestamp_silent(self: Arc<Self>) -> crate::Result<Timestamp> {
            Ok(Timestamp::default())
        }

        async fn update_safepoint(self: Arc<Self>, safepoint: u64) -> crate::Result<u64> {
            Ok(safepoint)
        }

        async fn get_external_timestamp(self: Arc<Self>) -> crate::Result<u64> {
            Ok(0)
        }

        async fn load_keyspace(&self, _keyspace: &str) -> crate::Result<keyspacepb::KeyspaceMeta> {
            unreachable!()
        }
    }

    #[async_trait]
    impl PdClient for RegionCacheBackedPdClient {
        type KvClient = MockKvClient;

        async fn map_region_to_store(
            self: Arc<Self>,
            region: RegionWithLeader,
        ) -> crate::Result<RegionStore> {
            let store_id = region.get_store_id()?;
            let store = self.cache.get_store_by_id(store_id).await?;
            Ok(RegionStore::new(region, Arc::new(self.kv.clone())).with_store(store))
        }

        async fn region_for_key(&self, key: &Key) -> crate::Result<RegionWithLeader> {
            self.cache.get_region_by_key(key).await
        }

        async fn region_for_end_key(&self, end_key: &Key) -> crate::Result<RegionWithLeader> {
            self.cache.get_region_by_end_key(end_key).await
        }

        async fn region_for_id(&self, id: RegionId) -> crate::Result<RegionWithLeader> {
            self.cache.get_region_by_id(id).await
        }

        async fn cached_region_for_ver_id(
            &self,
            ver_id: &RegionVerId,
        ) -> crate::Result<Option<RegionWithLeader>> {
            Ok(self.cache.get_cached_region_by_ver_id(ver_id).await)
        }

        async fn all_stores(&self) -> crate::Result<Vec<Store>> {
            Ok(vec![Store::new(Arc::new(self.kv.clone()))])
        }

        async fn get_timestamp(self: Arc<Self>) -> crate::Result<Timestamp> {
            Ok(Timestamp::default())
        }

        async fn update_safepoint(self: Arc<Self>, safepoint: u64) -> crate::Result<u64> {
            Ok(safepoint)
        }

        async fn get_external_timestamp(self: Arc<Self>) -> crate::Result<u64> {
            Ok(0)
        }

        async fn load_keyspace(&self, _keyspace: &str) -> crate::Result<keyspacepb::KeyspaceMeta> {
            unreachable!()
        }

        async fn update_leader(
            &self,
            ver_id: RegionVerId,
            leader: metapb::Peer,
        ) -> crate::Result<()> {
            self.cache.update_leader(ver_id, leader).await
        }

        async fn invalidate_region_cache(&self, ver_id: RegionVerId) {
            self.cache.invalidate_region_cache(ver_id).await;
        }

        async fn invalidate_store_cache(&self, store_id: crate::region::StoreId) {
            self.cache.invalidate_store_cache(store_id).await;
        }

        async fn store_labels(
            &self,
            store_id: crate::region::StoreId,
        ) -> crate::Result<Vec<metapb::StoreLabel>> {
            self.cache.get_store_labels(store_id).await
        }

        async fn on_region_epoch_not_match(
            &self,
            ver_id: RegionVerId,
            leader_hint_store_id: Option<crate::region::StoreId>,
            current_regions: Vec<metapb::Region>,
        ) -> crate::region_cache::EpochNotMatchOutcome {
            self.cache
                .on_region_epoch_not_match(ver_id, leader_hint_store_id, current_regions)
                .await
        }
    }

    async fn collect_kv_scanner<PdC: PdClient>(
        scanner: &mut super::KVScanner<PdC>,
    ) -> crate::Result<Vec<KvPair>> {
        let mut out = Vec::new();
        while let Some(pair) = scanner.next().await? {
            out.push(pair);
        }
        Ok(out)
    }

    #[test]
    fn encode_txn_bounds_max_keyspace_unbounded_does_not_wrap() {
        let max_ks = Keyspace::Enable {
            keyspace_id: 0x00ff_ffff,
        };
        let (lower, upper) = super::encode_txn_bounds(&Key::EMPTY, None, max_ks);
        assert_eq!(lower, vec![b'x', 0xff, 0xff, 0xff]);
        assert_eq!(upper, vec![b'y', 0x00, 0x00, 0x00]);
        assert!(lower < upper);

        let (lower2, upper2) = super::encode_txn_bounds(&Key::from(b"abc".to_vec()), None, max_ks);
        assert_eq!(lower2, vec![b'x', 0xff, 0xff, 0xff, b'a', b'b', b'c']);
        assert_eq!(upper2, vec![b'y', 0x00, 0x00, 0x00]);
        assert!(lower2 < upper2);

        let (lower3, upper3) = super::encode_txn_bounds(&Key::EMPTY, Some(&Key::EMPTY), max_ks);
        assert_eq!(lower3, vec![b'x', 0xff, 0xff, 0xff]);
        assert_eq!(upper3, vec![b'y', 0x00, 0x00, 0x00]);
    }

    #[rstest::rstest]
    #[case(Keyspace::Disable)]
    #[case(Keyspace::Enable { keyspace_id: 0 })]
    #[case(Keyspace::Enable { keyspace_id: 0x00ff_ffff })]
    #[tokio::test]
    async fn kv_scanner_forward_and_reverse_across_three_regions_with_region_cache(
        #[case] keyspace: Keyspace,
    ) {
        let r1 = scanner_test_region(1, vec![], vec![b'm'], 1);
        let r2 = scanner_test_region(2, vec![b'm'], vec![b'z'], 1);
        let r3 = scanner_test_region(3, vec![b'z'], vec![], 1);
        let regions = match keyspace {
            Keyspace::Disable => vec![r1, r2, r3],
            Keyspace::Enable { .. } => vec![
                scanner_test_region(
                    1,
                    vec![],
                    Key::from(b"m".to_vec())
                        .encode_keyspace(keyspace, KeyMode::Txn)
                        .into(),
                    1,
                ),
                scanner_test_region(
                    2,
                    Key::from(b"m".to_vec())
                        .encode_keyspace(keyspace, KeyMode::Txn)
                        .into(),
                    Key::from(b"z".to_vec())
                        .encode_keyspace(keyspace, KeyMode::Txn)
                        .into(),
                    1,
                ),
                scanner_test_region(
                    3,
                    Key::from(b"z".to_vec())
                        .encode_keyspace(keyspace, KeyMode::Txn)
                        .into(),
                    vec![],
                    1,
                ),
            ],
            _ => unreachable!(),
        };

        let mut data = BTreeMap::new();
        for raw_key in [b"a0".as_slice(), b"a1", b"m0", b"m1", b"m2", b"z0", b"z1"] {
            let enc: Vec<u8> = Key::from(raw_key.to_vec())
                .encode_keyspace(keyspace, KeyMode::Txn)
                .into();
            data.insert(
                enc,
                format!("val_{}", String::from_utf8_lossy(raw_key)).into_bytes(),
            );
        }
        let expected_fwd: Vec<KvPair> =
            [b"a0".as_slice(), b"a1", b"m0", b"m1", b"m2", b"z0", b"z1"]
                .into_iter()
                .map(|k| {
                    KvPair::new(
                        k.to_vec(),
                        format!("val_{}", String::from_utf8_lossy(k)).into_bytes(),
                    )
                })
                .collect();
        let expected_rev: Vec<KvPair> = expected_fwd.iter().cloned().rev().collect();

        let retry_pd = Arc::new(TestRetryPdClient {
            regions: Mutex::new(regions),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let cache = Arc::new(crate::region_cache::RegionCache::new(retry_pd.clone()));
        let recorded_reqs = Arc::new(Mutex::new(Vec::new()));
        let recorded_reqs_c = recorded_reqs.clone();
        let data_c = data.clone();
        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            recorded_reqs_c.lock().unwrap().push((
                scan.start_key.clone(),
                scan.end_key.clone(),
                scan.limit,
                scan.reverse,
            ));
            Ok(Box::new(mock_scan_response(&data_c, scan)) as Box<dyn Any>)
        });
        let pd_client = Arc::new(RegionCacheBackedPdClient {
            cache: cache.clone(),
            kv,
        });

        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client.clone(),
            TransactionOptions::new_optimistic().read_only(),
            keyspace,
        );

        // 1. Reverse scan across full range (..) on cold cache -> exercises GetRegion & GetPrevRegion.
        let mut rev_scanner = txn.owned_scanner(
            (..).into(),
            super::ScanOptions::default().reverse(true).batch_size(2),
        );
        let rev_pairs = collect_kv_scanner(&mut rev_scanner).await.unwrap();
        assert_eq!(rev_pairs, expected_rev);
        assert_invalid_scanner(rev_scanner.next().await);
        // Under Keyspace::Disable, empty end_key finds r3 by walking r1->r2->r3 (caching all 3).
        // Under Keyspace::Enable, bounded keyspace upper x\0\0\1 finds r3 directly via GetRegion
        // and stepping back across r3.start and r2.start caches r2 and r1 via GetPrevRegion.
        let misses_after_cold_rev = retry_pd.get_region_calls.load(Ordering::SeqCst);
        let prev_misses_after_cold_rev = retry_pd.get_prev_region_calls.load(Ordering::SeqCst);
        assert!(misses_after_cold_rev >= 1);
        match keyspace {
            Keyspace::Disable => assert_eq!(prev_misses_after_cold_rev, 0),
            Keyspace::Enable { .. } => assert_eq!(prev_misses_after_cold_rev, 2),
            _ => unreachable!(),
        }

        // 2. Second reverse scan hits warm cache with ZERO PD RPCs.
        let mut rev_warm = txn.owned_scanner(
            (..).into(),
            super::ScanOptions::default().reverse(true).batch_size(2),
        );
        assert_eq!(
            collect_kv_scanner(&mut rev_warm).await.unwrap(),
            expected_rev
        );
        assert_eq!(
            retry_pd.get_region_calls.load(Ordering::SeqCst),
            misses_after_cold_rev
        );
        assert_eq!(
            retry_pd.get_prev_region_calls.load(Ordering::SeqCst),
            prev_misses_after_cold_rev
        );

        // 3. Invalidate r1 & r2, then reverse scan bounded end=z -> forces cache misses hitting GetPrevRegion.
        for rid in [1, 2] {
            let r = pd_client.region_for_id(rid).await.unwrap();
            pd_client.invalidate_region_cache(r.ver_id()).await;
        }
        let mut rev_boundary = txn.owned_scanner(
            (..b"z".to_vec()).into(),
            super::ScanOptions::default().reverse(true).batch_size(10),
        );
        let got_boundary = collect_kv_scanner(&mut rev_boundary).await.unwrap();
        let expected_before_z: Vec<KvPair> = expected_rev
            .iter()
            .filter(|p| p.key() < &Key::from(b"z".to_vec()))
            .cloned()
            .collect();
        assert_eq!(got_boundary, expected_before_z);
        assert_eq!(
            retry_pd.get_prev_region_calls.load(Ordering::SeqCst),
            prev_misses_after_cold_rev + 2,
            "cache misses on region start boundaries [z] and [m] must invoke GetPrevRegion"
        );

        // 4. Forward scan across all 3 regions with batch_size=2.
        let mut fwd_scanner = txn.owned_scanner(
            (..).into(),
            super::ScanOptions::default().reverse(false).batch_size(2),
        );
        let fwd_pairs = collect_kv_scanner(&mut fwd_scanner).await.unwrap();
        assert_eq!(fwd_pairs, expected_fwd);
        assert_invalid_scanner(fwd_scanner.next().await);
    }

    #[tokio::test]
    async fn kv_scanner_batch_size_boundaries_short_pages_and_empty_inverted_ranges() {
        let mut data = BTreeMap::new();
        // Put 4 items in region2 ([10], [250, 250]) and 1 item in region3 ([250, 250], []);
        // region1 ([], [10]) is empty.
        for i in 0..4u8 {
            data.insert(vec![20, i], vec![i]);
        }
        data.insert(vec![250, 250, 1], vec![99]);

        let recorded_limits = Arc::new(Mutex::new(Vec::new()));
        let recorded_reqs = Arc::new(Mutex::new(Vec::new()));
        let limits_c = recorded_limits.clone();
        let reqs_c = recorded_reqs.clone();
        let data_c = data.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
                limits_c.lock().unwrap().push(scan.limit);
                reqs_c.lock().unwrap().push((
                    scan.start_key.clone(),
                    scan.end_key.clone(),
                    scan.reverse,
                    scan.key_only,
                    scan.sample_step,
                ));
                Ok(Box::new(mock_scan_response(&data_c, scan)) as Box<dyn Any>)
            },
        )));

        let txn = Transaction::new(
            Timestamp::from_version(50),
            pd_client,
            TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        );

        // 1. Inverted and empty ranges produce 0 RPCs for both forward and reverse.
        for range in [
            BoundRange::from("z".to_owned().."a".to_owned()),
            BoundRange::from("a".to_owned().."a".to_owned()),
            BoundRange::from("b".to_owned()..="a".to_owned()),
        ] {
            for reverse in [false, true] {
                let mut s = txn.owned_scanner(
                    range.clone(),
                    super::ScanOptions::default().reverse(reverse).batch_size(4),
                );
                assert_eq!(s.next().await.unwrap(), None);
                assert_invalid_scanner(s.next().await);
            }
        }
        assert!(recorded_reqs.lock().unwrap().is_empty());

        // 2. batch_size <= 1 falls back to 256.
        for bad_batch_size in [0, 1] {
            let mut s = txn.owned_scanner(
                (..).into(),
                super::ScanOptions::default().batch_size(bad_batch_size),
            );
            assert_eq!(collect_kv_scanner(&mut s).await.unwrap().len(), 5);
            assert!(recorded_limits
                .lock()
                .unwrap()
                .iter()
                .all(|&lim| lim == super::SCANNER_BATCH_SIZE));
            recorded_limits.lock().unwrap().clear();
            recorded_reqs.lock().unwrap().clear();
        }

        // 3. Reverse scan exact-multiple full page (4 pairs in region2 with batch_size = 2):
        // region3 (1 pair, short page) -> region2 page 1 ([20,3],[20,2], full) ->
        // region2 page 2 ([20,1],[20,0], full) -> region2 page 3 (empty, short -> advances to r1) ->
        // region1 (empty, loc.start_key == "" -> EOF).
        let mut rev_exact = txn.owned_scanner(
            (..).into(),
            super::ScanOptions::default().reverse(true).batch_size(2),
        );
        let rev_pairs = collect_kv_scanner(&mut rev_exact).await.unwrap();
        let expected_rev: Vec<KvPair> = data
            .iter()
            .rev()
            .map(|(k, v)| KvPair::new(k.clone(), v.clone()))
            .collect();
        assert_eq!(rev_pairs, expected_rev);
        let trace = std::mem::take(&mut *recorded_reqs.lock().unwrap());
        assert_eq!(
            trace,
            vec![
                (vec![], vec![250, 250], true, false, 0),
                (vec![250, 250], vec![10], true, false, 0),
                (vec![20, 2], vec![10], true, false, 0),
                (vec![20, 0], vec![10], true, false, 0),
                (vec![10], vec![], true, false, 0),
            ]
        );

        // 4. Reverse full page stops immediately without extra RPC when last_key == lower_bound.
        let mut rev_bounded_exact = txn.owned_scanner(
            (vec![20, 0]..vec![20, 4]).into(),
            super::ScanOptions::default().reverse(true).batch_size(2),
        );
        let got = collect_kv_scanner(&mut rev_bounded_exact).await.unwrap();
        assert_eq!(got.len(), 4);
        assert_eq!(
            recorded_reqs.lock().unwrap().len(),
            2,
            "full page ending exactly on lower_bound [20,0] stops with 0 extra RPCs"
        );
        recorded_reqs.lock().unwrap().clear();

        // 5. key_only and sample_step propagate cleanly.
        let mut sampled = txn.owned_scanner(
            (vec![20, 0]..vec![20, 4]).into(),
            super::ScanOptions::default()
                .key_only(true)
                .sample_step(2)
                .batch_size(10),
        );
        let sampled_pairs = collect_kv_scanner(&mut sampled).await.unwrap();
        assert_eq!(
            sampled_pairs,
            vec![
                KvPair::new(vec![20, 0], vec![]),
                KvPair::new(vec![20, 2], vec![]),
            ]
        );
        assert_eq!(
            *recorded_reqs.lock().unwrap(),
            vec![(vec![20, 0], vec![20, 4], false, true, 2)]
        );
    }

    #[tokio::test]
    async fn kv_scanner_reverse_split_relocates_using_region_for_end_key() {
        let data: BTreeMap<Vec<u8>, Vec<u8>> = (0..300u32)
            .map(|i| {
                (
                    format!("k{i:04}").into_bytes(),
                    format!("v{i}").into_bytes(),
                )
            })
            .collect();
        let split = Arc::new(AtomicBool::new(false));
        let first_request = Arc::new(AtomicBool::new(true));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let split_c = split.clone();
        let first_c = first_request.clone();
        let reqs_c = requests.clone();
        let data_c = data.clone();
        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            reqs_c.lock().unwrap().push((
                scan.start_key.clone(),
                scan.end_key.clone(),
                scan.reverse,
            ));
            if first_c.swap(false, Ordering::SeqCst) {
                split_c.store(true, Ordering::SeqCst);
                return Ok(Box::new(kvrpcpb::ScanResponse {
                    region_error: Some(Box::new(errorpb::Error {
                        epoch_not_match: Some(Default::default()),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            Ok(Box::new(mock_scan_response(&data_c, scan)) as Box<dyn Any>)
        });
        let pd_client = Arc::new(SplitPdClient {
            inner: Arc::new(MockPdClient::new(kv)),
            split,
        });
        let txn = Transaction::new(
            Timestamp::from_version(50),
            pd_client,
            TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        );
        let mut scanner = txn.owned_scanner(
            ("k0000".to_owned()..="k0299".to_owned()).into(),
            super::ScanOptions::default().reverse(true).batch_size(256),
        );
        let got = collect_kv_scanner(&mut scanner).await.unwrap();
        let expected: Vec<KvPair> = data
            .iter()
            .rev()
            .map(|(k, v)| KvPair::new(k.clone(), v.clone()))
            .collect();
        assert_eq!(got, expected);
        assert_eq!(
            *requests.lock().unwrap(),
            vec![
                (b"k0299\0".to_vec(), b"k0000".to_vec(), true),
                (b"k0299\0".to_vec(), b"k0150".to_vec(), true),
                (b"k0150".to_vec(), b"k0000".to_vec(), true),
            ]
        );
    }

    #[rstest::rstest]
    #[case(false)]
    #[case(true)]
    #[tokio::test]
    async fn kv_scanner_response_error_vs_pair_error_lock_resolution(#[case] key_only: bool) {
        let resp_locked = Arc::new(AtomicBool::new(true));
        let scan_calls = Arc::new(AtomicUsize::new(0));
        let resolve_calls = Arc::new(AtomicUsize::new(0));
        let get_calls = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));

        let resp_locked_c = resp_locked.clone();
        let scan_calls_c = scan_calls.clone();
        let resolve_calls_c = resolve_calls.clone();
        let get_calls_c = get_calls.clone();

        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            if let Some(scan) = req.downcast_ref::<kvrpcpb::ScanRequest>() {
                let n = scan_calls_c.fetch_add(1, Ordering::SeqCst);
                assert_eq!(scan.key_only, key_only);
                if resp_locked_c.load(Ordering::SeqCst) {
                    return Ok(Box::new(kvrpcpb::ScanResponse {
                        error: Some(Box::new(kvrpcpb::KeyError {
                            locked: Some(kvrpcpb::LockInfo {
                                key: b"k1".to_vec(),
                                primary_lock: b"pk_resp".to_vec(),
                                lock_version: 10,
                                lock_ttl: 3000,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        pairs: Vec::new(),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if n == 1 {
                    // Full page (batch_size = 3):
                    // - k1: plain pair
                    // - k2: pair.error lock whose Get returns None -> must be skipped even with key_only=true
                    // - k3: empty pair.key with pair.error.locked.key="k3" at end of full page!
                    return Ok(Box::new(kvrpcpb::ScanResponse {
                        pairs: vec![
                            kvrpcpb::KvPair {
                                key: b"k1".to_vec(),
                                value: if key_only { vec![] } else { b"v1".to_vec() },
                                ..Default::default()
                            },
                            kvrpcpb::KvPair {
                                key: b"k2".to_vec(),
                                value: vec![],
                                error: Some(Box::new(kvrpcpb::KeyError {
                                    locked: Some(kvrpcpb::LockInfo {
                                        key: b"k2".to_vec(),
                                        primary_lock: b"k2".to_vec(),
                                        lock_version: 11,
                                        ..Default::default()
                                    }),
                                    ..Default::default()
                                })),
                                ..Default::default()
                            },
                            kvrpcpb::KvPair {
                                // Empty pair.key must fall back to pair.error.locked.key
                                key: Vec::new(),
                                value: Vec::new(),
                                error: Some(Box::new(kvrpcpb::KeyError {
                                    locked: Some(kvrpcpb::LockInfo {
                                        key: b"k3".to_vec(),
                                        primary_lock: b"k3".to_vec(),
                                        lock_version: 12,
                                        ..Default::default()
                                    }),
                                    ..Default::default()
                                })),
                                ..Default::default()
                            },
                        ],
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if scan.start_key == b"k3\0" {
                    // Page 2 after full page with empty pair.key="k3" resumed at k3\0.
                    return Ok(Box::new(kvrpcpb::ScanResponse {
                        pairs: vec![kvrpcpb::KvPair {
                            key: b"k4".to_vec(),
                            value: if key_only { vec![] } else { b"v4".to_vec() },
                            ..Default::default()
                        }],
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                panic!("unexpected scan request: {scan:?}");
            }
            if let Some(check) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                assert_eq!(check.primary_key, b"pk_resp");
                return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                    action: kvrpcpb::Action::LockNotExistRollback as i32,
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::ResolveLockRequest>() {
                resolve_calls_c.fetch_add(1, Ordering::SeqCst);
                resp_locked_c.store(false, Ordering::SeqCst);
                return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
            }
            if let Some(get) = req.downcast_ref::<kvrpcpb::GetRequest>() {
                get_calls_c.lock().unwrap().push(get.key.clone());
                if get.key == b"k2" {
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        not_found: true,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if get.key == b"k3" {
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        value: b"v3_resolved".to_vec(),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                panic!("unexpected Get key: {:?}", get.key);
            }
            panic!("unexpected request type: {:?}", req.type_id());
        });

        let pd_client = Arc::new(MockPdClient::new(kv));
        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        );
        let mut scanner = txn.owned_scanner(
            (b"k1".to_vec()..b"k9".to_vec()).into(),
            super::ScanOptions::default()
                .batch_size(3)
                .key_only(key_only),
        );

        // First next() handles ScanResponse.error lock retry, then emits k1 immediately WITHOUT
        // resolving k2/k3 yet!
        let p1 = scanner.next().await.unwrap().unwrap();
        assert_eq!(
            p1,
            KvPair::new(
                b"k1".to_vec(),
                if key_only { vec![] } else { b"v1".to_vec() }
            )
        );
        assert_eq!(scan_calls.load(Ordering::SeqCst), 2);
        assert_eq!(resolve_calls.load(Ordering::SeqCst), 1);
        assert!(
            get_calls.lock().unwrap().is_empty(),
            "single-key Get must only run when advancing to locked pair"
        );

        // Advancing past k1 hits k2 (Get returns None -> skipped even when key_only=true),
        // then hits k3 (empty pair.key populated from locked.key -> Get returns v3_resolved).
        let p2 = scanner.next().await.unwrap().unwrap();
        assert_eq!(p2, KvPair::new(b"k3".to_vec(), b"v3_resolved".to_vec()));
        assert_eq!(
            *get_calls.lock().unwrap(),
            vec![b"k2".to_vec(), b"k3".to_vec()]
        );

        // Page 2 resumed at k3\0 and returned k4, then EOF.
        let p3 = scanner.next().await.unwrap().unwrap();
        assert_eq!(
            p3,
            KvPair::new(
                b"k4".to_vec(),
                if key_only { vec![] } else { b"v4".to_vec() }
            )
        );
        assert_eq!(scanner.next().await.unwrap(), None);
        assert_invalid_scanner(scanner.next().await);
    }

    #[tokio::test]
    async fn kv_scanner_non_lock_key_errors_and_max_ts_pair_lock() {
        // 1. Response-level non-lock KeyError returns Error::KeyError without lock resolution.
        let pd_resp_err = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
                Ok(Box::new(kvrpcpb::ScanResponse {
                    error: Some(Box::new(kvrpcpb::KeyError {
                        abort: "resp_aborted".to_owned(),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_resp_err,
            TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        );
        let mut s = txn.owned_scanner((..).into(), super::ScanOptions::default());
        assert!(matches!(
            s.next().await,
            Err(crate::Error::KeyError(e)) if e.abort == "resp_aborted"
        ));
        assert_invalid_scanner(s.next().await);

        // 2. Pair-level non-lock KeyError returns Error::KeyError without issuing Get.
        let pd_pair_err = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
                Ok(Box::new(kvrpcpb::ScanResponse {
                    pairs: vec![kvrpcpb::KvPair {
                        key: b"k1".to_vec(),
                        error: Some(Box::new(kvrpcpb::KeyError {
                            retryable: "pair_retryable".to_owned(),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_pair_err,
            TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        );
        let mut s = txn.owned_scanner((..).into(), super::ScanOptions::default());
        assert!(matches!(
            s.next().await,
            Err(crate::Error::KeyError(e)) if e.retryable == "pair_retryable"
        ));
        assert_invalid_scanner(s.next().await);

        // 3. Empty resolved value on pair lock is skipped, and MaxTS single-key Get works cleanly.
        let get_reqs = Arc::new(Mutex::new(Vec::new()));
        let get_reqs_c = get_reqs.clone();
        let pd_max_ts = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.downcast_ref::<kvrpcpb::ScanRequest>().is_some() {
                    return Ok(Box::new(kvrpcpb::ScanResponse {
                        pairs: vec![
                            kvrpcpb::KvPair {
                                key: b"k_empty".to_vec(),
                                error: Some(Box::new(kvrpcpb::KeyError {
                                    locked: Some(kvrpcpb::LockInfo {
                                        key: b"k_empty".to_vec(),
                                        primary_lock: b"k_empty".to_vec(),
                                        lock_version: 5,
                                        ..Default::default()
                                    }),
                                    ..Default::default()
                                })),
                                ..Default::default()
                            },
                            kvrpcpb::KvPair {
                                key: b"k_live".to_vec(),
                                value: b"ok".to_vec(),
                                ..Default::default()
                            },
                        ],
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(get) = req.downcast_ref::<kvrpcpb::GetRequest>() {
                    get_reqs_c
                        .lock()
                        .unwrap()
                        .push((get.key.clone(), get.version));
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        value: Vec::new(),
                        not_found: false,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                panic!("unexpected request");
            },
        )));
        let max_txn = Transaction::new(
            Timestamp::from_version(u64::MAX),
            pd_max_ts,
            TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        );
        let mut s = max_txn.owned_scanner((b"k".to_vec()..).into(), super::ScanOptions::default());
        assert_eq!(
            s.next().await.unwrap().unwrap(),
            KvPair::new(b"k_live".to_vec(), b"ok".to_vec())
        );
        assert_eq!(
            *get_reqs.lock().unwrap(),
            vec![(b"k_empty".to_vec(), u64::MAX)]
        );
    }

    #[tokio::test]
    async fn kv_scanner_page_stepping_visibility_hooks_and_mutex_release() {
        let mut data = BTreeMap::new();
        data.insert(vec![15], b"v15".to_vec());
        data.insert(vec![25], b"v25".to_vec());
        let data_c = data.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(scan) = req.downcast_ref::<kvrpcpb::ScanRequest>() {
                    let mut resp = mock_scan_response(&data_c, scan);
                    if let Some(p) = resp.pairs.iter_mut().find(|p| p.key == vec![25]) {
                        p.value.clear();
                        p.error = Some(Box::new(kvrpcpb::KeyError {
                            locked: Some(kvrpcpb::LockInfo {
                                key: vec![25],
                                lock_version: 7,
                                ..Default::default()
                            }),
                            ..Default::default()
                        }));
                    }
                    return Ok(Box::new(resp) as Box<dyn Any>);
                }
                if let Some(get) = req.downcast_ref::<kvrpcpb::GetRequest>() {
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        value: data_c.get(&get.key).cloned().unwrap_or_default(),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                panic!("unexpected request");
            },
        )));

        // Mimic tidb-store::KVSnapshot holding Transaction/Snapshot behind tokio::sync::Mutex:
        // create KVScanner under the lock, release the lock immediately, and stream outside it.
        let snapshot_mutex = Arc::new(tokio::sync::Mutex::new(Transaction::new(
            Timestamp::from_version(50),
            pd_client,
            TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        )));

        let mut scanner = {
            let guard = snapshot_mutex.lock().await;
            guard.owned_scanner((..).into(), super::ScanOptions::default())
        };
        // Mutex is already released and acquirable before/between scanner RPCs.
        let _reacquire = snapshot_mutex
            .try_lock()
            .expect("snapshot mutex must not be borrowed by KVScanner");

        // Page 1 hits empty region1 ([], [10]): next_page reports Fetched(0, has_more_pages=true) so
        // callers run check_visibility even on empty page RPCs.
        assert_eq!(
            scanner.next_page().await.unwrap(),
            super::PageStatus::Fetched {
                raw_pairs: 0,
                has_more_pages: true,
            }
        );
        assert!(scanner.next_in_page().await.unwrap().is_none());

        // Page 2 hits region2 ([10], [250, 250]) and fetches 2 pairs.
        assert_eq!(
            scanner.next_page().await.unwrap(),
            super::PageStatus::Fetched {
                raw_pairs: 2,
                has_more_pages: true,
            }
        );
        assert_eq!(scanner.current_page_remaining(), 2);

        // Calling next_page before draining buffered pairs must fail without dropping pairs or
        // invalidating the scanner.
        let unconsumed_err = scanner
            .next_page()
            .await
            .expect_err("next_page must reject unconsumed buffered pairs");
        assert!(
            unconsumed_err.to_string().contains("unconsumed pairs"),
            "unexpected error: {unconsumed_err:?}"
        );
        assert!(scanner.is_valid());
        assert_eq!(scanner.current_page_remaining(), 2);

        assert!(!scanner.next_pair_needs_lock_resolution());
        assert_eq!(
            scanner.next_in_page().await.unwrap().unwrap(),
            KvPair::new(vec![15], b"v15".to_vec())
        );
        // Reject again when 1 pair remains, then drain the remaining pair cleanly.
        assert!(scanner.next_page().await.is_err());
        assert!(scanner.is_valid());
        assert_eq!(scanner.current_page_remaining(), 1);
        assert!(scanner.next_pair_needs_lock_resolution());
        assert_eq!(
            scanner.next_in_page().await.unwrap().unwrap(),
            KvPair::new(vec![25], b"v25".to_vec())
        );
        assert_eq!(scanner.current_page_remaining(), 0);

        // Close cancels cleanly and releases state.
        scanner.close();
        assert!(!scanner.is_valid());
        assert!(!scanner.has_more_pages());
        assert_eq!(scanner.current_page_remaining(), 0);
        assert_invalid_scanner(scanner.next().await);
    }

    #[tokio::test(start_paused = true)]
    async fn kv_scanner_read_timeout_and_deadline_exceeded_retry() {
        let seen_deadlines = Arc::new(Mutex::new(Vec::new()));
        let seen_c = seen_deadlines.clone();
        let attempt = Arc::new(AtomicUsize::new(0));
        let attempt_c = attempt.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(scan) = req.downcast_ref::<kvrpcpb::ScanRequest>() {
                    let ctx = scan.context.as_ref().unwrap();
                    seen_c.lock().unwrap().push(ctx.max_execution_duration_ms);
                    if attempt_c.fetch_add(1, Ordering::SeqCst) == 0 {
                        return Ok(Box::new(kvrpcpb::ScanResponse {
                            region_error: Some(Box::new(errorpb::Error {
                                server_is_busy: Some(errorpb::ServerIsBusy {
                                    reason: "deadline is exceeded".to_owned(),
                                    ..Default::default()
                                }),
                                ..Default::default()
                            })),
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    return Ok(Box::new(kvrpcpb::ScanResponse {
                        pairs: vec![kvrpcpb::KvPair {
                            key: b"k1".to_vec(),
                            value: b"v1".to_vec(),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(get) = req.downcast_ref::<kvrpcpb::GetRequest>() {
                    let ms = get
                        .context
                        .as_ref()
                        .map_or(0, |c| c.max_execution_duration_ms);
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        value: ms.to_string().into_bytes(),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                panic!("unexpected request");
            },
        )));

        // TransactionOptions::read_timeout still applies to Get, NOT to ScanRequest when
        // ScanOptions::read_timeout is None (matching client-go scan.go:265).
        let mut txn = Transaction::new(
            Timestamp::from_version(50),
            pd_client.clone(),
            TransactionOptions::new_optimistic()
                .read_only()
                .request_source(Some("unit_test".to_owned()))
                .read_timeout(Some(Duration::from_millis(750))),
            Keyspace::Disable,
        );
        assert_eq!(
            txn.get(b"k_get".to_vec()).await.unwrap(),
            Some(b"750".to_vec())
        );

        let mut default_scanner = txn.owned_scanner(
            (b"k1".to_vec()..b"k9".to_vec()).into(),
            super::ScanOptions::default(),
        );
        let start = tokio::time::Instant::now();
        let got = collect_kv_scanner(&mut default_scanner).await.unwrap();
        assert_eq!(got, vec![KvPair::new(b"k1".to_vec(), b"v1".to_vec())]);
        assert!(start.elapsed() < Duration::from_millis(50));

        // Borrowed Scanner<'a> also must not inherit TransactionOptions::read_timeout.
        let mut borrowed = txn.scanner(b"k1".to_vec()..b"k9".to_vec()).await.unwrap();
        assert_eq!(
            borrowed.next().await.unwrap().unwrap(),
            KvPair::new(b"k1".to_vec(), b"v1".to_vec())
        );
        assert!(borrowed.next().await.unwrap().is_none());

        // Explicit ScanOptions::read_timeout(Some(..)) IS sent on first scan attempt and retried
        // immediately on ServerIsBusy("deadline is exceeded") with default timeout (0).
        attempt.store(0, Ordering::SeqCst);
        let mut timed_scanner = txn.owned_scanner(
            (b"k1".to_vec()..b"k9".to_vec()).into(),
            super::ScanOptions::default().read_timeout(Some(Duration::from_millis(400))),
        );
        let start_timed = tokio::time::Instant::now();
        let got_timed = collect_kv_scanner(&mut timed_scanner).await.unwrap();
        assert_eq!(got_timed, vec![KvPair::new(b"k1".to_vec(), b"v1".to_vec())]);
        assert!(start_timed.elapsed() < Duration::from_millis(50));
        assert_eq!(*seen_deadlines.lock().unwrap(), vec![0, 0, 0, 400, 0]);
    }

    #[tokio::test]
    async fn kv_scanner_survives_dropped_parent_snapshot_and_client() {
        use std::convert::Infallible;
        use std::task::Context;
        use std::task::Poll;

        use tonic::codegen::http;
        use tonic::codegen::Body;
        use tonic::codegen::BoxFuture;
        use tonic::codegen::Service;
        use tonic::codegen::StdError;
        use tonic::server::NamedService;
        use tonic::server::UnaryService;
        use tonic::transport::server::TcpIncoming;
        use tonic::transport::Server;

        use crate::proto::pdpb;
        use crate::BatchConfig;
        use crate::Config;
        use crate::TransactionClient;

        let encoded_split: Vec<u8> = Key::from(b"m".to_vec()).to_encoded().into();
        let peer = metapb::Peer {
            id: 101,
            store_id: 1,
            ..Default::default()
        };
        let r1 = metapb::Region {
            id: 1,
            start_key: Vec::new(),
            end_key: encoded_split.clone(),
            region_epoch: Some(metapb::RegionEpoch {
                conf_ver: 1,
                version: 1,
            }),
            peers: vec![peer.clone()],
            ..Default::default()
        };
        let r2 = metapb::Region {
            id: 2,
            start_key: encoded_split.clone(),
            end_key: Vec::new(),
            region_epoch: Some(metapb::RegionEpoch {
                conf_ver: 1,
                version: 1,
            }),
            peers: vec![peer.clone()],
            ..Default::default()
        };

        #[derive(Clone)]
        struct FakePd {
            pd_addr: String,
            tikv_addr: String,
            encoded_split: Vec<u8>,
            r1: metapb::Region,
            r2: metapb::Region,
            leader: metapb::Peer,
        }

        impl NamedService for FakePd {
            const NAME: &'static str = "pdpb.PD";
        }

        struct PdMembersSvc(String);
        impl UnaryService<pdpb::GetMembersRequest> for PdMembersSvc {
            type Response = pdpb::GetMembersResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(&mut self, _req: tonic::Request<pdpb::GetMembersRequest>) -> Self::Future {
                let member = pdpb::Member {
                    member_id: 1,
                    client_urls: vec![self.0.clone()],
                    ..Default::default()
                };
                futures::future::ready(Ok(tonic::Response::new(pdpb::GetMembersResponse {
                    header: Some(pdpb::ResponseHeader {
                        cluster_id: 42,
                        ..Default::default()
                    }),
                    members: vec![member.clone()],
                    leader: Some(member),
                    ..Default::default()
                })))
            }
        }

        struct PdRegionSvc {
            split: Vec<u8>,
            r1: metapb::Region,
            r2: metapb::Region,
            leader: metapb::Peer,
            prev: bool,
        }

        impl UnaryService<pdpb::GetRegionRequest> for PdRegionSvc {
            type Response = pdpb::GetRegionResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(&mut self, req: tonic::Request<pdpb::GetRegionRequest>) -> Self::Future {
                let key = &req.get_ref().region_key;
                let region = if self.prev {
                    if !key.is_empty() && key <= &self.split {
                        self.r1.clone()
                    } else {
                        self.r2.clone()
                    }
                } else if key < &self.split {
                    self.r1.clone()
                } else {
                    self.r2.clone()
                };
                futures::future::ready(Ok(tonic::Response::new(pdpb::GetRegionResponse {
                    header: Some(pdpb::ResponseHeader {
                        cluster_id: 42,
                        ..Default::default()
                    }),
                    region: Some(region),
                    leader: Some(self.leader.clone()),
                    ..Default::default()
                })))
            }
        }

        struct PdStoreSvc(String);
        impl UnaryService<pdpb::GetStoreRequest> for PdStoreSvc {
            type Response = pdpb::GetStoreResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(&mut self, req: tonic::Request<pdpb::GetStoreRequest>) -> Self::Future {
                futures::future::ready(Ok(tonic::Response::new(pdpb::GetStoreResponse {
                    header: Some(pdpb::ResponseHeader {
                        cluster_id: 42,
                        ..Default::default()
                    }),
                    store: Some(metapb::Store {
                        id: req.get_ref().store_id,
                        address: self.0.clone(),
                        ..Default::default()
                    }),
                    ..Default::default()
                })))
            }
        }

        impl<B> Service<http::Request<B>> for FakePd
        where
            B: Body + Send + 'static,
            B::Error: Into<StdError> + Send + 'static,
        {
            type Response = http::Response<tonic::body::BoxBody>;
            type Error = Infallible;
            type Future = BoxFuture<Self::Response, Self::Error>;

            fn poll_ready(
                &mut self,
                _: &mut Context<'_>,
            ) -> Poll<std::result::Result<(), Infallible>> {
                Poll::Ready(Ok(()))
            }

            fn call(&mut self, req: http::Request<B>) -> Self::Future {
                let path = req.uri().path().to_owned();
                let pd = self.clone();
                Box::pin(async move {
                    let resp = match path.as_str() {
                        "/pdpb.PD/GetMembers" => {
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                                .unary(PdMembersSvc(pd.pd_addr), req)
                                .await
                        }
                        "/pdpb.PD/GetRegion" => {
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                                .unary(
                                    PdRegionSvc {
                                        split: pd.encoded_split,
                                        r1: pd.r1,
                                        r2: pd.r2,
                                        leader: pd.leader,
                                        prev: false,
                                    },
                                    req,
                                )
                                .await
                        }
                        "/pdpb.PD/GetPrevRegion" => {
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                                .unary(
                                    PdRegionSvc {
                                        split: pd.encoded_split,
                                        r1: pd.r1,
                                        r2: pd.r2,
                                        leader: pd.leader,
                                        prev: true,
                                    },
                                    req,
                                )
                                .await
                        }
                        "/pdpb.PD/GetStore" => {
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                                .unary(PdStoreSvc(pd.tikv_addr), req)
                                .await
                        }
                        other => panic!("unexpected PD path: {other}"),
                    };
                    Ok(resp)
                })
            }
        }

        #[derive(Clone)]
        struct FakeTikv(Arc<BTreeMap<Vec<u8>, Vec<u8>>>);

        impl NamedService for FakeTikv {
            const NAME: &'static str = "tikvpb.Tikv";
        }

        struct KvScanSvc(Arc<BTreeMap<Vec<u8>, Vec<u8>>>);
        impl UnaryService<kvrpcpb::ScanRequest> for KvScanSvc {
            type Response = kvrpcpb::ScanResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(&mut self, req: tonic::Request<kvrpcpb::ScanRequest>) -> Self::Future {
                futures::future::ready(Ok(tonic::Response::new(mock_scan_response(
                    &self.0,
                    req.get_ref(),
                ))))
            }
        }

        impl<B> Service<http::Request<B>> for FakeTikv
        where
            B: Body + Send + 'static,
            B::Error: Into<StdError> + Send + 'static,
        {
            type Response = http::Response<tonic::body::BoxBody>;
            type Error = Infallible;
            type Future = BoxFuture<Self::Response, Self::Error>;

            fn poll_ready(
                &mut self,
                _: &mut Context<'_>,
            ) -> Poll<std::result::Result<(), Infallible>> {
                Poll::Ready(Ok(()))
            }

            fn call(&mut self, req: http::Request<B>) -> Self::Future {
                let path = req.uri().path().to_owned();
                let data = self.0.clone();
                Box::pin(async move {
                    let mut grpc = tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                    let resp = match path.as_str() {
                        "/tikvpb.Tikv/KvScan" => grpc.unary(KvScanSvc(data), req).await,
                        other => panic!("unexpected TiKV path: {other}"),
                    };
                    Ok(resp)
                })
            }
        }

        let mut data = BTreeMap::new();
        for (k, v) in [
            (b"a1".to_vec(), b"va1".to_vec()),
            (b"b1".to_vec(), b"vb1".to_vec()),
            (b"m1".to_vec(), b"vm1".to_vec()),
            (b"n1".to_vec(), b"vn1".to_vec()),
        ] {
            data.insert(k, v);
        }
        let expected_fwd = vec![
            KvPair::new(b"a1".to_vec(), b"va1".to_vec()),
            KvPair::new(b"b1".to_vec(), b"vb1".to_vec()),
            KvPair::new(b"m1".to_vec(), b"vm1".to_vec()),
            KvPair::new(b"n1".to_vec(), b"vn1".to_vec()),
        ];
        let expected_rev: Vec<KvPair> = expected_fwd.iter().cloned().rev().collect();

        let tikv_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tikv_addr = tikv_listener.local_addr().unwrap().to_string();
        let tikv_incoming = TcpIncoming::from_listener(tikv_listener, true, None).unwrap();
        let tikv_server = tokio::spawn(
            Server::builder()
                .add_service(FakeTikv(Arc::new(data.clone())))
                .serve_with_incoming(tikv_incoming),
        );

        let pd_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pd_addr = pd_listener.local_addr().unwrap().to_string();
        let pd_incoming = TcpIncoming::from_listener(pd_listener, true, None).unwrap();
        let pd_server = tokio::spawn(
            Server::builder()
                .add_service(FakePd {
                    pd_addr: pd_addr.clone(),
                    tikv_addr,
                    encoded_split,
                    r1,
                    r2,
                    leader: peer,
                })
                .serve_with_incoming(pd_incoming),
        );

        let config = Config::default().with_batch(BatchConfig {
            max_batch_size: 0,
            ..Default::default()
        });
        let client = TransactionClient::new_with_config(vec![pd_addr], config)
            .await
            .unwrap();
        let ts = Timestamp::from_version(50);

        for (reverse, expected) in [(false, &expected_fwd), (true, &expected_rev)] {
            let scan_opts = super::ScanOptions::default().reverse(reverse).batch_size(2);

            // 1. Snapshot::into_scanner (consumes and drops Snapshot immediately).
            let mut s1 = client
                .snapshot(ts.clone(), TransactionOptions::new_optimistic())
                .into_scanner(.., scan_opts.clone());
            assert_eq!(&collect_kv_scanner(&mut s1).await.unwrap(), expected);
            assert_invalid_scanner(s1.next().await);

            // 2. Snapshot::scanner_with_options followed by explicit drop(snapshot).
            let snap = client.snapshot(ts.clone(), TransactionOptions::new_optimistic());
            let mut s2 = snap.scanner_with_options(.., scan_opts.clone());
            drop(snap);
            assert_eq!(&collect_kv_scanner(&mut s2).await.unwrap(), expected);
            assert_invalid_scanner(s2.next().await);

            // 3. TransactionClient::scanner (creates and drops temporary Snapshot internally).
            let mut s3 = client.scanner(
                ts.clone(),
                TransactionOptions::new_optimistic(),
                ..,
                scan_opts,
            );
            assert_eq!(&collect_kv_scanner(&mut s3).await.unwrap(), expected);
            assert_invalid_scanner(s3.next().await);
        }

        // 4. Read-only Transaction::owned_scanner survives dropping parent Transaction.
        let data_c = data.clone();
        let mock_pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
                Ok(Box::new(mock_scan_response(&data_c, scan)) as Box<dyn Any>)
            },
        )));
        for (reverse, expected) in [(false, &expected_fwd), (true, &expected_rev)] {
            let txn = Transaction::new(
                Timestamp::from_version(50),
                mock_pd.clone(),
                TransactionOptions::new_optimistic().read_only(),
                Keyspace::Disable,
            );
            let mut s4 = txn.owned_scanner(
                (..).into(),
                super::ScanOptions::default().reverse(reverse).batch_size(2),
            );
            drop(txn);
            assert_eq!(&collect_kv_scanner(&mut s4).await.unwrap(), expected);
            assert_invalid_scanner(s4.next().await);
        }

        pd_server.abort();
        tikv_server.abort();
    }

    #[derive(Clone, Copy, Debug)]
    enum ScanRr1ErrKind {
        ReadIndexNotReady,
        ProposalInMergingMode,
        RegionNotInitialized,
        KeyNotInRegion,
        FlashbackInProgress,
        FlashbackNotPrepared,
    }

    impl ScanRr1ErrKind {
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
    fn scan_backoff_metric_samples(label: &str) -> u64 {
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
    fn scan_region_err_metric_count(err_type: &str, store_id: &str) -> u64 {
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

    fn scan_retry_options(max_sleep_ms: u64) -> crate::RetryOptions {
        let budget = crate::Backoff::time_budget(max_sleep_ms);
        crate::RetryOptions::new(budget.clone(), budget)
    }

    #[rstest::rstest]
    #[case(
        ScanRr1ErrKind::ReadIndexNotReady,
        1510,
        "regionScheduling",
        "read_index_not_ready"
    )]
    #[case(
        ScanRr1ErrKind::ProposalInMergingMode,
        1510,
        "regionScheduling",
        "proposal_in_merging_mode"
    )]
    #[case(
        ScanRr1ErrKind::RegionNotInitialized,
        2022,
        "",
        "region_not_initialized"
    )]
    #[tokio::test(start_paused = true)]
    async fn kv_scanner_in_place_region_errors_retry_without_invalidating_region_or_store(
        #[case] kind: ScanRr1ErrKind,
        #[case] expected_sleep_ms: u64,
        #[case] _metric_bo_label: &str,
        #[case] _metric_err_label: &str,
    ) {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_hook = calls.clone();
        let marker = format!("scan-rr1-in-place-{kind:?}");
        let marker_hook = marker.clone();
        let mut data = BTreeMap::new();
        data.insert(b"k1".to_vec(), b"v1".to_vec());
        let data_c = data.clone();

        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            if calls_hook.fetch_add(1, Ordering::SeqCst) < 10 {
                Ok(Box::new(kvrpcpb::ScanResponse {
                    region_error: Some(Box::new(kind.to_errorpb(&marker_hook))),
                    ..Default::default()
                }) as Box<dyn Any>)
            } else {
                Ok(Box::new(mock_scan_response(&data_c, scan)) as Box<dyn Any>)
            }
        });

        let retry_pd = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![scanner_test_region(1, vec![], vec![], 1)]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd_client = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd.clone())),
            kv,
        });

        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(scan_retry_options(20_000)),
            Keyspace::Disable,
        );
        let mut scanner = txn.owned_scanner((..).into(), super::ScanOptions::default());

        #[cfg(feature = "client-go-metrics")]
        let (bo_before, err_before) = {
            crate::metrics::register();
            (
                scan_backoff_metric_samples(_metric_bo_label),
                scan_region_err_metric_count(_metric_err_label, "101"),
            )
        };
        let log_start = crate::util::log::test_logger::checkpoint();
        let start = tokio::time::Instant::now();

        let pairs = collect_kv_scanner(&mut scanner).await.unwrap();
        assert_eq!(pairs, vec![KvPair::new(b"k1".to_vec(), b"v1".to_vec())]);
        assert_eq!(calls.load(Ordering::SeqCst), 11);
        assert_eq!(retry_pd.get_region_calls.load(Ordering::SeqCst), 1);
        assert_eq!(retry_pd.get_store_calls.load(Ordering::SeqCst), 1);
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
            assert!(scan_backoff_metric_samples(_metric_bo_label) >= bo_before + 10);
            assert!(scan_region_err_metric_count(_metric_err_label, "101") >= err_before + 10);
        }
    }

    #[rstest::rstest]
    #[case(ScanRr1ErrKind::ReadIndexNotReady)]
    #[case(ScanRr1ErrKind::ProposalInMergingMode)]
    #[case(ScanRr1ErrKind::RegionNotInitialized)]
    #[tokio::test(start_paused = true)]
    async fn kv_scanner_in_place_region_errors_exhaust_budget_cleanly(
        #[case] kind: ScanRr1ErrKind,
    ) {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_hook = calls.clone();
        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let _ = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            calls_hook.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(kvrpcpb::ScanResponse {
                region_error: Some(Box::new(kind.to_errorpb("scan-exhaust"))),
                ..Default::default()
            }) as Box<dyn Any>)
        });

        let retry_pd = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![scanner_test_region(1, vec![], vec![], 1)]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd_client = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd.clone())),
            kv,
        });

        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(scan_retry_options(10)),
            Keyspace::Disable,
        );
        let mut scanner = txn.owned_scanner((..).into(), super::ScanOptions::default());
        let start = tokio::time::Instant::now();
        let err = collect_kv_scanner(&mut scanner).await.unwrap_err();
        match err {
            crate::Error::BackoffExhausted {
                kind: exhausted_kind,
                last,
            } => {
                assert_eq!(exhausted_kind, kind.expected_backoff_type());
                assert!(
                    matches!(*last, crate::Error::RegionError(ref re) if kind.matches_errorpb(re)),
                    "unexpected last error: {last:?}"
                );
            }
            other => panic!("expected BackoffExhausted, got {other:?}"),
        }
        assert_eq!(calls.load(Ordering::SeqCst), 4);
        assert_eq!(start.elapsed(), Duration::from_millis(14));
        assert_eq!(retry_pd.get_region_calls.load(Ordering::SeqCst), 1);
        assert_eq!(retry_pd.get_store_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn kv_scanner_key_not_in_region_reloads_region_only_with_region_miss_backoff() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_hook = calls.clone();
        let marker = "scan-key-not-in-region";
        let mut data = BTreeMap::new();
        data.insert(b"k1".to_vec(), b"v1".to_vec());
        let data_c = data.clone();

        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            if calls_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                Ok(Box::new(kvrpcpb::ScanResponse {
                    region_error: Some(Box::new(ScanRr1ErrKind::KeyNotInRegion.to_errorpb(marker))),
                    ..Default::default()
                }) as Box<dyn Any>)
            } else {
                Ok(Box::new(mock_scan_response(&data_c, scan)) as Box<dyn Any>)
            }
        });

        let retry_pd = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![scanner_test_region(1, vec![], vec![b'e'], 1)]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd_client = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd.clone())),
            kv,
        });
        // Warm cache with the stale region, then update PD metadata on the same store (101).
        let _ = pd_client.region_for_key(&Key::EMPTY).await.unwrap();
        *retry_pd.regions.lock().unwrap() = vec![scanner_test_region(1, vec![], vec![], 2)];

        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(scan_retry_options(20_000)),
            Keyspace::Disable,
        );
        let mut scanner = txn.owned_scanner((..).into(), super::ScanOptions::default());

        #[cfg(feature = "client-go-metrics")]
        let (bo_before, err_before) = {
            crate::metrics::register();
            (
                scan_backoff_metric_samples("regionMiss"),
                scan_region_err_metric_count("key_not_in_region", "101"),
            )
        };
        let log_start = crate::util::log::test_logger::checkpoint();
        let start = tokio::time::Instant::now();

        let pairs = collect_kv_scanner(&mut scanner).await.unwrap();
        assert_eq!(pairs, vec![KvPair::new(b"k1".to_vec(), b"v1".to_vec())]);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(retry_pd.get_region_calls.load(Ordering::SeqCst), 2);
        assert_eq!(retry_pd.get_store_calls.load(Ordering::SeqCst), 1);
        assert_eq!(start.elapsed(), Duration::from_millis(2));
        assert!(start.elapsed() > Duration::ZERO);

        let records = crate::util::log::test_logger::since(log_start);
        assert!(
            records.iter().any(|r| r.level == log::Level::Debug
                && r.message == "retry later"
                && r.kv("type") == Some("regionMiss")
                && r.kv("error").is_some_and(|e| e.contains(marker))),
            "KeyNotInRegion should log retry later with type=regionMiss"
        );
        assert!(
            records.iter().any(|r| r.level == log::Level::Error
                && r.message == "tikv reports KeyNotInRegion"
                && r.kv("error").is_some_and(|e| e.contains(marker))),
            "KeyNotInRegion should log an error record"
        );
        #[cfg(feature = "client-go-metrics")]
        {
            assert!(scan_backoff_metric_samples("regionMiss") > bo_before);
            assert!(scan_region_err_metric_count("key_not_in_region", "101") > err_before);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn kv_scanner_key_not_in_region_persistent_exhausts_without_dropping_store() {
        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let _ = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            Ok(Box::new(kvrpcpb::ScanResponse {
                region_error: Some(Box::new(
                    ScanRr1ErrKind::KeyNotInRegion.to_errorpb("scan-knir-exhaust"),
                )),
                ..Default::default()
            }) as Box<dyn Any>)
        });

        let retry_pd = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![scanner_test_region(1, vec![], vec![], 1)]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd_client = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd.clone())),
            kv,
        });

        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(scan_retry_options(10)),
            Keyspace::Disable,
        );
        let mut scanner = txn.owned_scanner((..).into(), super::ScanOptions::default());
        let start = tokio::time::Instant::now();
        let err = collect_kv_scanner(&mut scanner).await.unwrap_err();
        assert!(matches!(
            err,
            crate::Error::BackoffExhausted {
                kind: BackoffType::RegionMiss,
                ref last,
            } if matches!(**last, crate::Error::RegionError(ref re) if re.key_not_in_region.is_some())
        ));
        // RegionMiss (2 + 4 + 8 = 14ms >= 10ms) -> 4 PD region reloads, store cache kept.
        assert_eq!(start.elapsed(), Duration::from_millis(14));
        assert_eq!(retry_pd.get_region_calls.load(Ordering::SeqCst), 4);
        assert_eq!(retry_pd.get_store_calls.load(Ordering::SeqCst), 1);
    }

    #[rstest::rstest]
    #[case(ScanRr1ErrKind::FlashbackInProgress)]
    #[case(ScanRr1ErrKind::FlashbackNotPrepared)]
    #[tokio::test(start_paused = true)]
    async fn kv_scanner_flashback_errors_fail_immediately(#[case] kind: ScanRr1ErrKind) {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_hook = calls.clone();
        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let _ = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            calls_hook.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(kvrpcpb::ScanResponse {
                region_error: Some(Box::new(kind.to_errorpb("scan-flashback"))),
                ..Default::default()
            }) as Box<dyn Any>)
        });

        let retry_pd = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![scanner_test_region(1, vec![], vec![], 1)]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd_client = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd.clone())),
            kv,
        });

        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(scan_retry_options(20_000)),
            Keyspace::Disable,
        );
        let mut scanner = txn.owned_scanner((..).into(), super::ScanOptions::default());
        let start = tokio::time::Instant::now();
        let err = collect_kv_scanner(&mut scanner).await.unwrap_err();
        assert!(
            matches!(err, crate::Error::RegionError(ref re) if kind.matches_errorpb(re)),
            "expected immediate RegionError, got {err:?}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(retry_pd.get_region_calls.load(Ordering::SeqCst), 1);
        assert_eq!(retry_pd.get_store_calls.load(Ordering::SeqCst), 1);
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct ScanCapturedAttempt {
        store_id: crate::region::StoreId,
        replica_read: bool,
        stale_read: bool,
        deadline_ms: u64,
        rpc_timeout_ms: u64,
    }

    #[derive(Clone, Copy, Debug)]
    enum ScanTimeoutTrigger {
        ServerIsBusyDeadline,
        GrpcDeadlineExceeded,
    }

    impl ScanTimeoutTrigger {
        fn into_scan_result(self) -> crate::Result<Box<dyn Any>> {
            match self {
                Self::ServerIsBusyDeadline => Ok(Box::new(kvrpcpb::ScanResponse {
                    region_error: Some(Box::new(errorpb::Error {
                        server_is_busy: Some(errorpb::ServerIsBusy {
                            reason: "deadline is exceeded".to_owned(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                })),
                Self::GrpcDeadlineExceeded => Err(crate::Error::GrpcAPI(
                    tonic::Status::deadline_exceeded("scan timeout"),
                )),
            }
        }
    }

    fn scanner_multi_peer_region(
        id: RegionId,
        peer_stores: &[crate::region::StoreId],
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
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 0,
                    version: 1,
                }),
                peers,
                ..Default::default()
            },
            leader,
        )
    }

    fn capture_scan_ctx(scan: &kvrpcpb::ScanRequest) -> ScanCapturedAttempt {
        use crate::store::Request;

        let ctx = scan.context.as_ref().expect("scan context");
        let mut ctx_for_rpc = Some(ctx.clone());
        let rpc_timeout_ms = crate::store::with_deadline(&mut ctx_for_rpc, scan.default_timeout())
            .as_millis() as u64;
        ScanCapturedAttempt {
            store_id: ctx.peer.as_ref().expect("target peer").store_id,
            replica_read: ctx.replica_read,
            stale_read: ctx.stale_read,
            deadline_ms: ctx.max_execution_duration_ms,
            rpc_timeout_ms,
        }
    }

    #[rstest::rstest]
    #[case(ScanTimeoutTrigger::ServerIsBusyDeadline, false)]
    #[case(ScanTimeoutTrigger::GrpcDeadlineExceeded, false)]
    #[case(ScanTimeoutTrigger::ServerIsBusyDeadline, true)]
    #[case(ScanTimeoutTrigger::GrpcDeadlineExceeded, true)]
    #[tokio::test(start_paused = true)]
    async fn kv_scanner_short_read_timeout_fails_over_to_follower_without_updating_leader(
        #[case] trigger: ScanTimeoutTrigger,
        #[case] reverse: bool,
    ) {
        let mut data = BTreeMap::new();
        data.insert(b"k1".to_vec(), b"v1".to_vec());
        let data_c = data.clone();
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let attempts_hook = attempts.clone();
        let fail_leader_once = Arc::new(AtomicBool::new(true));
        let fail_hook = fail_leader_once.clone();

        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            let captured = capture_scan_ctx(scan);
            let store_id = captured.store_id;
            attempts_hook.lock().unwrap().push(captured);
            if store_id == 41 && fail_hook.swap(false, Ordering::SeqCst) {
                return trigger.into_scan_result();
            }
            Ok(Box::new(mock_scan_response(&data_c, scan)) as Box<dyn Any>)
        });

        let retry_pd = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![scanner_multi_peer_region(1, &[41, 44, 45])]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd_client = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd.clone())),
            kv,
        });

        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client.clone(),
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(scan_retry_options(20_000)),
            Keyspace::Disable,
        );
        let opts = super::ScanOptions::default()
            .reverse(reverse)
            .read_timeout(Some(Duration::from_millis(100)));
        let range: BoundRange = (b"a".to_vec()..b"z".to_vec()).into();
        let mut scanner = txn.owned_scanner(range.clone(), opts.clone());
        let start = tokio::time::Instant::now();
        let pairs = collect_kv_scanner(&mut scanner).await.unwrap();
        assert_eq!(pairs, vec![KvPair::new(b"k1".to_vec(), b"v1".to_vec())]);
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(retry_pd.get_region_calls.load(Ordering::SeqCst), 1);
        assert_eq!(retry_pd.get_prev_region_calls.load(Ordering::SeqCst), 0);
        assert_eq!(retry_pd.get_store_calls.load(Ordering::SeqCst), 2);
        let recorded = attempts.lock().unwrap().clone();
        assert_eq!(recorded.len(), 2);
        let first_follower = recorded[1].store_id;
        assert!(matches!(first_follower, 44 | 45));
        assert_eq!(
            recorded,
            vec![
                ScanCapturedAttempt {
                    store_id: 41,
                    replica_read: false,
                    stale_read: false,
                    deadline_ms: 100,
                    rpc_timeout_ms: 100,
                },
                ScanCapturedAttempt {
                    store_id: first_follower,
                    replica_read: true,
                    stale_read: false,
                    deadline_ms: 100,
                    rpc_timeout_ms: 100,
                },
            ]
        );

        // Follower read success must keep store 41 as cached leader; next scan hits 41 again.
        let cached_leader = pd_client
            .region_for_key(&Key::EMPTY)
            .await
            .unwrap()
            .leader
            .unwrap();
        assert_eq!(cached_leader.store_id, 41);

        let mut second = txn.owned_scanner(range, opts);
        let pairs = collect_kv_scanner(&mut second).await.unwrap();
        assert_eq!(pairs, vec![KvPair::new(b"k1".to_vec(), b"v1".to_vec())]);
        assert_eq!(
            attempts.lock().unwrap().last().unwrap(),
            &ScanCapturedAttempt {
                store_id: 41,
                replica_read: false,
                stale_read: false,
                deadline_ms: 100,
                rpc_timeout_ms: 100,
            }
        );
        assert_eq!(retry_pd.get_store_calls.load(Ordering::SeqCst), 2);
    }

    #[rstest::rstest]
    #[case(ScanTimeoutTrigger::ServerIsBusyDeadline)]
    #[case(ScanTimeoutTrigger::GrpcDeadlineExceeded)]
    #[tokio::test(start_paused = true)]
    async fn kv_scanner_short_read_timeout_follower1_also_times_out_advances_to_follower2(
        #[case] trigger: ScanTimeoutTrigger,
    ) {
        let mut data = BTreeMap::new();
        data.insert(b"k1".to_vec(), b"v1".to_vec());
        let data_c = data.clone();
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let attempts_hook = attempts.clone();
        let failed_first_follower = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let failed_first_follower_hook = failed_first_follower.clone();

        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            let captured = capture_scan_ctx(scan);
            let store_id = captured.store_id;
            attempts_hook.lock().unwrap().push(captured);
            if store_id == 41
                || failed_first_follower_hook
                    .compare_exchange(0, store_id, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
                || failed_first_follower_hook.load(Ordering::SeqCst) == store_id
            {
                return trigger.into_scan_result();
            }
            Ok(Box::new(mock_scan_response(&data_c, scan)) as Box<dyn Any>)
        });

        let retry_pd = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![scanner_multi_peer_region(1, &[41, 44, 45])]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd_client = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd.clone())),
            kv,
        });

        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client.clone(),
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(scan_retry_options(20_000)),
            Keyspace::Disable,
        );
        let mut scanner = txn.owned_scanner(
            (..).into(),
            super::ScanOptions::default().read_timeout(Some(Duration::from_millis(100))),
        );
        let start = tokio::time::Instant::now();
        let pairs = collect_kv_scanner(&mut scanner).await.unwrap();
        assert_eq!(pairs, vec![KvPair::new(b"k1".to_vec(), b"v1".to_vec())]);
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(retry_pd.get_region_calls.load(Ordering::SeqCst), 1);
        assert_eq!(retry_pd.get_store_calls.load(Ordering::SeqCst), 3);
        let f1 = failed_first_follower.load(Ordering::SeqCst);
        assert!(matches!(f1, 44 | 45));
        let f2 = if f1 == 44 { 45 } else { 44 };
        assert_eq!(
            *attempts.lock().unwrap(),
            vec![
                ScanCapturedAttempt {
                    store_id: 41,
                    replica_read: false,
                    stale_read: false,
                    deadline_ms: 100,
                    rpc_timeout_ms: 100,
                },
                ScanCapturedAttempt {
                    store_id: f1,
                    replica_read: true,
                    stale_read: false,
                    deadline_ms: 100,
                    rpc_timeout_ms: 100,
                },
                ScanCapturedAttempt {
                    store_id: f2,
                    replica_read: true,
                    stale_read: false,
                    deadline_ms: 100,
                    rpc_timeout_ms: 100,
                },
            ]
        );
        assert_eq!(
            pd_client
                .region_for_key(&Key::EMPTY)
                .await
                .unwrap()
                .leader
                .unwrap()
                .store_id,
            41
        );
    }

    #[rstest::rstest]
    #[case(ScanTimeoutTrigger::ServerIsBusyDeadline)]
    #[case(ScanTimeoutTrigger::GrpcDeadlineExceeded)]
    #[tokio::test(start_paused = true)]
    async fn kv_scanner_short_read_timeout_all_replicas_time_out_backs_off_once_and_retries_leader_with_default_timeout(
        #[case] trigger: ScanTimeoutTrigger,
    ) {
        let mut data = BTreeMap::new();
        data.insert(b"k1".to_vec(), b"v1".to_vec());
        let data_c = data.clone();
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let attempts_hook = attempts.clone();
        let call = Arc::new(AtomicUsize::new(0));
        let call_hook = call.clone();

        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            attempts_hook.lock().unwrap().push(capture_scan_ctx(scan));
            if call_hook.fetch_add(1, Ordering::SeqCst) < 3 {
                return trigger.into_scan_result();
            }
            Ok(Box::new(mock_scan_response(&data_c, scan)) as Box<dyn Any>)
        });

        let retry_pd = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![scanner_multi_peer_region(1, &[41, 44, 45])]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd_client = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd.clone())),
            kv,
        });

        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(scan_retry_options(20_000)),
            Keyspace::Disable,
        );
        let mut scanner = txn.owned_scanner(
            (..).into(),
            super::ScanOptions::default().read_timeout(Some(Duration::from_millis(100))),
        );
        let start = tokio::time::Instant::now();
        let pairs = collect_kv_scanner(&mut scanner).await.unwrap();
        assert_eq!(pairs, vec![KvPair::new(b"k1".to_vec(), b"v1".to_vec())]);
        assert_eq!(start.elapsed(), Duration::from_millis(2));
        assert_eq!(retry_pd.get_region_calls.load(Ordering::SeqCst), 1);
        assert_eq!(retry_pd.get_store_calls.load(Ordering::SeqCst), 3);
        let recorded = attempts.lock().unwrap().clone();
        assert_eq!(recorded.len(), 4);
        let f1 = recorded[1].store_id;
        assert!(matches!(f1, 44 | 45));
        let f2 = if f1 == 44 { 45 } else { 44 };
        assert_eq!(
            recorded,
            vec![
                ScanCapturedAttempt {
                    store_id: 41,
                    replica_read: false,
                    stale_read: false,
                    deadline_ms: 100,
                    rpc_timeout_ms: 100,
                },
                ScanCapturedAttempt {
                    store_id: f1,
                    replica_read: true,
                    stale_read: false,
                    deadline_ms: 100,
                    rpc_timeout_ms: 100,
                },
                ScanCapturedAttempt {
                    store_id: f2,
                    replica_read: true,
                    stale_read: false,
                    deadline_ms: 100,
                    rpc_timeout_ms: 100,
                },
                ScanCapturedAttempt {
                    store_id: 41,
                    replica_read: false,
                    stale_read: false,
                    deadline_ms: 0,
                    rpc_timeout_ms: 60_000,
                },
            ]
        );
    }

    #[rstest::rstest]
    #[case(ScanTimeoutTrigger::ServerIsBusyDeadline)]
    #[case(ScanTimeoutTrigger::GrpcDeadlineExceeded)]
    #[tokio::test(start_paused = true)]
    async fn kv_scanner_short_read_timeout_single_replica_falls_back_to_leader(
        #[case] trigger: ScanTimeoutTrigger,
    ) {
        let mut data = BTreeMap::new();
        data.insert(b"k1".to_vec(), b"v1".to_vec());
        let data_c = data.clone();
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let attempts_hook = attempts.clone();
        let fail_once = Arc::new(AtomicBool::new(true));
        let fail_hook = fail_once.clone();

        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            attempts_hook.lock().unwrap().push(capture_scan_ctx(scan));
            if fail_hook.swap(false, Ordering::SeqCst) {
                return trigger.into_scan_result();
            }
            Ok(Box::new(mock_scan_response(&data_c, scan)) as Box<dyn Any>)
        });

        let retry_pd = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![scanner_multi_peer_region(1, &[41])]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd_client = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd.clone())),
            kv,
        });

        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(scan_retry_options(20_000)),
            Keyspace::Disable,
        );
        let mut scanner = txn.owned_scanner(
            (..).into(),
            super::ScanOptions::default().read_timeout(Some(Duration::from_millis(100))),
        );
        let start = tokio::time::Instant::now();
        let pairs = collect_kv_scanner(&mut scanner).await.unwrap();
        assert_eq!(pairs, vec![KvPair::new(b"k1".to_vec(), b"v1".to_vec())]);
        assert_eq!(start.elapsed(), Duration::from_millis(2));
        assert_eq!(retry_pd.get_region_calls.load(Ordering::SeqCst), 1);
        assert_eq!(retry_pd.get_store_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            *attempts.lock().unwrap(),
            vec![
                ScanCapturedAttempt {
                    store_id: 41,
                    replica_read: false,
                    stale_read: false,
                    deadline_ms: 100,
                    rpc_timeout_ms: 100,
                },
                ScanCapturedAttempt {
                    store_id: 41,
                    replica_read: false,
                    stale_read: false,
                    deadline_ms: 0,
                    rpc_timeout_ms: 60_000,
                },
            ]
        );
    }

    #[derive(Clone, Copy, Debug)]
    enum ScanFollowerFailureCase {
        BusyAdvancesToSecondFollower,
        NotLeaderAdvancesToSecondFollower,
        ReadIndexNotReadyAdvancesToSecondFollower,
        AllNotLeaderRecoversToLeader,
        AllBusyRecoversToLeader,
    }

    #[rstest::rstest]
    #[case(ScanFollowerFailureCase::BusyAdvancesToSecondFollower, 0..=0)]
    #[case(ScanFollowerFailureCase::NotLeaderAdvancesToSecondFollower, 0..=0)]
    #[case(ScanFollowerFailureCase::ReadIndexNotReadyAdvancesToSecondFollower, 2..=2)]
    #[case(ScanFollowerFailureCase::AllNotLeaderRecoversToLeader, 2..=2)]
    #[case(ScanFollowerFailureCase::AllBusyRecoversToLeader, 1000..=2000)]
    #[tokio::test(start_paused = true)]
    async fn kv_scanner_short_read_timeout_follower_failures_advance_and_recover_to_leader(
        #[case] case: ScanFollowerFailureCase,
        #[case] expected_sleep_ms_range: std::ops::RangeInclusive<u64>,
    ) {
        let mut data = BTreeMap::new();
        data.insert(b"k1".to_vec(), b"v1".to_vec());
        let data_c = data.clone();
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let attempts_hook = attempts.clone();
        let leader_timed_out = Arc::new(AtomicBool::new(false));
        let leader_flag = leader_timed_out.clone();
        let first_follower = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let first_follower_hook = first_follower.clone();

        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            let captured = capture_scan_ctx(scan);
            let store_id = captured.store_id;
            attempts_hook.lock().unwrap().push(captured);

            if store_id == 41 {
                if !leader_flag.swap(true, Ordering::SeqCst) {
                    return ScanTimeoutTrigger::GrpcDeadlineExceeded.into_scan_result();
                }
            } else {
                let is_first_follower = first_follower_hook
                    .compare_exchange(0, store_id, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
                    || first_follower_hook.load(Ordering::SeqCst) == store_id;
                let err = match (case, is_first_follower) {
                    (ScanFollowerFailureCase::BusyAdvancesToSecondFollower, true)
                    | (ScanFollowerFailureCase::AllBusyRecoversToLeader, _) => {
                        Some(errorpb::Error {
                            server_is_busy: Some(errorpb::ServerIsBusy::default()),
                            ..Default::default()
                        })
                    }
                    (ScanFollowerFailureCase::NotLeaderAdvancesToSecondFollower, true)
                    | (ScanFollowerFailureCase::AllNotLeaderRecoversToLeader, _) => {
                        Some(errorpb::Error {
                            not_leader: Some(errorpb::NotLeader {
                                region_id: 1,
                                leader: Some(metapb::Peer {
                                    id: 11,
                                    store_id: 41,
                                    ..Default::default()
                                }),
                            }),
                            ..Default::default()
                        })
                    }
                    (ScanFollowerFailureCase::ReadIndexNotReadyAdvancesToSecondFollower, true) => {
                        Some(errorpb::Error {
                            read_index_not_ready: Some(Default::default()),
                            ..Default::default()
                        })
                    }
                    _ => None,
                };
                if let Some(region_error) = err {
                    return Ok(Box::new(kvrpcpb::ScanResponse {
                        region_error: Some(Box::new(region_error)),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
            }

            Ok(Box::new(mock_scan_response(&data_c, scan)) as Box<dyn Any>)
        });

        let retry_pd = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![scanner_multi_peer_region(1, &[41, 44, 45])]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd_client = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd.clone())),
            kv,
        });

        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client.clone(),
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(scan_retry_options(20_000)),
            Keyspace::Disable,
        );
        let mut scanner = txn.owned_scanner(
            (..).into(),
            super::ScanOptions::default().read_timeout(Some(Duration::from_millis(100))),
        );
        let start = tokio::time::Instant::now();
        let pairs = collect_kv_scanner(&mut scanner).await.unwrap();
        assert_eq!(pairs, vec![KvPair::new(b"k1".to_vec(), b"v1".to_vec())]);
        let elapsed_ms = start.elapsed().as_millis() as u64;
        assert!(
            expected_sleep_ms_range.contains(&elapsed_ms),
            "expected sleep in {:?}, got {}ms",
            expected_sleep_ms_range,
            elapsed_ms
        );
        assert_eq!(retry_pd.get_region_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            pd_client
                .region_for_key(&Key::EMPTY)
                .await
                .unwrap()
                .leader
                .unwrap()
                .store_id,
            41
        );

        let f1 = first_follower.load(Ordering::SeqCst);
        assert!(matches!(f1, 44 | 45));
        let f2 = if f1 == 44 { 45 } else { 44 };
        let expected_attempts = match case {
            ScanFollowerFailureCase::BusyAdvancesToSecondFollower
            | ScanFollowerFailureCase::NotLeaderAdvancesToSecondFollower => vec![
                ScanCapturedAttempt {
                    store_id: 41,
                    replica_read: false,
                    stale_read: false,
                    deadline_ms: 100,
                    rpc_timeout_ms: 100,
                },
                ScanCapturedAttempt {
                    store_id: f1,
                    replica_read: true,
                    stale_read: false,
                    deadline_ms: 100,
                    rpc_timeout_ms: 100,
                },
                ScanCapturedAttempt {
                    store_id: f2,
                    replica_read: true,
                    stale_read: false,
                    deadline_ms: 100,
                    rpc_timeout_ms: 100,
                },
            ],
            ScanFollowerFailureCase::ReadIndexNotReadyAdvancesToSecondFollower => vec![
                ScanCapturedAttempt {
                    store_id: 41,
                    replica_read: false,
                    stale_read: false,
                    deadline_ms: 100,
                    rpc_timeout_ms: 100,
                },
                ScanCapturedAttempt {
                    store_id: f1,
                    replica_read: true,
                    stale_read: false,
                    deadline_ms: 100,
                    rpc_timeout_ms: 100,
                },
                ScanCapturedAttempt {
                    store_id: f2,
                    replica_read: true,
                    stale_read: false,
                    deadline_ms: 0,
                    rpc_timeout_ms: 60_000,
                },
            ],
            ScanFollowerFailureCase::AllNotLeaderRecoversToLeader
            | ScanFollowerFailureCase::AllBusyRecoversToLeader => vec![
                ScanCapturedAttempt {
                    store_id: 41,
                    replica_read: false,
                    stale_read: false,
                    deadline_ms: 100,
                    rpc_timeout_ms: 100,
                },
                ScanCapturedAttempt {
                    store_id: f1,
                    replica_read: true,
                    stale_read: false,
                    deadline_ms: 100,
                    rpc_timeout_ms: 100,
                },
                ScanCapturedAttempt {
                    store_id: f2,
                    replica_read: true,
                    stale_read: false,
                    deadline_ms: 100,
                    rpc_timeout_ms: 100,
                },
                ScanCapturedAttempt {
                    store_id: 41,
                    replica_read: false,
                    stale_read: false,
                    deadline_ms: 0,
                    rpc_timeout_ms: 60_000,
                },
            ],
        };
        assert_eq!(*attempts.lock().unwrap(), expected_attempts);
    }

    #[tokio::test(start_paused = true)]
    async fn kv_scanner_short_read_timeout_applies_per_page_across_pages() {
        let mut data = BTreeMap::new();
        data.insert(b"k1".to_vec(), b"v1".to_vec());
        data.insert(b"k2".to_vec(), b"v2".to_vec());
        data.insert(b"k3".to_vec(), b"v3".to_vec());
        let data_c = data.clone();
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let attempts_hook = attempts.clone();
        let call = Arc::new(AtomicUsize::new(0));
        let call_hook = call.clone();

        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            attempts_hook.lock().unwrap().push(capture_scan_ctx(scan));
            if call_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                return ScanTimeoutTrigger::GrpcDeadlineExceeded.into_scan_result();
            }
            Ok(Box::new(mock_scan_response(&data_c, scan)) as Box<dyn Any>)
        });

        let retry_pd = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![scanner_multi_peer_region(1, &[41, 44, 45])]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd_client = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd.clone())),
            kv,
        });

        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client.clone(),
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(scan_retry_options(20_000)),
            Keyspace::Disable,
        );
        let mut scanner = txn.owned_scanner(
            (..).into(),
            super::ScanOptions::default()
                .batch_size(2)
                .read_timeout(Some(Duration::from_millis(100))),
        );
        let pairs = collect_kv_scanner(&mut scanner).await.unwrap();
        assert_eq!(pairs.len(), 3);
        assert_eq!(retry_pd.get_region_calls.load(Ordering::SeqCst), 1);
        let recorded = attempts.lock().unwrap().clone();
        assert_eq!(recorded.len(), 3);
        let first_follower = recorded[1].store_id;
        assert!(matches!(first_follower, 44 | 45));
        assert_eq!(
            recorded,
            vec![
                ScanCapturedAttempt {
                    store_id: 41,
                    replica_read: false,
                    stale_read: false,
                    deadline_ms: 100,
                    rpc_timeout_ms: 100,
                },
                ScanCapturedAttempt {
                    store_id: first_follower,
                    replica_read: true,
                    stale_read: false,
                    deadline_ms: 100,
                    rpc_timeout_ms: 100,
                },
                ScanCapturedAttempt {
                    store_id: 41,
                    replica_read: false,
                    stale_read: false,
                    deadline_ms: 100,
                    rpc_timeout_ms: 100,
                },
            ]
        );
        assert_eq!(
            pd_client
                .region_for_key(&Key::EMPTY)
                .await
                .unwrap()
                .leader
                .unwrap()
                .store_id,
            41
        );
    }

    #[tokio::test(start_paused = true)]
    async fn kv_scanner_rr4_follower_mode_and_server_is_busy_fallback() {
        let mut data = BTreeMap::new();
        data.insert(b"k1".to_vec(), b"v1".to_vec());
        let data_c = data.clone();
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let attempts_hook = attempts.clone();

        // 1. Follower mode hits only followers (44 or 45), never leader 41, with 0 extra
        // get_store calls and leader cache intact.
        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            attempts_hook.lock().unwrap().push(capture_scan_ctx(scan));
            Ok(Box::new(mock_scan_response(&data_c, scan)) as Box<dyn Any>)
        });
        let retry_pd = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![scanner_multi_peer_region(1, &[41, 44, 45])]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd_client = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd.clone())),
            kv,
        });

        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client.clone(),
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(scan_retry_options(20_000))
                .replica_read(crate::ReplicaRead::follower()),
            Keyspace::Disable,
        );
        let mut scanner = txn.owned_scanner((..).into(), super::ScanOptions::default());
        let pairs = collect_kv_scanner(&mut scanner).await.unwrap();
        assert_eq!(pairs, vec![KvPair::new(b"k1".to_vec(), b"v1".to_vec())]);
        assert_eq!(retry_pd.get_store_calls.load(Ordering::SeqCst), 1);
        let rec = attempts.lock().unwrap().clone();
        assert_eq!(rec.len(), 1);
        assert!(matches!(rec[0].store_id, 44 | 45));
        assert!(rec[0].replica_read && !rec[0].stale_read);
        assert_eq!(
            pd_client
                .region_for_key(&Key::EMPTY)
                .await
                .unwrap()
                .leader
                .unwrap()
                .store_id,
            41
        );

        // 2. Both followers return ServerIsBusy -> falls back immediately to leader (41) with
        // replica_read = false and 0 sleeps.
        let data2 = data.clone();
        let attempts2 = Arc::new(Mutex::new(Vec::new()));
        let attempts2_hook = attempts2.clone();
        let kv2 = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            let cap = capture_scan_ctx(scan);
            let store_id = cap.store_id;
            attempts2_hook.lock().unwrap().push(cap);
            if matches!(store_id, 44 | 45) {
                return Ok(Box::new(kvrpcpb::ScanResponse {
                    region_error: Some(Box::new(errorpb::Error {
                        server_is_busy: Some(errorpb::ServerIsBusy::default()),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            Ok(Box::new(mock_scan_response(&data2, scan)) as Box<dyn Any>)
        });
        let retry_pd2 = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![scanner_multi_peer_region(1, &[41, 44, 45])]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd_client2 = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd2.clone())),
            kv: kv2,
        });
        let txn2 = Transaction::new(
            Timestamp::from_version(100),
            pd_client2,
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(scan_retry_options(20_000))
                .replica_read(crate::ReplicaRead::follower()),
            Keyspace::Disable,
        );
        let mut scanner2 = txn2.owned_scanner((..).into(), super::ScanOptions::default());
        let start = tokio::time::Instant::now();
        let pairs2 = collect_kv_scanner(&mut scanner2).await.unwrap();
        assert_eq!(pairs2.len(), 1);
        assert_eq!(start.elapsed(), Duration::ZERO);
        let rec2 = attempts2.lock().unwrap().clone();
        assert_eq!(rec2.len(), 3);
        assert!(rec2[0].replica_read && matches!(rec2[0].store_id, 44 | 45));
        assert!(rec2[1].replica_read && matches!(rec2[1].store_id, 44 | 45));
        assert_ne!(rec2[0].store_id, rec2[1].store_id);
        assert_eq!((rec2[2].store_id, rec2[2].replica_read), (41, false));

        // 3. Borrowed Transaction::scanner() also respects TransactionOptions::replica_read.
        let data3 = data;
        let attempts3 = Arc::new(Mutex::new(Vec::new()));
        let attempts3_hook = attempts3.clone();
        let kv3 = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            attempts3_hook.lock().unwrap().push(capture_scan_ctx(scan));
            Ok(Box::new(mock_scan_response(&data3, scan)) as Box<dyn Any>)
        });
        let retry_pd3 = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![scanner_multi_peer_region(1, &[41, 44, 45])]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd_client3 = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd3)),
            kv: kv3,
        });
        let mut txn3 = Transaction::new(
            Timestamp::from_version(100),
            pd_client3,
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(scan_retry_options(20_000))
                .replica_read(crate::ReplicaRead::follower()),
            Keyspace::Disable,
        );
        let mut borrowed = txn3.scanner(..).await.unwrap();
        assert!(borrowed.next().await.unwrap().is_some());
        let rec3 = attempts3.lock().unwrap();
        assert_eq!(rec3.len(), 1);
        assert!(matches!(rec3[0].store_id, 44 | 45) && rec3[0].replica_read);
    }

    #[tokio::test(start_paused = true)]
    async fn kv_scanner_rr4_mixed_labels_prefer_leader_and_scan_options_override() {
        let mut data = BTreeMap::new();
        data.insert(b"k1".to_vec(), b"v1".to_vec());
        let data_c = data;
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let attempts_hook = attempts.clone();
        let busy_leader = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let busy_flag = busy_leader.clone();

        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            let cap = capture_scan_ctx(scan);
            let store_id = cap.store_id;
            attempts_hook.lock().unwrap().push(cap);
            if store_id == 41 && busy_flag.load(Ordering::SeqCst) {
                return Ok(Box::new(kvrpcpb::ScanResponse {
                    region_error: Some(Box::new(errorpb::Error {
                        server_is_busy: Some(errorpb::ServerIsBusy::default()),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            Ok(Box::new(mock_scan_response(&data_c, scan)) as Box<dyn Any>)
        });

        let region = scanner_multi_peer_region(1, &[41, 44, 45]);
        let pd_client = Arc::new(
            MockPdClient::new(kv)
                .with_region_for_key_hook(move |_| Ok(region.clone()))
                .with_store_labels_hook(|store_id| {
                    let zone = match store_id {
                        41 | 45 => "z1",
                        _ => "z2",
                    };
                    Ok(vec![metapb::StoreLabel {
                        key: "zone".to_owned(),
                        value: zone.to_owned(),
                    }])
                }),
        );

        let closest = crate::ReplicaRead::mixed().with_match_labels(vec![metapb::StoreLabel {
            key: "zone".to_owned(),
            value: "z1".to_owned(),
        }]);
        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(scan_retry_options(20_000))
                .replica_read(crate::ReplicaRead::follower()),
            Keyspace::Disable,
        );

        // 1. ScanOptions::replica_read overrides TransactionOptions::replica_read(Follower) ->
        // closest Mixed picks matching leader 41 with replica_read = false.
        let mut s_closest = txn.owned_scanner(
            (..).into(),
            super::ScanOptions::default().replica_read(Some(closest.clone())),
        );
        assert_eq!(collect_kv_scanner(&mut s_closest).await.unwrap().len(), 1);
        assert_eq!(
            attempts
                .lock()
                .unwrap()
                .iter()
                .map(|a| (a.store_id, a.replica_read))
                .collect::<Vec<_>>(),
            vec![(41, false)]
        );

        // 2. When matching leader 41 is busy, closest Mixed falls back to matching follower 45,
        // skipping unmatched follower 44, with 0 sleeps.
        attempts.lock().unwrap().clear();
        busy_leader.store(true, Ordering::SeqCst);
        let mut s_closest_busy = txn.owned_scanner(
            (..).into(),
            super::ScanOptions::default().replica_read(Some(closest)),
        );
        assert_eq!(
            collect_kv_scanner(&mut s_closest_busy).await.unwrap().len(),
            1
        );
        assert_eq!(
            attempts
                .lock()
                .unwrap()
                .iter()
                .map(|a| (a.store_id, a.replica_read))
                .collect::<Vec<_>>(),
            vec![(41, false), (45, true)]
        );

        // 3. PreferLeader on healthy leader vs busy leader.
        attempts.lock().unwrap().clear();
        busy_leader.store(false, Ordering::SeqCst);
        let mut s_pl_ok = txn.owned_scanner(
            (..).into(),
            super::ScanOptions::default().replica_read(Some(crate::ReplicaRead::prefer_leader())),
        );
        assert_eq!(collect_kv_scanner(&mut s_pl_ok).await.unwrap().len(), 1);
        assert_eq!(
            attempts
                .lock()
                .unwrap()
                .iter()
                .map(|a| (a.store_id, a.replica_read))
                .collect::<Vec<_>>(),
            vec![(41, false)]
        );

        attempts.lock().unwrap().clear();
        busy_leader.store(true, Ordering::SeqCst);
        let mut s_pl_busy = txn.owned_scanner(
            (..).into(),
            super::ScanOptions::default().replica_read(Some(crate::ReplicaRead::prefer_leader())),
        );
        assert_eq!(collect_kv_scanner(&mut s_pl_busy).await.unwrap().len(), 1);
        let pl_rec = attempts.lock().unwrap();
        assert_eq!(pl_rec.len(), 2);
        assert_eq!((pl_rec[0].store_id, pl_rec[0].replica_read), (41, false));
        assert!(matches!(pl_rec[1].store_id, 44 | 45) && pl_rec[1].replica_read);
    }

    #[tokio::test(start_paused = true)]
    async fn kv_scanner_rr4_not_leader_region_not_found_flashback_and_read_index_not_ready() {
        let mut data = BTreeMap::new();
        data.insert(b"k1".to_vec(), b"v1".to_vec());

        // 1. Follower returns NotLeader(hint) -> updates cached leader, switches to Leader mode
        // with 0 sleeps and 0 region reloads.
        let data1 = data.clone();
        let attempts1 = Arc::new(Mutex::new(Vec::new()));
        let attempts1_hook = attempts1.clone();
        let nl_once = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let nl_flag = nl_once.clone();
        let kv1 = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            let cap = capture_scan_ctx(scan);
            let store_id = cap.store_id;
            attempts1_hook.lock().unwrap().push(cap);
            if nl_flag.swap(false, Ordering::SeqCst) {
                let target_hint = if store_id == 45 {
                    metapb::Peer {
                        id: 11,
                        store_id: 41,
                        ..Default::default()
                    }
                } else {
                    metapb::Peer {
                        id: 13,
                        store_id: 45,
                        ..Default::default()
                    }
                };
                return Ok(Box::new(kvrpcpb::ScanResponse {
                    region_error: Some(Box::new(errorpb::Error {
                        not_leader: Some(errorpb::NotLeader {
                            region_id: 1,
                            leader: Some(target_hint),
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            Ok(Box::new(mock_scan_response(&data1, scan)) as Box<dyn Any>)
        });
        let retry_pd1 = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![scanner_multi_peer_region(1, &[41, 44, 45])]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd1 = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd1.clone())),
            kv: kv1,
        });
        let txn1 = Transaction::new(
            Timestamp::from_version(100),
            pd1.clone(),
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(scan_retry_options(20_000))
                .replica_read(crate::ReplicaRead::follower()),
            Keyspace::Disable,
        );
        let start = tokio::time::Instant::now();
        let mut s1 = txn1.owned_scanner((..).into(), super::ScanOptions::default());
        assert_eq!(collect_kv_scanner(&mut s1).await.unwrap().len(), 1);
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(retry_pd1.get_region_calls.load(Ordering::SeqCst), 1);
        let rec1 = attempts1.lock().unwrap().clone();
        assert_eq!(rec1.len(), 2);
        assert!(rec1[0].replica_read);
        assert!(!rec1[1].replica_read);
        assert_eq!(
            pd1.region_for_key(&Key::EMPTY)
                .await
                .unwrap()
                .leader
                .unwrap()
                .store_id,
            rec1[1].store_id
        );

        // 2. Follower returns RegionNotFound -> hard-invalidates region cache immediately while
        // switching this in-flight scan to Leader mode (41) with 0 sleeps and 0 mid-request PD
        // reloads; a subsequent scan reloads the region from PD.
        let data2 = data.clone();
        let attempts2 = Arc::new(Mutex::new(Vec::new()));
        let attempts2_hook = attempts2.clone();
        let kv2 = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            let cap = capture_scan_ctx(scan);
            let store_id = cap.store_id;
            attempts2_hook.lock().unwrap().push(cap);
            if store_id != 41 {
                return Ok(Box::new(kvrpcpb::ScanResponse {
                    region_error: Some(Box::new(errorpb::Error {
                        region_not_found: Some(Default::default()),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            Ok(Box::new(mock_scan_response(&data2, scan)) as Box<dyn Any>)
        });
        let retry_pd2 = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![scanner_multi_peer_region(1, &[41, 44, 45])]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd2 = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd2.clone())),
            kv: kv2,
        });
        let txn2 = Transaction::new(
            Timestamp::from_version(100),
            pd2,
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(scan_retry_options(20_000))
                .replica_read(crate::ReplicaRead::follower()),
            Keyspace::Disable,
        );
        let start2 = tokio::time::Instant::now();
        let mut s2 = txn2.owned_scanner((..).into(), super::ScanOptions::default());
        assert_eq!(collect_kv_scanner(&mut s2).await.unwrap().len(), 1);
        assert_eq!(start2.elapsed(), Duration::ZERO);
        assert_eq!(retry_pd2.get_region_calls.load(Ordering::SeqCst), 1);
        let rec2 = attempts2.lock().unwrap().clone();
        assert_eq!(rec2.len(), 2);
        assert!(rec2[0].replica_read);
        assert_eq!((rec2[1].store_id, rec2[1].replica_read), (41, false));

        // Subsequent scan on the same range must miss the cache and reload the region from PD.
        let mut s2_next = txn2.owned_scanner(
            (..).into(),
            super::ScanOptions::default().replica_read(Some(crate::ReplicaRead::leader())),
        );
        assert_eq!(collect_kv_scanner(&mut s2_next).await.unwrap().len(), 1);
        assert_eq!(retry_pd2.get_region_calls.load(Ordering::SeqCst), 2);

        // 3. Follower returns FlashbackInProgress -> switches to Leader mode (0 sleeps).
        // If leader also returns FlashbackInProgress, fails immediately.
        let data3 = data.clone();
        let attempts3 = Arc::new(Mutex::new(Vec::new()));
        let attempts3_hook = attempts3.clone();
        let leader_also_flashback = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let leader_fb_flag = leader_also_flashback.clone();
        let kv3 = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            let cap = capture_scan_ctx(scan);
            let store_id = cap.store_id;
            attempts3_hook.lock().unwrap().push(cap);
            if store_id != 41 || leader_fb_flag.load(Ordering::SeqCst) {
                return Ok(Box::new(kvrpcpb::ScanResponse {
                    region_error: Some(Box::new(errorpb::Error {
                        flashback_in_progress: Some(errorpb::FlashbackInProgress {
                            region_id: 1,
                            flashback_start_ts: 42,
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            Ok(Box::new(mock_scan_response(&data3, scan)) as Box<dyn Any>)
        });
        let retry_pd3 = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![scanner_multi_peer_region(1, &[41, 44, 45])]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd3 = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd3.clone())),
            kv: kv3,
        });
        let txn3 = Transaction::new(
            Timestamp::from_version(100),
            pd3,
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(scan_retry_options(20_000))
                .replica_read(crate::ReplicaRead::follower()),
            Keyspace::Disable,
        );
        let mut s3_ok = txn3.owned_scanner((..).into(), super::ScanOptions::default());
        assert_eq!(collect_kv_scanner(&mut s3_ok).await.unwrap().len(), 1);
        let rec3 = attempts3.lock().unwrap().clone();
        assert_eq!(rec3.len(), 2);
        assert!(rec3[0].replica_read);
        assert_eq!((rec3[1].store_id, rec3[1].replica_read), (41, false));

        attempts3.lock().unwrap().clear();
        leader_also_flashback.store(true, Ordering::SeqCst);
        let mut s3_err = txn3.owned_scanner((..).into(), super::ScanOptions::default());
        let err = collect_kv_scanner(&mut s3_err).await.unwrap_err();
        assert!(matches!(
            err,
            crate::Error::RegionError(ref re) if re.flashback_in_progress.is_some()
        ));
        assert_eq!(attempts3.lock().unwrap().len(), 2);

        // 4. Follower returns ReadIndexNotReady -> RegionScheduling backoff, no region
        // invalidation, advances through untried replicas and resets cleanly after exhaustion.
        let attempts4 = Arc::new(Mutex::new(Vec::new()));
        let attempts4_hook = attempts4.clone();
        let rir_count = Arc::new(AtomicUsize::new(0));
        let rir_hook = rir_count.clone();
        let kv4 = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            attempts4_hook.lock().unwrap().push(capture_scan_ctx(scan));
            if rir_hook.fetch_add(1, Ordering::SeqCst) < 3 {
                return Ok(Box::new(kvrpcpb::ScanResponse {
                    region_error: Some(Box::new(errorpb::Error {
                        read_index_not_ready: Some(Default::default()),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            Ok(Box::new(mock_scan_response(&data, scan)) as Box<dyn Any>)
        });
        let retry_pd4 = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![scanner_multi_peer_region(1, &[41, 44, 45])]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd4 = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd4.clone())),
            kv: kv4,
        });
        let txn4 = Transaction::new(
            Timestamp::from_version(100),
            pd4,
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(scan_retry_options(20_000))
                .replica_read(crate::ReplicaRead::follower()),
            Keyspace::Disable,
        );
        let start4 = tokio::time::Instant::now();
        let mut s4 = txn4.owned_scanner((..).into(), super::ScanOptions::default());
        assert_eq!(collect_kv_scanner(&mut s4).await.unwrap().len(), 1);
        assert_eq!(retry_pd4.get_region_calls.load(Ordering::SeqCst), 1);
        assert!(start4.elapsed() >= Duration::from_millis(14));
        let rec4 = attempts4.lock().unwrap();
        assert_eq!(rec4.len(), 4);
        assert!(rec4[0].replica_read && matches!(rec4[0].store_id, 44 | 45));
        assert!(rec4[1].replica_read && matches!(rec4[1].store_id, 44 | 45));
        assert_ne!(rec4[0].store_id, rec4[1].store_id);
        assert_eq!((rec4[2].store_id, rec4[2].replica_read), (41, false));
        assert!(rec4[3].replica_read && matches!(rec4[3].store_id, 44 | 45));
    }

    #[tokio::test(start_paused = true)]
    async fn kv_scanner_rr4_key_is_locked_resolves_on_leader_and_keeps_follower_mode() {
        #[derive(Clone, Debug, PartialEq, Eq)]
        struct RpcEvent {
            cmd: &'static str,
            store_id: u64,
            replica_read: bool,
            committed_locks: Vec<u64>,
        }

        let events = Arc::new(Mutex::new(Vec::<RpcEvent>::new()));
        let events_hook = events.clone();
        let scan_locked_once = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let scan_locked_flag = scan_locked_once.clone();
        let get_locked_once = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let get_locked_flag = get_locked_once.clone();

        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let push = |cmd: &'static str, ctx: Option<&kvrpcpb::Context>| {
                let ctx = ctx.expect("context");
                events_hook.lock().unwrap().push(RpcEvent {
                    cmd,
                    store_id: ctx.peer.as_ref().expect("peer").store_id,
                    replica_read: ctx.replica_read,
                    committed_locks: ctx.committed_locks.clone(),
                });
            };
            if let Some(scan) = req.downcast_ref::<kvrpcpb::ScanRequest>() {
                push("scan", scan.context.as_ref());
                if scan_locked_flag.swap(false, Ordering::SeqCst) {
                    return Ok(Box::new(kvrpcpb::ScanResponse {
                        error: Some(Box::new(kvrpcpb::KeyError {
                            locked: Some(kvrpcpb::LockInfo {
                                primary_lock: b"p1".to_vec(),
                                lock_version: 50,
                                key: b"k1".to_vec(),
                                lock_ttl: 5000,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                return Ok(Box::new(kvrpcpb::ScanResponse {
                    pairs: vec![kvrpcpb::KvPair {
                        key: b"k2".to_vec(),
                        error: Some(Box::new(kvrpcpb::KeyError {
                            locked: Some(kvrpcpb::LockInfo {
                                primary_lock: b"p2".to_vec(),
                                lock_version: 60,
                                key: b"k2".to_vec(),
                                lock_ttl: 5000,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if let Some(get) = req.downcast_ref::<kvrpcpb::GetRequest>() {
                push("get", get.context.as_ref());
                if get_locked_flag.swap(false, Ordering::SeqCst) {
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        error: Some(Box::new(kvrpcpb::KeyError {
                            locked: Some(kvrpcpb::LockInfo {
                                primary_lock: b"p2".to_vec(),
                                lock_version: 60,
                                key: b"k2".to_vec(),
                                lock_ttl: 5000,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                return Ok(Box::new(kvrpcpb::GetResponse {
                    value: b"v2".to_vec(),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if let Some(check) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                push("check_txn_status", check.context.as_ref());
                return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                    commit_version: 90,
                    action: kvrpcpb::Action::NoAction as i32,
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if let Some(resolve) = req.downcast_ref::<kvrpcpb::ResolveLockRequest>() {
                push("resolve_lock", resolve.context.as_ref());
                return Ok(Box::new(kvrpcpb::ResolveLockResponse::default()) as Box<dyn Any>);
            }
            unreachable!("unexpected request type")
        });

        let retry_pd = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![scanner_multi_peer_region(1, &[41, 44, 45])]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd_client = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd)),
            kv,
        });
        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(scan_retry_options(20_000))
                .replica_read(crate::ReplicaRead::follower()),
            Keyspace::Disable,
        );
        let mut scanner = txn.owned_scanner((..).into(), super::ScanOptions::default());
        let pairs = collect_kv_scanner(&mut scanner).await.unwrap();
        assert_eq!(pairs, vec![KvPair::new(b"k2".to_vec(), b"v2".to_vec())]);

        // Allow spawned background `ResolveLock` cleanup from `resolve_current_lock` to complete.
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }

        let log = events.lock().unwrap();
        // scan (follower) -> resolve lock 50 on leader (replica_read = false) -> retried scan
        // stays follower -> per-pair get (follower) -> resolve lock 60 on leader -> retried get
        // stays follower with committed_locks hint.
        let scan_events: Vec<_> = log.iter().filter(|e| e.cmd == "scan").collect();
        assert_eq!(scan_events.len(), 2);
        assert!(scan_events
            .iter()
            .all(|e| matches!(e.store_id, 44 | 45) && e.replica_read));
        let get_events: Vec<_> = log.iter().filter(|e| e.cmd == "get").collect();
        assert_eq!(get_events.len(), 2);
        assert!(get_events
            .iter()
            .all(|e| matches!(e.store_id, 44 | 45) && e.replica_read));
        assert!(get_events[1].committed_locks.contains(&60));
        let lock_events: Vec<_> = log
            .iter()
            .filter(|e| matches!(e.cmd, "check_txn_status" | "resolve_lock"))
            .collect();
        assert_eq!(lock_events.len(), 4);
        assert!(lock_events
            .iter()
            .all(|e| e.store_id == 41 && !e.replica_read));
    }

    fn scanner_region_with_peer(
        id: RegionId,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        conf_ver: u64,
        version: u64,
        store_id: crate::region::StoreId,
    ) -> RegionWithLeader {
        let peer = metapb::Peer {
            id: id * 10 + store_id,
            store_id,
            ..Default::default()
        };
        RegionWithLeader::new(
            metapb::Region {
                id,
                start_key,
                end_key,
                region_epoch: Some(metapb::RegionEpoch { conf_ver, version }),
                peers: vec![peer.clone()],
                ..Default::default()
            },
            Some(peer),
        )
    }

    #[rstest::rstest]
    #[case(false)]
    #[case(true)]
    #[tokio::test(start_paused = true)]
    async fn kv_scanner_epoch_not_match_split_scans_both_children_without_backoff_or_pd_calls(
        #[case] reverse: bool,
    ) {
        let mut data = BTreeMap::new();
        for (k, v) in [
            (b"a0".as_slice(), b"va0".as_slice()),
            (b"a1", b"va1"),
            (b"z0", b"vz0"),
            (b"z1", b"vz1"),
        ] {
            data.insert(k.to_vec(), v.to_vec());
        }
        let expected: Vec<KvPair> = if !reverse {
            data.iter()
                .map(|(k, v)| KvPair::new(k.clone(), v.clone()))
                .collect()
        } else {
            data.iter()
                .rev()
                .map(|(k, v)| KvPair::new(k.clone(), v.clone()))
                .collect()
        };

        let child_left = scanner_region_with_peer(1, vec![], b"m".to_vec(), 1, 2, 101);
        let child_right = scanner_region_with_peer(2, b"m".to_vec(), vec![], 1, 2, 102);

        let dispatches = Arc::new(Mutex::new(Vec::<(u64, u64, u64)>::new()));
        let dispatches_c = dispatches.clone();
        let data_c = data.clone();
        let left_meta = (*child_left.region).clone();
        let right_meta = (*child_right.region).clone();
        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            let ctx = scan.context.as_ref().unwrap();
            let ver = ctx.region_epoch.as_ref().unwrap().version;
            let store_id = ctx.peer.as_ref().unwrap().store_id;
            dispatches_c
                .lock()
                .unwrap()
                .push((ctx.region_id, ver, store_id));
            if ver < 2 {
                return Ok(Box::new(kvrpcpb::ScanResponse {
                    region_error: Some(Box::new(errorpb::Error {
                        epoch_not_match: Some(errorpb::EpochNotMatch {
                            current_regions: vec![left_meta.clone(), right_meta.clone()],
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            Ok(Box::new(mock_scan_response(&data_c, scan)) as Box<dyn Any>)
        });

        let r1 = scanner_region_with_peer(1, vec![], vec![], 1, 1, 101);
        let r1_ver = r1.ver_id();
        let retry_pd = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![r1]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd_client = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd.clone())),
            kv,
        });

        // Pre-warm the single parent region before scanning (1 PD lookup total).
        let _ = pd_client.region_for_key(&Key::EMPTY).await.unwrap();
        assert_eq!(retry_pd.get_region_calls.load(Ordering::SeqCst), 1);

        let retry_opts = crate::RetryOptions::new(
            crate::Backoff::no_jitter_backoff(50, 100, 3),
            crate::Backoff::no_backoff(),
        );
        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client.clone(),
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(retry_opts),
            Keyspace::Disable,
        );

        let start = tokio::time::Instant::now();
        let mut scanner = txn.owned_scanner(
            (..).into(),
            super::ScanOptions::default()
                .reverse(reverse)
                .batch_size(10),
        );
        let got = collect_kv_scanner(&mut scanner).await.unwrap();
        assert_eq!(got, expected);
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(retry_pd.get_region_calls.load(Ordering::SeqCst), 1);
        assert_eq!(retry_pd.get_prev_region_calls.load(Ordering::SeqCst), 0);
        assert!(pd_client
            .cached_region_for_ver_id(&r1_ver)
            .await
            .unwrap()
            .is_none());

        let log = dispatches.lock().unwrap().clone();
        if !reverse {
            assert_eq!(log, vec![(1, 1, 101), (1, 2, 101), (2, 2, 102)]);
        } else {
            assert_eq!(log, vec![(1, 1, 101), (2, 2, 102), (1, 2, 101)]);
        }
    }

    #[rstest::rstest]
    #[case(false)]
    #[case(true)]
    #[tokio::test(start_paused = true)]
    async fn kv_scanner_epoch_not_match_merge_evicts_children_without_backoff_or_pd_calls(
        #[case] reverse: bool,
    ) {
        let mut data = BTreeMap::new();
        for (k, v) in [(b"a0".as_slice(), b"va0".as_slice()), (b"z0", b"vz0")] {
            data.insert(k.to_vec(), v.to_vec());
        }
        let expected: Vec<KvPair> = if !reverse {
            data.iter()
                .map(|(k, v)| KvPair::new(k.clone(), v.clone()))
                .collect()
        } else {
            data.iter()
                .rev()
                .map(|(k, v)| KvPair::new(k.clone(), v.clone()))
                .collect()
        };

        let merged = scanner_region_with_peer(2, vec![], vec![], 1, 2, 103);
        let merged_meta = (*merged.region).clone();
        let data_c = data.clone();
        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            let ver = scan
                .context
                .as_ref()
                .unwrap()
                .region_epoch
                .as_ref()
                .unwrap()
                .version;
            if ver < 2 {
                return Ok(Box::new(kvrpcpb::ScanResponse {
                    region_error: Some(Box::new(errorpb::Error {
                        epoch_not_match: Some(errorpb::EpochNotMatch {
                            current_regions: vec![merged_meta.clone()],
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            Ok(Box::new(mock_scan_response(&data_c, scan)) as Box<dyn Any>)
        });

        let r1 = scanner_region_with_peer(1, vec![], b"m".to_vec(), 1, 1, 101);
        let r2 = scanner_region_with_peer(2, b"m".to_vec(), vec![], 1, 1, 102);
        let r1_ver = r1.ver_id();
        let r2_ver = r2.ver_id();
        let retry_pd = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![r1, r2]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd_client = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd.clone())),
            kv,
        });

        // Pre-warm both pre-merge regions (2 PD calls).
        let _ = pd_client.region_for_key(&vec![b'a'].into()).await.unwrap();
        let _ = pd_client.region_for_key(&vec![b'z'].into()).await.unwrap();
        assert_eq!(retry_pd.get_region_calls.load(Ordering::SeqCst), 2);

        let retry_opts = crate::RetryOptions::new(
            crate::Backoff::no_jitter_backoff(50, 100, 3),
            crate::Backoff::no_backoff(),
        );
        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client.clone(),
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(retry_opts),
            Keyspace::Disable,
        );

        let start = tokio::time::Instant::now();
        let mut scanner = txn.owned_scanner(
            (..).into(),
            super::ScanOptions::default()
                .reverse(reverse)
                .batch_size(10),
        );
        let got = collect_kv_scanner(&mut scanner).await.unwrap();
        assert_eq!(got, expected);
        assert_eq!(start.elapsed(), Duration::ZERO);
        assert_eq!(retry_pd.get_region_calls.load(Ordering::SeqCst), 2);
        assert_eq!(retry_pd.get_prev_region_calls.load(Ordering::SeqCst), 0);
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
        assert_eq!(
            pd_client
                .region_for_key(&Key::EMPTY)
                .await
                .unwrap()
                .ver_id(),
            merged.ver_id()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn kv_scanner_epoch_not_match_tikv_behind_backs_off_and_preserves_cache() {
        let mut data = BTreeMap::new();
        data.insert(b"k1".to_vec(), b"v1".to_vec());

        let behind_meta = (*scanner_region_with_peer(1, vec![], vec![], 10, 9, 101).region).clone();
        let first_err = Arc::new(AtomicBool::new(true));
        let err_flag = first_err.clone();
        let data_c = data.clone();
        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            if err_flag.swap(false, Ordering::SeqCst) {
                return Ok(Box::new(kvrpcpb::ScanResponse {
                    region_error: Some(Box::new(errorpb::Error {
                        epoch_not_match: Some(errorpb::EpochNotMatch {
                            current_regions: vec![behind_meta.clone()],
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            Ok(Box::new(mock_scan_response(&data_c, scan)) as Box<dyn Any>)
        });

        let cached = scanner_region_with_peer(1, vec![], vec![], 10, 10, 101);
        let cached_ver = cached.ver_id();
        let retry_pd = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![cached]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd_client = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd.clone())),
            kv,
        });
        let _ = pd_client.region_for_key(&Key::EMPTY).await.unwrap();
        assert_eq!(retry_pd.get_region_calls.load(Ordering::SeqCst), 1);

        let retry_opts = crate::RetryOptions::new(
            crate::Backoff::no_jitter_backoff(5, 100, 3),
            crate::Backoff::no_backoff(),
        );
        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client.clone(),
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(retry_opts),
            Keyspace::Disable,
        );

        let start = tokio::time::Instant::now();
        let mut scanner = txn.owned_scanner((..).into(), super::ScanOptions::default());
        let got = collect_kv_scanner(&mut scanner).await.unwrap();
        assert_eq!(got, vec![KvPair::new(b"k1".to_vec(), b"v1".to_vec())]);
        assert!(start.elapsed() >= Duration::from_millis(5));
        assert_eq!(retry_pd.get_region_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            pd_client
                .cached_region_for_ver_id(&cached_ver)
                .await
                .unwrap()
                .map(|r| r.ver_id().ver),
            Some(10)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn kv_scanner_epoch_not_match_empty_current_regions_invalidates_and_backs_off() {
        let mut data = BTreeMap::new();
        data.insert(b"k1".to_vec(), b"v1".to_vec());

        let first_err = Arc::new(AtomicBool::new(true));
        let err_flag = first_err.clone();
        let data_c = data.clone();
        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let scan = req.downcast_ref::<kvrpcpb::ScanRequest>().unwrap();
            let ver = scan
                .context
                .as_ref()
                .unwrap()
                .region_epoch
                .as_ref()
                .unwrap()
                .version;
            if ver == 1 && err_flag.swap(false, Ordering::SeqCst) {
                return Ok(Box::new(kvrpcpb::ScanResponse {
                    region_error: Some(Box::new(errorpb::Error {
                        epoch_not_match: Some(errorpb::EpochNotMatch::default()),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            Ok(Box::new(mock_scan_response(&data_c, scan)) as Box<dyn Any>)
        });

        let v1 = scanner_region_with_peer(1, vec![], vec![], 1, 1, 101);
        let v1_ver = v1.ver_id();
        let v2 = scanner_region_with_peer(1, vec![], vec![], 1, 2, 102);
        let retry_pd = Arc::new(TestRetryPdClient {
            regions: Mutex::new(vec![v1]),
            get_region_calls: AtomicUsize::new(0),
            get_prev_region_calls: AtomicUsize::new(0),
            get_store_calls: AtomicUsize::new(0),
        });
        let pd_client = Arc::new(RegionCacheBackedPdClient {
            cache: Arc::new(crate::region_cache::RegionCache::new(retry_pd.clone())),
            kv,
        });
        let _ = pd_client.region_for_key(&Key::EMPTY).await.unwrap();
        assert_eq!(retry_pd.get_region_calls.load(Ordering::SeqCst), 1);

        // Update PD to version 2 before scanning hits EpochNotMatch(empty).
        *retry_pd.regions.lock().unwrap() = vec![v2.clone()];

        let retry_opts = crate::RetryOptions::new(
            crate::Backoff::no_jitter_backoff(5, 100, 3),
            crate::Backoff::no_backoff(),
        );
        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client.clone(),
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(retry_opts),
            Keyspace::Disable,
        );

        let start = tokio::time::Instant::now();
        let mut scanner = txn.owned_scanner((..).into(), super::ScanOptions::default());
        let got = collect_kv_scanner(&mut scanner).await.unwrap();
        assert_eq!(got, vec![KvPair::new(b"k1".to_vec(), b"v1".to_vec())]);
        assert!(start.elapsed() >= Duration::from_millis(5));
        assert_eq!(retry_pd.get_region_calls.load(Ordering::SeqCst), 2);
        assert!(pd_client
            .cached_region_for_ver_id(&v1_ver)
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            pd_client
                .region_for_key(&Key::EMPTY)
                .await
                .unwrap()
                .ver_id(),
            v2.ver_id()
        );
    }

    // go: client-go txnsnapshot.Scanner.getData L2
    #[tokio::test]
    async fn scanner_sets_is_retry_request_on_retry() {
        let flags = Arc::new(Mutex::new(Vec::<bool>::new()));
        let flags_hook = flags.clone();
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_hook = attempts.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                let scan = req
                    .downcast_ref::<kvrpcpb::ScanRequest>()
                    .expect("expected ScanRequest");
                flags_hook
                    .lock()
                    .unwrap()
                    .push(scan.context.as_ref().is_some_and(|c| c.is_retry_request));
                if attempts_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Ok(Box::new(kvrpcpb::ScanResponse {
                        region_error: Some(Box::new(errorpb::Error {
                            stale_command: Some(errorpb::StaleCommand {}),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                Ok(Box::new(kvrpcpb::ScanResponse {
                    pairs: vec![kvrpcpb::KvPair {
                        key: vec![2u8],
                        value: b"v1".to_vec(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(crate::RetryOptions::new(
                    crate::Backoff::no_jitter_backoff(1, 50, 5),
                    crate::Backoff::no_backoff(),
                )),
            Keyspace::Disable,
        );
        // Range `[1, 9)` stays within `MockPdClient`'s first region `[0, 10)`.
        let mut scanner =
            txn.owned_scanner((vec![1u8]..vec![9u8]).into(), super::ScanOptions::default());
        let got = collect_kv_scanner(&mut scanner).await.unwrap();
        assert_eq!(got, vec![KvPair::new(vec![2u8], b"v1".to_vec())]);
        assert_eq!(*flags.lock().unwrap(), vec![false, true]);

        // Part 2: Outer region reload (`EpochNotMatch`) without a prior in-sender retry builds a
        // fresh ScanRequest with `is_retry_request = false` (matching Go `scan.go:245-259`).
        let reload_flags = Arc::new(Mutex::new(Vec::<bool>::new()));
        let reload_flags_hook = reload_flags.clone();
        let reload_attempts = Arc::new(AtomicUsize::new(0));
        let reload_attempts_hook = reload_attempts.clone();
        let pd_reload = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                let scan = req
                    .downcast_ref::<kvrpcpb::ScanRequest>()
                    .expect("expected ScanRequest");
                reload_flags_hook
                    .lock()
                    .unwrap()
                    .push(scan.context.as_ref().is_some_and(|c| c.is_retry_request));
                if reload_attempts_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Ok(Box::new(kvrpcpb::ScanResponse {
                        region_error: Some(Box::new(errorpb::Error {
                            epoch_not_match: Some(errorpb::EpochNotMatch::default()),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                Ok(Box::new(kvrpcpb::ScanResponse {
                    pairs: vec![kvrpcpb::KvPair {
                        key: vec![2u8],
                        value: b"v2".to_vec(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let txn_reload = Transaction::new(
            Timestamp::from_version(100),
            pd_reload,
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(crate::RetryOptions::new(
                    crate::Backoff::no_jitter_backoff(1, 50, 5),
                    crate::Backoff::no_backoff(),
                )),
            Keyspace::Disable,
        );
        let mut scanner_reload =
            txn_reload.owned_scanner((vec![1u8]..vec![9u8]).into(), super::ScanOptions::default());
        let got_reload = collect_kv_scanner(&mut scanner_reload).await.unwrap();
        assert_eq!(got_reload, vec![KvPair::new(vec![2u8], b"v2".to_vec())]);
        assert_eq!(*reload_flags.lock().unwrap(), vec![false, false]);
    }

    // go: client-go txnsnapshot.Scanner.getData L2
    // go: client-go locate.patchRequestSource L2
    /// With a request source, client-go keeps `readType` across a page's attempts, so the
    /// attempt after an `EpochNotMatch` reload is a retry too (`scan.go:254-257, 274`); its
    /// source names the first attempt's read type and this attempt's replica.
    #[tokio::test]
    async fn scanner_patches_request_source_and_retries_after_reload() {
        let seen = Arc::new(Mutex::new(Vec::<(bool, String)>::new()));
        let seen_hook = seen.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                let scan = req
                    .downcast_ref::<kvrpcpb::ScanRequest>()
                    .expect("expected ScanRequest");
                let ctx = scan.context.clone().unwrap_or_default();
                let mut seen = seen_hook.lock().unwrap();
                seen.push((ctx.is_retry_request, ctx.request_source));
                if seen.len() == 1 {
                    return Ok(Box::new(kvrpcpb::ScanResponse {
                        region_error: Some(Box::new(errorpb::Error {
                            epoch_not_match: Some(errorpb::EpochNotMatch::default()),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                Ok(Box::new(kvrpcpb::ScanResponse {
                    pairs: vec![kvrpcpb::KvPair {
                        key: vec![2u8],
                        value: b"v".to_vec(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            TransactionOptions::new_optimistic()
                .read_only()
                .request_source(Some("external_Select".to_owned()))
                .retry_options(crate::RetryOptions::new(
                    crate::Backoff::no_jitter_backoff(1, 50, 5),
                    crate::Backoff::no_backoff(),
                )),
            Keyspace::Disable,
        );
        let mut scanner =
            txn.owned_scanner((vec![1u8]..vec![9u8]).into(), super::ScanOptions::default());
        let got = collect_kv_scanner(&mut scanner).await.unwrap();
        assert_eq!(got, vec![KvPair::new(vec![2u8], b"v".to_vec())]);
        assert_eq!(
            *seen.lock().unwrap(),
            vec![
                (false, "leader_external_Select".to_owned()),
                (true, "retry_leader_leader_external_Select".to_owned()),
            ]
        );
    }

    #[tokio::test]
    async fn scanner_store_limit_releases_after_each_page_and_fails_fast() {
        use std::sync::atomic::AtomicBool;
        use std::sync::atomic::AtomicUsize;

        struct GateScanClient {
            block: AtomicBool,
            entered: tokio::sync::Notify,
            release: tokio::sync::Notify,
            calls: AtomicUsize,
        }

        #[async_trait]
        impl crate::store::KvClient for GateScanClient {
            async fn dispatch(
                &self,
                _req: &dyn crate::store::Request,
            ) -> crate::Result<Box<dyn Any>> {
                let n = self.calls.fetch_add(1, Ordering::SeqCst);
                if self.block.load(Ordering::Acquire) {
                    self.entered.notify_one();
                    self.release.notified().await;
                }
                let pairs = if n == 0 {
                    vec![
                        kvrpcpb::KvPair {
                            key: vec![1u8],
                            value: b"v1".to_vec(),
                            ..Default::default()
                        },
                        kvrpcpb::KvPair {
                            key: vec![2u8],
                            value: b"v2".to_vec(),
                            ..Default::default()
                        },
                    ]
                } else {
                    vec![]
                };
                Ok(Box::new(kvrpcpb::ScanResponse {
                    pairs,
                    ..Default::default()
                }) as Box<dyn Any>)
            }
        }

        let kv = Arc::new(GateScanClient {
            block: AtomicBool::new(false),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            calls: AtomicUsize::new(0),
        });
        let kv_hook = Arc::clone(&kv);
        let invalidations = Arc::new(AtomicUsize::new(0));
        let inv_hook = Arc::clone(&invalidations);
        let pd_client = Arc::new(
            MockPdClient::new(MockKvClient::default())
                .with_store_limit(1)
                .with_invalidate_region_hook(move |_| {
                    inv_hook.fetch_add(1, Ordering::SeqCst);
                })
                .with_map_region_to_store_hook(move |r| {
                    let sid = r.leader.as_ref().map_or(1, |p| p.store_id);
                    Ok(
                        RegionStore::new(r, Arc::clone(&kv_hook) as _).with_store(Arc::new(
                            metapb::Store {
                                id: sid,
                                address: format!("10.0.3.{sid}:20160"),
                                ..Default::default()
                            },
                        )),
                    )
                }),
        );

        let txn = Transaction::new(
            Timestamp::from_version(100),
            Arc::clone(&pd_client),
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(crate::RetryOptions::new(
                    crate::Backoff::time_budget(5_000),
                    crate::Backoff::no_backoff(),
                )),
            Keyspace::Disable,
        );
        let mut scanner = txn.owned_scanner(
            (vec![1u8]..vec![9u8]).into(),
            super::ScanOptions::default().batch_size(2),
        );
        // Fetch page 1 (2 rows); token must be released as soon as the Scan RPC returns,
        // NOT held while the caller reads buffered rows from the page.
        // (`MockPdClient::region1()` is hosted on store_id 41.)
        let first = scanner.next().await.unwrap().expect("row 1");
        assert_eq!(first, KvPair::new(vec![1u8], b"v1".to_vec()));
        assert_eq!(pd_client.store_limit_inflight(41), 0);

        // Now block the next page RPC in flight; a concurrent scanner fails fast with TokenLimit
        // without retrying or invalidating the region cache.
        kv.block.store(true, Ordering::Release);
        let second = scanner.next().await.unwrap().expect("row 2 (buffered)");
        assert_eq!(second, KvPair::new(vec![2u8], b"v2".to_vec()));
        let mut page2_task = tokio::spawn(async move { scanner.next().await });
        kv.entered.notified().await;
        assert_eq!(pd_client.store_limit_inflight(41), 1);

        let mut scanner2 = txn.owned_scanner(
            (vec![1u8]..vec![9u8]).into(),
            super::ScanOptions::default().batch_size(2),
        );
        let err = scanner2.next().await.unwrap_err();
        assert!(
            matches!(err, crate::Error::TokenLimit { store_id: 41 }),
            "{err:?}"
        );
        assert_eq!(kv.calls.load(Ordering::SeqCst), 2);
        assert_eq!(invalidations.load(Ordering::SeqCst), 0);

        // Dropping/aborting the in-flight page RPC releases the slot cleanly.
        page2_task.abort();
        let _ = (&mut page2_task).await;
        assert_eq!(pd_client.store_limit_inflight(41), 0);
    }
}
