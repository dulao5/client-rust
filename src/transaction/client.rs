// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;
use std::time::Duration;

use log::debug;
use log::info;

use crate::backoff::{DEFAULT_REGION_BACKOFF, DEFAULT_STORE_BACKOFF};
use crate::config::Config;
use crate::pd::LowResolutionTs;
use crate::pd::PdClient;
use crate::pd::PdRpcClient;
use crate::pd::SafeTsCache;
use crate::proto::pdpb::Timestamp;
use crate::request::plan::CleanupLocksResult;
use crate::request::EncodeKeyspace;
use crate::request::KeyMode;
use crate::request::Keyspace;
use crate::request::Plan;
use crate::timestamp::TimestampExt;
use crate::transaction::lock::ResolveLocksOptions;
use crate::transaction::lowering::new_scan_lock_request;
use crate::transaction::lowering::new_unsafe_destroy_range_request;
use crate::transaction::requests::new_mvcc_get_by_key_request;
use crate::transaction::KVScanner;
use crate::transaction::ResolveLocksContext;
use crate::transaction::ScanOptions;
use crate::transaction::Snapshot;
use crate::transaction::Transaction;
use crate::transaction::TransactionOptions;
use crate::Backoff;
use crate::BoundRange;
use crate::Error;
use crate::Result;

/// Protobuf-generated lock information returned by TiKV.
///
/// This type is generated from TiKV's protobuf definitions and may change in a
/// future release even if the wire format is compatible.
#[doc(inline)]
pub use crate::proto::kvrpcpb::LockInfo as ProtoLockInfo;

// FIXME: cargo-culted value
const SCAN_LOCK_BATCH_SIZE: u32 = 1024;

/// The TiKV transactional `Client` is used to interact with TiKV using transactional requests.
///
/// Transactions support optimistic and pessimistic modes. For more details see the SIG-transaction
/// [docs](https://github.com/tikv/sig-transaction/tree/master/doc/tikv#optimistic-and-pessimistic-transactions).
///
/// Begin a [`Transaction`] by calling [`begin_optimistic`](Client::begin_optimistic) or
/// [`begin_pessimistic`](Client::begin_pessimistic). A transaction must be rolled back or committed.
///
/// Besides transactions, the client provides some further functionality:
/// - `gc`: trigger a GC process which clears stale data in the cluster.
/// - `current_timestamp`: get the current `Timestamp` from PD.
/// - `snapshot`: get a [`Snapshot`] of the database at a specified timestamp.
///   A `Snapshot` is a read-only transaction.
///
/// The returned results of transactional requests are [`Future`](std::future::Future)s that must be
/// awaited to execute.
pub struct Client {
    // go: client-go tikv.KVStore.GetPDClient L3
    pd: Arc<PdRpcClient>,
    keyspace: Keyspace,
}

impl Clone for Client {
    fn clone(&self) -> Self {
        Self {
            pd: self.pd.clone(),
            keyspace: self.keyspace,
        }
    }
}

impl Client {
    // go: client-go txnkv.NewClient L2
    /// Create a transactional [`Client`] and connect to the TiKV cluster.
    ///
    /// Because TiKV is managed by a [PD](https://github.com/pingcap/pd/) cluster, the endpoints for
    /// PD must be provided, not the TiKV nodes. It's important to include more than one PD endpoint
    /// (include all endpoints, if possible), this helps avoid having a single point of failure.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// # });
    /// ```
    pub async fn new<S: Into<String>>(pd_endpoints: Vec<S>) -> Result<Client> {
        Self::new_with_config(pd_endpoints, Config::default()).await
    }

    // go: client-go tikv.NewKVStore L3
    /// Create a transactional [`Client`] with a custom configuration, and connect to the TiKV cluster.
    ///
    /// Because TiKV is managed by a [PD](https://github.com/pingcap/pd/) cluster, the endpoints for
    /// PD must be provided, not the TiKV nodes. It's important to include more than one PD endpoint
    /// (include all endpoints, if possible), this helps avoid having a single point of failure.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # use std::time::Duration;
    /// # futures::executor::block_on(async {
    /// let client = TransactionClient::new_with_config(
    ///     vec!["192.168.0.100"],
    ///     Config::default().with_timeout(Duration::from_secs(60)),
    /// )
    /// .await
    /// .unwrap();
    /// # });
    /// ```
    pub async fn new_with_config<S: Into<String>>(
        pd_endpoints: Vec<S>,
        config: Config,
    ) -> Result<Client> {
        debug!("creating new transactional client");
        let pd_endpoints: Vec<String> = pd_endpoints.into_iter().map(Into::into).collect();
        // go: client-go locate.NewCodecPDClientWithKeyspace L3
        let pd = Arc::new(PdRpcClient::connect(&pd_endpoints, config.clone(), true).await?);
        // go: client-go txnkv.WithAPIVersion L3
        let keyspace = match config.keyspace {
            Some(name) => {
                let keyspace = pd.load_keyspace(&name).await?;
                Keyspace::Enable {
                    keyspace_id: keyspace.id,
                }
            }
            None => Keyspace::Disable,
        };
        Ok(Client { pd, keyspace })
    }

    /// Create a transactional [`Client`] that uses API V2 without adding or removing any API V2
    /// keyspace/key-mode prefix, with a custom configuration.
    ///
    /// This is intended for **server-side embedding** use cases. `config.keyspace` must be unset.
    pub async fn new_with_config_api_v2_no_prefix<S: Into<String>>(
        pd_endpoints: Vec<S>,
        config: Config,
    ) -> Result<Client> {
        if config.keyspace.is_some() {
            return Err(crate::Error::StringError(
                "config.keyspace must be unset when using api-v2-no-prefix mode".to_owned(),
            ));
        }

        debug!("creating new transactional client (api-v2-no-prefix)");
        let pd_endpoints: Vec<String> = pd_endpoints.into_iter().map(Into::into).collect();
        let pd = Arc::new(PdRpcClient::connect(&pd_endpoints, config.clone(), true).await?);
        Ok(Client {
            pd,
            keyspace: Keyspace::ApiV2NoPrefix,
        })
    }

    /// Configure the Tokio runtime handle used for background store-liveness health-check loops.
    ///
    /// Call this immediately after constructing the client, before any store health checks run.
    #[must_use]
    pub fn with_liveness_runtime(self, handle: tokio::runtime::Handle) -> Self {
        self.pd.set_liveness_runtime(handle);
        self
    }

    /// Configure the Tokio runtime handle on which TiKV store connections are opened, so that
    /// their background tasks (gRPC connection drivers, `BatchCommands` send and receive loops)
    /// run there rather than on the runtime of the first request to each store.
    ///
    /// Call this immediately after constructing the client, before any request.
    #[must_use]
    pub fn with_connection_runtime(self, handle: tokio::runtime::Handle) -> Self {
        self.pd.set_connection_runtime(handle);
        self
    }

    /// Divide the connections to each store ([`Config::grpc_connection_count`]) among
    /// `runtimes`, for a caller that keeps each of its sessions on one thread and gives every
    /// such thread a runtime.
    ///
    /// The background tasks of a connection run on the first of the runtimes that share it. A
    /// batched request sent from one of the runtimes uses that runtime's connection, so with one
    /// connection per runtime its response arrives on the thread that waits for it. Requests from
    /// anywhere else use all connections in turn, as without this setting. The number of
    /// connections does not change.
    ///
    /// The first runtime of each group therefore also decodes responses that are not for its own
    /// sessions: those of batched requests from elsewhere and of all unary requests. A large
    /// response uses CPU on that thread, and a long poll there delays every response of the
    /// connection.
    ///
    /// The send and receive loops of requests from elsewhere run on the runtime given to
    /// [`with_connection_runtime`](Self::with_connection_runtime): set it as well. The runtimes
    /// must outlive the client's requests. Call this immediately after constructing the client,
    /// before any request; a second call, or an empty list, changes nothing.
    ///
    /// client-go has no counterpart: goroutines are not tied to threads.
    #[must_use]
    pub fn with_request_runtimes(self, runtimes: Vec<tokio::runtime::Handle>) -> Self {
        self.pd.set_request_runtimes(runtimes);
        self
    }

    // go: client-go tikv.KVStore.Close L3
    /// Stop any running background store-liveness health-check loops.
    pub fn shutdown_liveness(&self) {
        self.pd.shutdown_liveness();
    }

    // go: client-go tikv.KVStore.Begin L2
    /// Creates a new optimistic [`Transaction`].
    ///
    /// Use the transaction to issue requests like [`get`](Transaction::get) or
    /// [`put`](Transaction::put).
    ///
    /// Write operations do not lock data in TiKV, thus the commit request may fail due to a write
    /// conflict.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let mut transaction = client.begin_optimistic().await.unwrap();
    /// // ... Issue some commands.
    /// transaction.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn begin_optimistic(&self) -> Result<Transaction> {
        let timestamp = self.current_timestamp().await?;
        debug!(start_ts = timestamp.version(); "began optimistic transaction");
        Ok(self.new_transaction(timestamp, TransactionOptions::new_optimistic()))
    }

    /// Creates a new pessimistic [`Transaction`].
    ///
    /// Write operations will lock the data until committed, thus commit requests should not suffer
    /// from write conflicts.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let mut transaction = client.begin_pessimistic().await.unwrap();
    /// // ... Issue some commands.
    /// transaction.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn begin_pessimistic(&self) -> Result<Transaction> {
        let timestamp = self.current_timestamp().await?;
        debug!(start_ts = timestamp.version(); "began pessimistic transaction");
        Ok(self.new_transaction(timestamp, TransactionOptions::new_pessimistic()))
    }

    /// Create a new customized [`Transaction`].
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient, TransactionOptions};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let mut transaction = client
    ///     .begin_with_options(TransactionOptions::default().use_async_commit())
    ///     .await
    ///     .unwrap();
    /// // ... Issue some commands.
    /// transaction.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn begin_with_options(&self, options: TransactionOptions) -> Result<Transaction> {
        let timestamp = self.current_timestamp().await?;
        debug!(start_ts = timestamp.version(); "began transaction");
        Ok(self.new_transaction(timestamp, options))
    }

    // go: client-go tikv.KVStore.GetSnapshot L2
    // go: client-go txnsnapshot.NewTiKVSnapshot L2
    /// Create a new [`Snapshot`](Snapshot) at the given [`Timestamp`](Timestamp).
    pub fn snapshot(&self, timestamp: Timestamp, options: TransactionOptions) -> Snapshot {
        debug!("creating new snapshot");
        Snapshot::new(self.new_transaction(timestamp, options.read_only()))
    }

    /// Create an owned streaming forward/reverse [`KVScanner`](KVScanner) at `timestamp` with the
    /// given transaction and scan options.
    ///
    /// Construction performs no network RPCs; pagination begins when stepping the scanner.
    pub fn scanner(
        &self,
        timestamp: Timestamp,
        options: TransactionOptions,
        range: impl Into<BoundRange>,
        scan_options: ScanOptions,
    ) -> KVScanner {
        debug!("creating owned scanner on client");
        self.snapshot(timestamp, options)
            .into_scanner(range, scan_options)
    }

    // go: client-go tikv.KVStore.CurrentTimestamp L2
    // go: client-go tikv.KVStore.GetOracle L3
    // go: client-go txnkv.Client.GetTimestamp L2
    /// Retrieve the current [`Timestamp`].
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let timestamp = client.current_timestamp().await.unwrap();
    /// # });
    /// ```
    pub async fn current_timestamp(&self) -> Result<Timestamp> {
        self.pd.clone().get_timestamp().await
    }

    /// Retrieve the current [`Timestamp`] for async/pipelined callers without emitting
    /// `"get timestamp too slow"` warnings.
    ///
    /// Matches `client-go`'s `GetTimestampAsync` / `tsFuture.Wait`
    /// (`oracle/oracles/pd.go:236-250`), refreshing the low-resolution timestamp while
    /// omitting slow-TSO warnings.
    pub async fn current_timestamp_async(&self) -> Result<Timestamp> {
        self.pd.clone().get_timestamp_silent().await
    }

    // go: client-go oracles.pdOracle.GetExternalTimestamp L2
    // go: pd/client pd.client.GetExternalTimestamp L2
    /// Retrieve the cluster's external timestamp from the PD leader.
    ///
    /// Mirrors `client-go`'s `pdOracle.GetExternalTimestamp`, which TiDB reads for
    /// `@@global.tidb_external_ts`. PD returns `0` when no external timestamp has been set;
    /// a PD response header error is returned as [`Error::PdClientError`](crate::Error::PdClientError).
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let external_ts = client.get_external_timestamp().await.unwrap();
    /// # });
    /// ```
    pub async fn get_external_timestamp(&self) -> Result<u64> {
        self.pd.clone().get_external_timestamp().await
    }

    // go: client-go tikv.KVStore.GetClusterID L1
    // go: client-go transaction.KVTxn.GetClusterID L3
    /// Return the PD cluster ID captured during handshake (0 extra RPCs).
    pub fn cluster_id(&self) -> u64 {
        self.pd.cluster_id()
    }

    /// Return the cached low-resolution [`Timestamp`], refreshing from PD only when the cache is
    /// empty or expired (older than `LowResolutionTs::MAX_AGE` = 2s).
    ///
    /// If the cache already holds a non-expired timestamp, this returns it directly without
    /// issuing a PD RPC.
    pub async fn low_resolution_ts_or_refresh(&self) -> Result<Timestamp> {
        low_resolution_ts_or_refresh_with_pd(self.pd.clone()).await
    }

    /// Return the latest fetched low-resolution [`Timestamp`] regardless of age, or `None` if no
    /// timestamp has been fetched yet.
    pub fn last_low_resolution_ts(&self) -> Option<Timestamp> {
        self.pd
            .low_resolution_ts()
            .and_then(LowResolutionTs::last_ts)
    }

    // go: client-go tikv.WithUpdateInterval L3
    /// Set the periodic background refresh interval for the low-resolution TSO cache.
    ///
    /// Rejects zero durations (`"updateInterval must be > 0"`) and clamps positive durations to
    /// `[10ms, 60_000ms]`. Does not start background refreshing by itself; call
    /// [`Self::set_low_resolution_ts_refresh_enabled`] to opt in.
    pub fn set_low_resolution_ts_update_interval(&self, interval: Duration) -> Result<()> {
        match self.pd.low_resolution_ts() {
            Some(lr) => lr.set_update_interval(interval),
            None => Err(Error::Unimplemented),
        }
    }

    /// Return the configured periodic refresh interval for the low-resolution TSO cache.
    pub fn low_resolution_ts_update_interval(&self) -> Duration {
        self.pd
            .low_resolution_ts()
            .map_or(LowResolutionTs::DEFAULT_UPDATE_INTERVAL, |lr| {
                lr.update_interval()
            })
    }

    /// Enable or disable opt-in periodic background PD TSO refreshing (disabled by default: 0
    /// background PD RPCs).
    pub fn set_low_resolution_ts_refresh_enabled(&self, enabled: bool) {
        if let Some(lr) = self.pd.low_resolution_ts() {
            lr.set_refresh_enabled(enabled);
        }
    }

    /// Return whether periodic background PD TSO refreshing is currently enabled.
    pub fn is_low_resolution_ts_refresh_enabled(&self) -> bool {
        self.pd
            .low_resolution_ts()
            .is_some_and(LowResolutionTs::is_refresh_enabled)
    }

    /// Validate that `read_ts` does not exceed the latest TSO allocated by PD
    /// (client-go `pdOracle.ValidateReadTS`).
    ///
    /// Returns [`Error::ReadTsOutOfRange`] when `i64::MAX <= read_ts < u64::MAX`,
    /// [`Error::LatestStaleRead`] when `read_ts == u64::MAX` and `is_stale_read` is `true`,
    /// `Ok(())` with 0 PD RPCs when `read_ts <= last_ts`, or coalesces concurrent callers into
    /// a singleflight PD `GetTimestamp` RPC and returns [`Error::FutureTsRead`] when
    /// `read_ts > fresh_ts`.
    pub async fn validate_read_ts(&self, read_ts: u64, is_stale_read: bool) -> Result<()> {
        validate_read_ts_with_pd(self.pd.as_ref(), read_ts, is_stale_read).await
    }

    /// Estimate a stale read timestamp `prev_seconds` seconds in the past using the cached TSO
    /// and local monotonic clock delta (client-go `pdOracle.GetStaleTimestamp`).
    pub async fn stale_ts(&self, prev_seconds: u64) -> Result<u64> {
        stale_ts_with_pd(self.pd.as_ref(), prev_seconds).await
    }

    // go: client-go tikv.KVStore.GetMinSafeTS L2
    /// Return the cached minimum `safe_ts` across active stores matching `txn_scope`
    /// (`""` or `"global"` for cluster-wide), or `0` when uninitialized or missing stores.
    pub fn get_min_safe_ts(&self, txn_scope: &str) -> u64 {
        self.pd
            .safe_ts_cache()
            .map_or(0, |cache| cache.get_min_safe_ts(txn_scope))
    }

    /// Refresh `safe_ts` once: queries PD's cluster-level `min-resolved-ts` HTTP API first when
    /// `txn_scope == "global"` and falls back to per-store PD HTTP / TiKV `StoreSafeTS` gRPCs.
    pub async fn update_safe_ts(&self) -> Result<()> {
        match self.pd.safe_ts_cache() {
            Some(cache) => cache.update_safe_ts().await,
            None => Err(Error::Unimplemented),
        }
    }

    /// Configure the transaction scope (`""` normalizes to `"global"`) used when refreshing
    /// `safe_ts`. Non-global scopes bypass PD's cluster-level shortcut so per-zone `min_safe_ts`
    /// values are populated.
    pub fn set_safe_ts_txn_scope(&self, txn_scope: impl Into<String>) {
        if let Some(cache) = self.pd.safe_ts_cache() {
            cache.set_txn_scope(txn_scope);
        }
    }

    /// Return the configured transaction scope used by `safe_ts` refreshes.
    pub fn safe_ts_txn_scope(&self) -> String {
        self.pd.safe_ts_cache().map_or_else(
            || crate::pd::GLOBAL_TXN_SCOPE.to_owned(),
            SafeTsCache::txn_scope,
        )
    }

    /// Set the periodic background `safe_ts` refresh interval (must be > 0).
    pub fn set_safe_ts_update_interval(&self, interval: Duration) -> Result<()> {
        match self.pd.safe_ts_cache() {
            Some(cache) => cache.set_update_interval(interval),
            None => Err(Error::Unimplemented),
        }
    }

    /// Return the configured periodic `safe_ts` refresh interval.
    pub fn safe_ts_update_interval(&self) -> Duration {
        self.pd
            .safe_ts_cache()
            .map_or(SafeTsCache::DEFAULT_UPDATE_INTERVAL, |cache| {
                cache.update_interval()
            })
    }

    /// Enable or disable opt-in periodic background `safe_ts` refreshing (disabled by default:
    /// 0 background RPCs unless enabled).
    pub fn set_safe_ts_refresh_enabled(&self, enabled: bool) {
        if let Some(cache) = self.pd.safe_ts_cache() {
            cache.set_refresh_enabled(enabled);
        }
    }

    /// Return whether periodic background `safe_ts` refreshing is currently enabled.
    pub fn is_safe_ts_refresh_enabled(&self) -> bool {
        self.pd
            .safe_ts_cache()
            .is_some_and(SafeTsCache::is_refresh_enabled)
    }

    /// Return a read-only [`DiagClient`](super::DiagClient) facade for cluster diagnostics (PD
    /// gRPC/HTTP, per-node TLS HTTP, `ResourceManager`, `GetLockWaitInfo`, `GetTiFlashSystemTable`,
    /// and direct gRPC channels).
    ///
    /// Diagnostic HTTP calls use an independent per-address HTTP/1.1 client isolated from
    /// `SafeTsCache`'s `PdHttpClient`.
    pub fn diag_client(&self) -> super::DiagClient {
        super::DiagClient::new(self.pd.clone(), self.keyspace)
    }

    /// Initialize and install a PD-backed [`ResourceGroupController`](crate::ResourceGroupController)
    /// on this client, loading RU coefficients from PD MetaStorage (`resource_group/controller`,
    /// falling back to Go defaults when absent), seeding the resource group metadata cache, and
    /// starting the background watch loop for hot updates.
    ///
    /// The returned controller starts disabled (`set_enabled(false)`); call `set_enabled(true)`
    /// when resource control is turned on.
    pub async fn init_resource_group_controller(
        &self,
    ) -> Result<Arc<crate::ResourceGroupController>> {
        let controller = crate::ResourceGroupController::load_from_pd(self.pd.clone()).await?;
        controller.start_watch();
        self.pd.set_resource_control(Some(Arc::clone(&controller)));
        Ok(controller)
    }

    /// Install or remove a [`ResourceGroupController`](crate::ResourceGroupController) on this
    /// client.
    pub fn set_resource_group_controller(
        &self,
        controller: Option<Arc<crate::ResourceGroupController>>,
    ) {
        self.pd.set_resource_control(controller);
    }

    /// Return the currently installed [`ResourceGroupController`](crate::ResourceGroupController),
    /// if any.
    pub fn resource_group_controller(&self) -> Option<Arc<crate::ResourceGroupController>> {
        self.pd.get_resource_control()
    }

    /// Dynamically update this client's per-store in-flight request limit (`tidb_store_limit`).
    ///
    /// Values `<= 0` disable the limit (default: `0`). Requests already in flight when the limit
    /// changes finish normally without hanging or leaking slots.
    pub fn set_store_limit(&self, limit: i64) {
        self.pd.set_store_limit(limit);
    }

    /// Return this client's current per-store in-flight request limit (`<= 0` means unlimited).
    pub fn store_limit(&self) -> i64 {
        self.pd.store_limit()
    }

    /// Fetch MVCC debug metadata for `key` (`MvccGetByKey`).
    ///
    /// Encodes `key` for the client's configured keyspace (`KeyMode::Txn`), locates the single
    /// region containing `key`, retries region and gRPC errors within `retry_backoff`, and
    /// returns the raw [`MvccGetByKeyResponse`](crate::proto::kvrpcpb::MvccGetByKeyResponse)
    /// intact (preserving both `error` and `info` even when both are populated).
    pub async fn mvcc_get_by_key(
        &self,
        key: Vec<u8>,
        retry_backoff: Backoff,
    ) -> Result<crate::proto::kvrpcpb::MvccGetByKeyResponse> {
        mvcc_get_by_key_with_pd(self.pd.clone(), self.keyspace, key, retry_backoff).await
    }

    /// Issue a single-region `MvccGetByStartTs` RPC (`CommandPri::Low`) against the region
    /// containing `key`, retrying region and transport errors within `retry_backoff`.
    pub async fn mvcc_get_by_start_ts_in_region(
        &self,
        key: &[u8],
        start_ts: u64,
        retry_backoff: Backoff,
    ) -> Result<(
        crate::region::RegionWithLeader,
        crate::proto::kvrpcpb::MvccGetByStartTsResponse,
    )> {
        self.diag_client()
            .mvcc_get_by_start_ts_in_region(key, start_ts, retry_backoff)
            .await
    }

    /// Resolve a single [`ProtoLockInfo`] and return milliseconds remaining until the lock expires.
    ///
    /// Returns `0` when the lock was resolved/cleaned or has no live TTL remaining, or `> 0` when
    /// the lock is still live and the caller should back off and retry.
    ///
    /// When `for_read` is `false`, resolution runs synchronously (`ForRead = false`, `Lite = true`)
    /// without read-only bypasses such as ignoring live locks with pushed `min_commit_ts`. When
    /// `for_read` is `true`, existing read-path behavior applies.
    pub async fn resolve_lock_info(
        &self,
        lock: ProtoLockInfo,
        caller_start_ts: u64,
        for_read: bool,
        backoff: Backoff,
    ) -> Result<u64> {
        resolve_lock_info_with_pd(
            self.pd.clone(),
            self.keyspace,
            lock,
            caller_start_ts,
            for_read,
            backoff,
        )
        .await
    }

    // go: client-go tikv.KVStore.GC L3
    /// Request garbage collection (GC) of the TiKV cluster.
    ///
    /// GC deletes MVCC records whose timestamp is lower than the given `safepoint`. We must guarantee
    ///  that all transactions started before this timestamp had committed. We can keep an active
    /// transaction list in application to decide which is the minimal start timestamp of them.
    ///
    /// For each key, the last mutation record (unless it's a deletion) before `safepoint` is retained.
    ///
    /// GC is performed by:
    /// 1. resolving all locks with timestamp <= `safepoint`
    /// 2. updating PD's known safepoint
    ///
    /// This is a simplified version of [GC in TiDB](https://docs.pingcap.com/tidb/stable/garbage-collection-overview).
    /// We skip the second step "delete ranges" which is an optimization for TiDB.
    pub async fn gc(&self, safepoint: Timestamp) -> Result<bool> {
        debug!("invoking transactional gc request");

        let options = ResolveLocksOptions {
            batch_size: SCAN_LOCK_BATCH_SIZE,
            ..Default::default()
        };
        self.cleanup_locks(.., &safepoint, options).await?;

        // update safepoint to PD
        let new_safe_point = self
            .pd
            .clone()
            .update_safepoint(safepoint.version())
            .await?;
        let res = new_safe_point == safepoint.version();
        if !res {
            info!(
                requested_safepoint = safepoint.version(),
                new_safe_point = new_safe_point;
                "GC safepoint not updated: PD already holds a newer safepoint"
            );
        }
        Ok(res)
    }

    // go: pd/client pd.client.UpdateGCSafePoint L2
    /// Update PD's GC safe point and return the resulting active safe point reported by PD.
    ///
    /// Passing `0` queries PD's current GC safe point without advancing it.
    pub async fn update_gc_safepoint(&self, safepoint: u64) -> Result<u64> {
        self.pd.clone().update_safepoint(safepoint).await
    }

    // go: client-go tikv.KVStore.resolveLocks L3
    // go: client-go tikv.ResolveLocksForRange L3
    pub async fn cleanup_locks(
        &self,
        range: impl Into<BoundRange>,
        safepoint: &Timestamp,
        options: ResolveLocksOptions,
    ) -> Result<CleanupLocksResult> {
        debug!("invoking cleanup async commit locks");
        // scan all locks with ts <= safepoint
        let ctx = ResolveLocksContext::default();
        let backoff = Backoff::equal_jitter_backoff(100, 10000, 50);
        let range = range.into().encode_keyspace(self.keyspace, KeyMode::Txn);
        let req = new_scan_lock_request(range, safepoint, options.batch_size);
        let plan = crate::request::PlanBuilder::new(self.pd.clone(), self.keyspace, req)
            .cleanup_locks(ctx.clone(), options, backoff, self.keyspace)
            .retry_multi_region(DEFAULT_REGION_BACKOFF)
            .extract_error()
            .merge(crate::request::Collect)
            .plan();
        plan.execute().await
    }

    // Note: `batch_size` must be >= expected number of locks.
    pub async fn scan_locks(
        &self,
        safepoint: &Timestamp,
        range: impl Into<BoundRange>,
        batch_size: u32,
    ) -> Result<Vec<ProtoLockInfo>> {
        use crate::request::TruncateKeyspace;

        let range = range.into().encode_keyspace(self.keyspace, KeyMode::Txn);
        let req = new_scan_lock_request(range, safepoint, batch_size);
        let plan = crate::request::PlanBuilder::new(self.pd.clone(), self.keyspace, req)
            .retry_multi_region(DEFAULT_REGION_BACKOFF)
            .merge(crate::request::Collect)
            .plan();
        Ok(plan.execute().await?.truncate_keyspace(self.keyspace))
    }

    /// Resolves the given locks and returns any that remain live.
    ///
    /// This method retries until either all locks are resolved or the provided
    /// `backoff` is exhausted. The `timestamp` is used as the caller start
    /// timestamp when checking transaction status.
    pub async fn resolve_locks(
        &self,
        locks: Vec<ProtoLockInfo>,
        timestamp: Timestamp,
        backoff: Backoff,
    ) -> Result<Vec<ProtoLockInfo>> {
        resolve_locks_with_pd(self.pd.clone(), self.keyspace, locks, timestamp, backoff).await
    }

    // go: client-go tikv.KVStore.UnsafeDestroyRange L3
    /// Cleans up all keys in a range and quickly reclaim disk space.
    ///
    /// The range can span over multiple regions.
    ///
    /// Note that the request will directly delete data from RocksDB, and all MVCC will be erased.
    ///
    /// This interface is intended for special scenarios that resemble operations like "drop table" or "drop database" in TiDB.
    pub async fn unsafe_destroy_range(&self, range: impl Into<BoundRange>) -> Result<()> {
        let range = range.into().encode_keyspace(self.keyspace, KeyMode::Txn);
        let req = new_unsafe_destroy_range_request(range);
        let plan = crate::request::PlanBuilder::new(self.pd.clone(), self.keyspace, req)
            .all_stores(DEFAULT_STORE_BACKOFF)
            .merge(crate::request::Collect)
            .plan();
        plan.execute().await
    }

    fn new_transaction(&self, timestamp: Timestamp, options: TransactionOptions) -> Transaction {
        Transaction::new(timestamp, self.pd.clone(), options, self.keyspace)
    }
}

async fn resolve_locks_with_pd(
    pd: Arc<impl PdClient>,
    keyspace: Keyspace,
    locks: Vec<ProtoLockInfo>,
    timestamp: Timestamp,
    mut backoff: Backoff,
) -> Result<Vec<ProtoLockInfo>> {
    use crate::request::TruncateKeyspace;
    use crate::transaction::lock::resolve_locks_with_expiry;
    use crate::transaction::lock::LockBackoff;

    if backoff.is_unstarted_time_budget() {
        backoff = backoff.start();
    }
    let region_backoff = if backoff.is_time_budget() {
        backoff.clone()
    } else {
        DEFAULT_REGION_BACKOFF
    };
    let mut lock_backoff = LockBackoff::new(backoff);
    let mut live_locks = locks;
    loop {
        let found = resolve_locks_with_expiry(
            live_locks.encode_keyspace(keyspace, KeyMode::Txn),
            timestamp.clone(),
            pd.clone(),
            keyspace,
            region_backoff.clone(),
            None,
            None,
            None,
        )
        .await?;
        live_locks = found.live.truncate_keyspace(keyspace);
        if live_locks.is_empty() {
            return Ok(live_locks);
        }

        match lock_backoff
            .wait_or_exhausted(found.ms_before_expired, pd.clone(), live_locks.clone())
            .await
        {
            Ok(()) => {}
            Err(Error::BackoffExhausted { last, .. }) => match *last {
                Error::ResolveLockError(remaining) => return Ok(remaining),
                other => return Err(other),
            },
            Err(Error::ResolveLockError(remaining)) => return Ok(remaining),
            Err(err) => return Err(err),
        }
    }
}

pub(crate) async fn low_resolution_ts_or_refresh_with_pd(
    pd: Arc<impl PdClient>,
) -> Result<Timestamp> {
    crate::transaction::low_resolution_timestamp(pd).await
}

pub(crate) async fn validate_read_ts_with_pd(
    pd: &impl PdClient,
    read_ts: u64,
    is_stale_read: bool,
) -> Result<()> {
    match pd.low_resolution_ts() {
        Some(lr) => lr.validate_read_ts(read_ts, is_stale_read).await,
        None => Err(Error::Unimplemented),
    }
}

pub(crate) async fn stale_ts_with_pd(pd: &impl PdClient, prev_seconds: u64) -> Result<u64> {
    match pd.low_resolution_ts() {
        Some(lr) => lr.stale_ts(prev_seconds).await,
        None => Err(Error::Unimplemented),
    }
}

pub(crate) async fn mvcc_get_by_key_with_pd(
    pd: Arc<impl PdClient>,
    keyspace: Keyspace,
    key: Vec<u8>,
    retry_backoff: Backoff,
) -> Result<crate::proto::kvrpcpb::MvccGetByKeyResponse> {
    let encoded_key: Vec<u8> = crate::Key::from(key)
        .encode_keyspace(keyspace, KeyMode::Txn)
        .into();
    let req = new_mvcc_get_by_key_request(encoded_key);
    let plan = crate::request::PlanBuilder::new(pd, keyspace, req)
        .retry_multi_region(retry_backoff)
        .merge(crate::request::CollectSingle)
        .plan();
    plan.execute().await
}

pub(crate) async fn resolve_lock_info_with_pd(
    pd: Arc<impl PdClient>,
    keyspace: Keyspace,
    lock: ProtoLockInfo,
    caller_start_ts: u64,
    for_read: bool,
    mut backoff: Backoff,
) -> Result<u64> {
    if backoff.is_unstarted_time_budget() {
        backoff = backoff.start();
    }
    if backoff.txn_start_ts().is_none() && caller_start_ts != 0 {
        backoff.set_txn_start_ts(caller_start_ts);
    }
    let encoded_locks = vec![lock].encode_keyspace(keyspace, KeyMode::Txn);
    let read = crate::transaction::resolve_locks_impl(
        encoded_locks,
        Timestamp::from_version(caller_start_ts),
        pd,
        keyspace,
        for_read,
        true,
        backoff,
        None,
        None,
        None,
    )
    .await?;
    Ok(read.ms_before_expired.max(0) as u64)
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::Arc;

    use super::*;
    use crate::mock::MockKvClient;
    use crate::mock::MockPdClient;
    use crate::proto::kvrpcpb;

    #[tokio::test]
    async fn resolve_locks_uses_txn_lock_fast_and_caps_by_ms_before_expired() {
        let lock = ProtoLockInfo {
            key: b"k".to_vec(),
            primary_lock: b"pk".to_vec(),
            // Physical timestamp 0; TTL 1 ms -> ms_before_expired == 1 ms under MockPdClient clock (0).
            lock_version: 0,
            lock_ttl: 1,
            ..Default::default()
        };
        let lock_for_resp = lock.clone();
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        lock_ttl: 1,
                        lock_info: Some(lock_for_resp.clone()),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                panic!("unexpected request");
            },
        )));
        let bo = Backoff::time_budget(4).start();
        let start = crate::util::log::test_logger::checkpoint();
        let remaining = resolve_locks_with_pd(
            pd,
            Keyspace::Disable,
            vec![lock],
            Timestamp::default(),
            bo.clone(),
        )
        .await
        .unwrap();
        assert_eq!(remaining.len(), 1);
        // txnLockFast's 2ms base step is capped to ms_before_expired (1ms) per round until the 4ms
        // budget is exhausted, returning remaining live locks without BackoffExhausted.
        assert_eq!(bo.total_sleep_ms(), 4);
        let records = crate::util::log::test_logger::since(start);
        assert!(records.iter().any(|r| {
            r.level == log::Level::Debug
                && r.message == "retry later"
                && r.kv("type") == Some("txnLockFast")
                && r.kv("totalSleep") == Some("1")
        }));
    }

    #[tokio::test]
    async fn mvcc_get_by_key_returns_writes_and_retries_region_miss() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Mutex;

        use crate::proto::errorpb;

        let calls = Arc::new(AtomicUsize::new(0));
        let calls_hook = calls.clone();
        let seen_reqs = Arc::new(Mutex::new(Vec::new()));
        let seen_reqs_hook = seen_reqs.clone();
        let updated_leader = Arc::new(Mutex::new(None));
        let updated_leader_hook = updated_leader.clone();

        let pd = Arc::new(
            MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                let req = req
                    .downcast_ref::<kvrpcpb::MvccGetByKeyRequest>()
                    .expect("expected MvccGetByKeyRequest")
                    .clone();
                seen_reqs_hook.lock().unwrap().push(req);
                let attempt = calls_hook.fetch_add(1, Ordering::SeqCst);
                if attempt == 0 {
                    return Ok(Box::new(kvrpcpb::MvccGetByKeyResponse {
                        region_error: Some(Box::new(errorpb::Error {
                            not_leader: Some(errorpb::NotLeader {
                                region_id: 1,
                                leader: Some(crate::proto::metapb::Peer {
                                    id: 9,
                                    store_id: 41,
                                    ..Default::default()
                                }),
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                Ok(Box::new(kvrpcpb::MvccGetByKeyResponse {
                    info: Some(kvrpcpb::MvccInfo {
                        writes: vec![kvrpcpb::MvccWrite {
                            r#type: kvrpcpb::Op::Put as i32,
                            start_ts: 100,
                            commit_ts: 120,
                            short_value: b"val".to_vec(),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }),
                    ..Default::default()
                }) as Box<dyn Any>)
            }))
            .with_update_leader_hook(move |ver_id, peer| {
                *updated_leader_hook.lock().unwrap() = Some((ver_id, peer));
                Ok(())
            }),
        );

        let resp = mvcc_get_by_key_with_pd(
            pd,
            Keyspace::Enable { keyspace_id: 7 },
            vec![1, b'k'],
            Backoff::time_budget(100),
        )
        .await
        .unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(updated_leader.lock().unwrap().is_some());
        assert!(resp.error.is_empty());
        let writes = resp.info.unwrap().writes;
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[0].start_ts, 100);
        assert_eq!(writes[0].commit_ts, 120);
        assert_eq!(writes[0].short_value, b"val");

        let sent = seen_reqs.lock().unwrap();
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0].key, vec![b'x', 0, 0, 7, 1, b'k']);
        assert_eq!(
            sent[0].context.as_ref().unwrap().api_version,
            kvrpcpb::ApiVersion::V2 as i32
        );
    }

    #[tokio::test]
    async fn mvcc_get_by_key_preserves_string_error_and_none_info() {
        let pd_err = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                assert!(req.is::<kvrpcpb::MvccGetByKeyRequest>());
                Ok(Box::new(kvrpcpb::MvccGetByKeyResponse {
                    error: "mvcc lookup failed".to_owned(),
                    info: None,
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let resp = mvcc_get_by_key_with_pd(
            pd_err,
            Keyspace::Disable,
            b"k1".to_vec(),
            Backoff::no_backoff(),
        )
        .await
        .unwrap();
        assert_eq!(resp.error, "mvcc lookup failed");
        assert!(resp.info.is_none());

        let pd_empty = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                assert!(req.is::<kvrpcpb::MvccGetByKeyRequest>());
                Ok(Box::new(kvrpcpb::MvccGetByKeyResponse {
                    error: String::new(),
                    info: None,
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let resp = mvcc_get_by_key_with_pd(
            pd_empty,
            Keyspace::Disable,
            b"k2".to_vec(),
            Backoff::no_backoff(),
        )
        .await
        .unwrap();
        assert!(resp.error.is_empty());
        assert!(resp.info.is_none());

        let pd_both = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                assert!(req.is::<kvrpcpb::MvccGetByKeyRequest>());
                Ok(Box::new(kvrpcpb::MvccGetByKeyResponse {
                    error: "partial warning".to_owned(),
                    info: Some(kvrpcpb::MvccInfo {
                        writes: vec![kvrpcpb::MvccWrite {
                            start_ts: 11,
                            commit_ts: 22,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }),
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let resp = mvcc_get_by_key_with_pd(
            pd_both,
            Keyspace::Disable,
            b"k3".to_vec(),
            Backoff::no_backoff(),
        )
        .await
        .unwrap();
        assert_eq!(resp.error, "partial warning");
        let writes = resp.info.expect("info preserved alongside error").writes;
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[0].commit_ts, 22);
    }

    #[tokio::test]
    async fn mvcc_get_by_key_fails_when_region_retry_backoff_exhausted() {
        use crate::proto::errorpb;

        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                assert!(req.is::<kvrpcpb::MvccGetByKeyRequest>());
                Ok(Box::new(kvrpcpb::MvccGetByKeyResponse {
                    region_error: Some(Box::new(errorpb::Error {
                        region_not_found: Some(errorpb::RegionNotFound { region_id: 1 }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let err =
            mvcc_get_by_key_with_pd(pd, Keyspace::Disable, b"k1".to_vec(), Backoff::no_backoff())
                .await
                .unwrap_err();
        assert!(matches!(err, crate::Error::RegionError(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn resolve_lock_info_for_read_false_resolves_synchronously_and_reports_live_ttl() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        // 1. Committed transaction (> caller_start_ts): `for_read = false` must resolve the
        // secondary lock synchronously on TiKV before returning 0 (even when caller_start_ts == 0
        // or < commit_ts).
        let resolve_calls = Arc::new(AtomicUsize::new(0));
        let resolve_calls_hook = resolve_calls.clone();
        let pd_committed = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(check) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    assert_eq!(check.caller_start_ts, 0);
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 200,
                        action: kvrpcpb::Action::NoAction as i32,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(resolve) = req.downcast_ref::<kvrpcpb::ResolveLockRequest>() {
                    resolve_calls_hook.fetch_add(1, Ordering::SeqCst);
                    assert_eq!(resolve.start_version, 100);
                    assert_eq!(resolve.commit_version, 200);
                    assert_eq!(resolve.keys, vec![b"secondary".to_vec()]);
                    return Ok(Box::new(kvrpcpb::ResolveLockResponse::default()) as Box<dyn Any>);
                }
                panic!("unexpected request");
            },
        )));
        let lock = ProtoLockInfo {
            key: b"secondary".to_vec(),
            primary_lock: b"primary".to_vec(),
            lock_version: 100,
            lock_ttl: 0,
            lock_type: kvrpcpb::Op::Put as i32,
            ..Default::default()
        };
        let ms = resolve_lock_info_with_pd(
            pd_committed,
            Keyspace::Disable,
            lock,
            0,
            false,
            Backoff::time_budget(1000),
        )
        .await
        .unwrap();
        assert_eq!(ms, 0);
        assert_eq!(resolve_calls.load(Ordering::SeqCst), 1);

        // 2. Live lock with `MinCommitTsPushed`: `for_read = false` must NOT bypass waiting via
        // read-only `min_commit_ts` ignore, and must return `ms_before_expired > 0`.
        // Meanwhile, `for_read = true` on the same live lock ignores it and returns 0.
        let now_ts = Timestamp {
            physical: 1000,
            logical: 0,
            ..Default::default()
        };
        let lock_ts = Timestamp {
            physical: 990,
            logical: 0,
            ..Default::default()
        }
        .version();
        let live_lock = ProtoLockInfo {
            key: b"k".to_vec(),
            primary_lock: b"pk".to_vec(),
            lock_version: lock_ts,
            lock_ttl: 500,
            min_commit_ts: now_ts.version() + (1 << 18),
            use_async_commit: true,
            lock_type: kvrpcpb::Op::Put as i32,
            ..Default::default()
        };
        let live_lock_resp = live_lock.clone();
        let now_ts_hook = now_ts.clone();
        let pd_live = Arc::new(
            MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        lock_ttl: 500,
                        lock_info: Some(live_lock_resp.clone()),
                        action: kvrpcpb::Action::MinCommitTsPushed as i32,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                panic!("unexpected request");
            }))
            .with_timestamp_hook(move || now_ts_hook.clone()),
        );

        let ms_non_read = resolve_lock_info_with_pd(
            pd_live.clone(),
            Keyspace::Disable,
            live_lock.clone(),
            500,
            false,
            Backoff::time_budget(1000),
        )
        .await
        .unwrap();
        // 990 + 500 - 1000 = 490 ms remaining.
        assert_eq!(ms_non_read, 490);

        let ms_for_read = resolve_lock_info_with_pd(
            pd_live,
            Keyspace::Disable,
            live_lock,
            500,
            true,
            Backoff::time_budget(1000),
        )
        .await
        .unwrap();
        assert_eq!(ms_for_read, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn low_resolution_ts_or_refresh_only_refreshes_when_empty_or_expired() {
        use std::sync::atomic::{AtomicU64, Ordering};

        let pd_calls = Arc::new(AtomicU64::new(0));
        let pd_calls_hook = pd_calls.clone();
        let pd = Arc::new(MockPdClient::default().with_timestamp_hook(move || {
            let n = pd_calls_hook.fetch_add(1, Ordering::SeqCst) + 1;
            Timestamp::from_version(n * 100)
        }));

        // Cold cache: fetches 1 TSO from PD.
        let ts1 = low_resolution_ts_or_refresh_with_pd(pd.clone())
            .await
            .unwrap();
        assert_eq!(ts1.version(), 100);
        assert_eq!(pd_calls.load(Ordering::SeqCst), 1);

        // Within <= 2s (even advancing to 1.9s): returns cached value with 0 PD RPCs.
        tokio::time::advance(std::time::Duration::from_millis(1000)).await;
        let ts2 = low_resolution_ts_or_refresh_with_pd(pd.clone())
            .await
            .unwrap();
        assert_eq!(ts2.version(), 100);
        assert_eq!(pd_calls.load(Ordering::SeqCst), 1);

        tokio::time::advance(std::time::Duration::from_millis(900)).await;
        let ts3 = low_resolution_ts_or_refresh_with_pd(pd.clone())
            .await
            .unwrap();
        assert_eq!(ts3.version(), 100);
        assert_eq!(pd_calls.load(Ordering::SeqCst), 1);

        // After > 2s (total 2.1s): refreshes with 1 PD RPC.
        tokio::time::advance(std::time::Duration::from_millis(200)).await;
        let ts4 = low_resolution_ts_or_refresh_with_pd(pd.clone())
            .await
            .unwrap();
        assert_eq!(ts4.version(), 200);
        assert_eq!(pd_calls.load(Ordering::SeqCst), 2);

        // Subsequent call within <= 2s uses the refreshed cached value with 0 PD RPCs.
        tokio::time::advance(std::time::Duration::from_millis(1500)).await;
        let ts5 = low_resolution_ts_or_refresh_with_pd(pd).await.unwrap();
        assert_eq!(ts5.version(), 200);
        assert_eq!(pd_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn mock_pd_client_supports_cluster_id_validation_stale_ts_and_safe_ts() {
        use std::sync::atomic::AtomicU64;
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;

        use futures::FutureExt;

        use crate::proto::metapb;

        let tso_calls = Arc::new(AtomicUsize::new(0));
        let tso_calls_c = tso_calls.clone();
        let physical_ms = 1_700_000_000_000i64;
        let store1 = (
            metapb::Store {
                id: 1,
                address: "kv-1".to_owned(),
                labels: vec![metapb::StoreLabel {
                    key: crate::pd::DC_LABEL_KEY.to_owned(),
                    value: "dc1".to_owned(),
                }],
                ..Default::default()
            },
            MockKvClient::with_dispatch_hook(|req: &dyn Any| {
                assert!(req.is::<kvrpcpb::StoreSafeTsRequest>());
                Ok(Box::new(kvrpcpb::StoreSafeTsResponse { safe_ts: 900 }) as Box<dyn Any>)
            }),
        );
        let store2 = (
            metapb::Store {
                id: 2,
                address: "kv-2".to_owned(),
                labels: vec![metapb::StoreLabel {
                    key: crate::pd::DC_LABEL_KEY.to_owned(),
                    value: "dc2".to_owned(),
                }],
                ..Default::default()
            },
            MockKvClient::with_dispatch_hook(|req: &dyn Any| {
                assert!(req.is::<kvrpcpb::StoreSafeTsRequest>());
                Ok(Box::new(kvrpcpb::StoreSafeTsResponse { safe_ts: 700 }) as Box<dyn Any>)
            }),
        );
        let seq = Arc::new(AtomicU64::new(0));
        let seq_c = seq.clone();

        let pd = Arc::new(
            MockPdClient::default()
                .with_cluster_id(4242)
                .with_stores(vec![store1, store2])
                .with_async_timestamp_hook(move || {
                    let calls = tso_calls_c.clone();
                    let seq = seq_c.clone();
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        let logical = seq.fetch_add(1, Ordering::SeqCst) as i64 + 1;
                        Ok(Timestamp {
                            physical: physical_ms,
                            logical,
                            ..Default::default()
                        })
                    }
                    .boxed()
                }),
        );

        assert_eq!(pd.cluster_id(), 4242);
        let lr = pd.low_resolution_ts().unwrap();
        assert!(!lr.is_refresh_enabled());

        // Inactive over >= 60s -> 0 PD RPCs.
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(tso_calls.load(Ordering::SeqCst), 0);

        // Concurrent validation of a future TS shares 1 PD RPC, then stale_ts uses cached TS.
        let future_ts = ((physical_ms as u64) << 18) + 1;
        let futures_vec = (0..6)
            .map(|_| validate_read_ts_with_pd(pd.as_ref(), future_ts, true))
            .collect::<Vec<_>>();
        for res in futures::future::join_all(futures_vec).await {
            res.unwrap();
        }
        assert_eq!(tso_calls.load(Ordering::SeqCst), 1);

        let stale = stale_ts_with_pd(pd.as_ref(), 5).await.unwrap();
        assert_eq!(tso_calls.load(Ordering::SeqCst), 1);
        assert_eq!(stale, ((physical_ms - 5_000) as u64) << 18);

        // SafeTS updates from configured mock stores with zone scope filtering.
        let safe_cache = pd.safe_ts_cache().unwrap();
        assert_eq!(safe_cache.get_min_safe_ts(crate::pd::GLOBAL_TXN_SCOPE), 0);
        safe_cache.update_safe_ts().await.unwrap();
        assert_eq!(safe_cache.get_min_safe_ts(crate::pd::GLOBAL_TXN_SCOPE), 700);
        assert_eq!(safe_cache.get_min_safe_ts("dc1"), 900);
        assert_eq!(safe_cache.get_min_safe_ts("dc2"), 700);
    }

    #[tokio::test]
    async fn transaction_client_cluster_id_and_safe_ts_end_to_end_over_mock_grpc() {
        use std::convert::Infallible;
        use std::sync::atomic::AtomicU64;
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;
        use std::task::Context;
        use std::task::Poll;

        use futures::stream::BoxStream;
        use futures::StreamExt;
        use tonic::codegen::http;
        use tonic::codegen::Body;
        use tonic::codegen::BoxFuture;
        use tonic::codegen::Service;
        use tonic::codegen::StdError;
        use tonic::server::NamedService;
        use tonic::server::StreamingService;
        use tonic::server::UnaryService;
        use tonic::transport::server::TcpIncoming;
        use tonic::transport::Server;

        use crate::proto::metapb;
        use crate::proto::pdpb;
        use crate::BatchConfig;

        const CLUSTER_ID: u64 = 987_654_321;
        let pd_physical_ms = 1_700_000_000_000i64;

        #[derive(Clone)]
        struct FakePd {
            pd_addr: String,
            stores: Vec<metapb::Store>,
            members_calls: Arc<AtomicUsize>,
            tso_calls: Arc<AtomicUsize>,
            logical: Arc<AtomicU64>,
            physical_ms: i64,
        }

        impl NamedService for FakePd {
            const NAME: &'static str = "pdpb.PD";
        }

        struct MembersSvc(String, Arc<AtomicUsize>);
        impl UnaryService<pdpb::GetMembersRequest> for MembersSvc {
            type Response = pdpb::GetMembersResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(&mut self, _: tonic::Request<pdpb::GetMembersRequest>) -> Self::Future {
                self.1.fetch_add(1, Ordering::SeqCst);
                let member = pdpb::Member {
                    member_id: 1,
                    client_urls: vec![self.0.clone()],
                    ..Default::default()
                };
                futures::future::ready(Ok(tonic::Response::new(pdpb::GetMembersResponse {
                    header: Some(pdpb::ResponseHeader {
                        cluster_id: CLUSTER_ID,
                        ..Default::default()
                    }),
                    members: vec![member.clone()],
                    leader: Some(member),
                    ..Default::default()
                })))
            }
        }

        struct AllStoresSvc(Vec<metapb::Store>);
        impl UnaryService<pdpb::GetAllStoresRequest> for AllStoresSvc {
            type Response = pdpb::GetAllStoresResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(&mut self, _: tonic::Request<pdpb::GetAllStoresRequest>) -> Self::Future {
                futures::future::ready(Ok(tonic::Response::new(pdpb::GetAllStoresResponse {
                    header: Some(pdpb::ResponseHeader {
                        cluster_id: CLUSTER_ID,
                        ..Default::default()
                    }),
                    stores: self.0.clone(),
                })))
            }
        }

        struct TsoSvc {
            tso_calls: Arc<AtomicUsize>,
            logical: Arc<AtomicU64>,
            physical_ms: i64,
        }

        impl StreamingService<pdpb::TsoRequest> for TsoSvc {
            type Response = pdpb::TsoResponse;
            type ResponseStream =
                BoxStream<'static, std::result::Result<pdpb::TsoResponse, tonic::Status>>;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::ResponseStream>, tonic::Status>,
            >;

            fn call(
                &mut self,
                req: tonic::Request<tonic::Streaming<pdpb::TsoRequest>>,
            ) -> Self::Future {
                let tso_calls = self.tso_calls.clone();
                let logical = self.logical.clone();
                let physical_ms = self.physical_ms;
                let stream = req.into_inner().map(move |item| {
                    let req = item?;
                    tso_calls.fetch_add(1, Ordering::SeqCst);
                    let tail = logical.fetch_add(req.count as u64, Ordering::SeqCst) as i64
                        + req.count as i64;
                    Ok(pdpb::TsoResponse {
                        header: Some(pdpb::ResponseHeader {
                            cluster_id: CLUSTER_ID,
                            ..Default::default()
                        }),
                        count: req.count,
                        timestamp: Some(Timestamp {
                            physical: physical_ms,
                            logical: tail,
                            ..Default::default()
                        }),
                    })
                });
                futures::future::ready(Ok(tonic::Response::new(Box::pin(stream))))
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
                                .unary(MembersSvc(pd.pd_addr, pd.members_calls), req)
                                .await
                        }
                        "/pdpb.PD/GetAllStores" => {
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                                .unary(AllStoresSvc(pd.stores), req)
                                .await
                        }
                        "/pdpb.PD/Tso" => {
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                                .streaming(
                                    TsoSvc {
                                        tso_calls: pd.tso_calls,
                                        logical: pd.logical,
                                        physical_ms: pd.physical_ms,
                                    },
                                    req,
                                )
                                .await
                        }
                        other => panic!("unexpected PD RPC: {other}"),
                    };
                    Ok(resp)
                })
            }
        }

        #[derive(Clone)]
        struct FakeTikvSafeTs(u64);
        impl NamedService for FakeTikvSafeTs {
            const NAME: &'static str = "tikvpb.Tikv";
        }

        struct StoreSafeTsSvc(u64);
        impl UnaryService<kvrpcpb::StoreSafeTsRequest> for StoreSafeTsSvc {
            type Response = kvrpcpb::StoreSafeTsResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(&mut self, _: tonic::Request<kvrpcpb::StoreSafeTsRequest>) -> Self::Future {
                futures::future::ready(Ok(tonic::Response::new(kvrpcpb::StoreSafeTsResponse {
                    safe_ts: self.0,
                })))
            }
        }

        impl<B> Service<http::Request<B>> for FakeTikvSafeTs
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
                let safe_ts = self.0;
                Box::pin(async move {
                    let mut grpc = tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                    let resp = match path.as_str() {
                        "/tikvpb.Tikv/GetStoreSafeTS" => {
                            grpc.unary(StoreSafeTsSvc(safe_ts), req).await
                        }
                        other => panic!("unexpected TiKV RPC: {other}"),
                    };
                    Ok(resp)
                })
            }
        }

        async fn spawn_tikv(safe_ts: u64) -> (String, tokio::task::JoinHandle<()>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
            let handle = tokio::spawn(async move {
                let _ = Server::builder()
                    .add_service(FakeTikvSafeTs(safe_ts))
                    .serve_with_incoming(incoming)
                    .await;
            });
            (addr, handle)
        }

        let ts1 = 500_000u64 << 18;
        let ts2 = 300_000u64 << 18;
        let (tikv1_addr, tikv1_srv) = spawn_tikv(ts1).await;
        let (tikv2_addr, tikv2_srv) = spawn_tikv(ts2).await;

        let pd_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pd_addr = pd_listener.local_addr().unwrap().to_string();
        let pd_incoming = TcpIncoming::from_listener(pd_listener, true, None).unwrap();

        let members_calls = Arc::new(AtomicUsize::new(0));
        let tso_calls = Arc::new(AtomicUsize::new(0));
        let pd_srv = tokio::spawn({
            let pd_addr = pd_addr.clone();
            let members_calls = members_calls.clone();
            let tso_calls = tso_calls.clone();
            async move {
                let _ = Server::builder()
                    .add_service(FakePd {
                        pd_addr,
                        stores: vec![
                            metapb::Store {
                                id: 11,
                                address: tikv1_addr,
                                labels: vec![metapb::StoreLabel {
                                    key: crate::pd::DC_LABEL_KEY.to_owned(),
                                    value: "z1".to_owned(),
                                }],
                                ..Default::default()
                            },
                            metapb::Store {
                                id: 12,
                                address: tikv2_addr,
                                labels: vec![metapb::StoreLabel {
                                    key: crate::pd::DC_LABEL_KEY.to_owned(),
                                    value: "z2".to_owned(),
                                }],
                                ..Default::default()
                            },
                        ],
                        members_calls,
                        tso_calls,
                        logical: Arc::new(AtomicU64::new(0)),
                        physical_ms: pd_physical_ms,
                    })
                    .serve_with_incoming(pd_incoming)
                    .await;
            }
        });

        let config = Config::default().with_batch(BatchConfig {
            max_batch_size: 0,
            ..Default::default()
        });
        let client = Client::new_with_config(vec![pd_addr], config)
            .await
            .unwrap();

        let connect_members = members_calls.load(Ordering::SeqCst);
        assert!(connect_members >= 1);
        assert_eq!(tso_calls.load(Ordering::SeqCst), 0);

        // `cluster_id()` returns the PD handshake ID with 0 extra PD RPCs.
        assert_eq!(client.cluster_id(), CLUSTER_ID);
        assert_eq!(client.cluster_id(), CLUSTER_ID);
        assert_eq!(members_calls.load(Ordering::SeqCst), connect_members);
        assert_eq!(tso_calls.load(Ordering::SeqCst), 0);

        // Background refresh switches default to disabled; SafeTS defaults to 0.
        assert!(!client.is_low_resolution_ts_refresh_enabled());
        assert!(!client.is_safe_ts_refresh_enabled());
        assert!(client.last_low_resolution_ts().is_none());
        assert_eq!(client.get_min_safe_ts("global"), 0);
        assert_eq!(client.get_min_safe_ts(""), 0);

        // Interval settings validate and propagate cleanly.
        assert!(client
            .set_low_resolution_ts_update_interval(Duration::ZERO)
            .is_err());
        client
            .set_low_resolution_ts_update_interval(Duration::from_millis(50))
            .unwrap();
        assert_eq!(
            client.low_resolution_ts_update_interval(),
            Duration::from_millis(50)
        );
        client
            .set_safe_ts_update_interval(Duration::from_millis(75))
            .unwrap();
        assert_eq!(client.safe_ts_update_interval(), Duration::from_millis(75));

        // Explicit SafeTS refresh pulls StoreSafeTS across all active stores and scopes.
        client.update_safe_ts().await.unwrap();
        assert_eq!(client.get_min_safe_ts("global"), ts2);
        assert_eq!(client.get_min_safe_ts(""), ts2);
        assert_eq!(client.get_min_safe_ts("z1"), ts1);
        assert_eq!(client.get_min_safe_ts("z2"), ts2);

        // Toggle refresh switches cleanly without leaking tasks.
        client.set_low_resolution_ts_refresh_enabled(true);
        assert!(client.is_low_resolution_ts_refresh_enabled());
        client.set_low_resolution_ts_refresh_enabled(false);
        assert!(!client.is_low_resolution_ts_refresh_enabled());

        client.set_safe_ts_refresh_enabled(true);
        assert!(client.is_safe_ts_refresh_enabled());
        client.set_safe_ts_refresh_enabled(false);
        assert!(!client.is_safe_ts_refresh_enabled());

        // `validate_read_ts` and `stale_ts` work end-to-end through `TransactionClient`.
        let err = client.validate_read_ts(u64::MAX, true).await.unwrap_err();
        assert!(matches!(err, Error::LatestStaleRead), "got {err:?}");
        client.validate_read_ts(u64::MAX, false).await.unwrap();
        assert_eq!(tso_calls.load(Ordering::SeqCst), 0);

        // Validate read_ts=1 fetches 1 TSO (physical = pd_physical_ms, logical = 1).
        client.validate_read_ts(1, true).await.unwrap();
        assert_eq!(tso_calls.load(Ordering::SeqCst), 1);
        let cached = client.last_low_resolution_ts().unwrap();
        assert_eq!(cached.physical, pd_physical_ms);

        // Future read_ts exceeds fresh PD TSO -> FutureTsRead.
        let future_ts = ((pd_physical_ms as u64) << 18) + 100;
        let err = client.validate_read_ts(future_ts, true).await.unwrap_err();
        assert!(
            matches!(err, Error::FutureTsRead { read_ts, .. } if read_ts == future_ts),
            "got {err:?}"
        );

        // `stale_ts` computes from cached TSO with 0 extra TSO RPCs.
        let before_tso = tso_calls.load(Ordering::SeqCst);
        let stale = client.stale_ts(10).await.unwrap();
        assert_eq!(tso_calls.load(Ordering::SeqCst), before_tso);
        assert!(stale <= cached.version());

        pd_srv.abort();
        tikv1_srv.abort();
        tikv2_srv.abort();
    }

    #[tokio::test]
    async fn transaction_client_safe_ts_prefers_pd_min_resolved_ts_and_falls_back_on_error() {
        use std::convert::Infallible;
        use std::sync::atomic::AtomicBool;
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;
        use std::task::Context;
        use std::task::Poll;

        use tokio::io::AsyncReadExt;
        use tokio::io::AsyncWriteExt;
        use tonic::codegen::http;
        use tonic::codegen::Body;
        use tonic::codegen::BoxFuture;
        use tonic::codegen::Service;
        use tonic::codegen::StdError;
        use tonic::server::NamedService;
        use tonic::server::UnaryService;
        use tonic::transport::server::TcpIncoming;
        use tonic::transport::Server;

        use crate::proto::metapb;
        use crate::proto::pdpb;
        use crate::BatchConfig;

        const CLUSTER_ID: u64 = 109_800_001;
        const STORE_1_ID: u64 = 41_098;
        const STORE_2_ID: u64 = 41_099;

        #[derive(Clone)]
        struct FakePd {
            pd_grpc_addr: String,
            pd_http_addr: String,
            stores: Vec<metapb::Store>,
        }

        impl NamedService for FakePd {
            const NAME: &'static str = "pdpb.PD";
        }

        struct MembersSvc(String, String);
        impl UnaryService<pdpb::GetMembersRequest> for MembersSvc {
            type Response = pdpb::GetMembersResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(&mut self, _: tonic::Request<pdpb::GetMembersRequest>) -> Self::Future {
                let leader = pdpb::Member {
                    member_id: 1,
                    client_urls: vec![format!("http://{}", self.0)],
                    ..Default::default()
                };
                let http_member = pdpb::Member {
                    member_id: 2,
                    client_urls: vec![format!("http://{}", self.1)],
                    ..Default::default()
                };
                futures::future::ready(Ok(tonic::Response::new(pdpb::GetMembersResponse {
                    header: Some(pdpb::ResponseHeader {
                        cluster_id: CLUSTER_ID,
                        ..Default::default()
                    }),
                    members: vec![leader.clone(), http_member],
                    leader: Some(leader),
                    ..Default::default()
                })))
            }
        }

        struct AllStoresSvc(Vec<metapb::Store>);
        impl UnaryService<pdpb::GetAllStoresRequest> for AllStoresSvc {
            type Response = pdpb::GetAllStoresResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(&mut self, _: tonic::Request<pdpb::GetAllStoresRequest>) -> Self::Future {
                futures::future::ready(Ok(tonic::Response::new(pdpb::GetAllStoresResponse {
                    header: Some(pdpb::ResponseHeader {
                        cluster_id: CLUSTER_ID,
                        ..Default::default()
                    }),
                    stores: self.0.clone(),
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
                                .unary(MembersSvc(pd.pd_grpc_addr, pd.pd_http_addr), req)
                                .await
                        }
                        "/pdpb.PD/GetAllStores" => {
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                                .unary(AllStoresSvc(pd.stores), req)
                                .await
                        }
                        "/pdpb.PD/Tso" => http::Response::builder()
                            .status(http::StatusCode::OK)
                            .header("content-type", "application/grpc")
                            .header("grpc-status", "12")
                            .body(tonic::body::empty_body())
                            .unwrap(),
                        other => panic!("unexpected PD RPC: {other}"),
                    };
                    Ok(resp)
                })
            }
        }

        #[derive(Clone)]
        struct FakeTikvSafeTs {
            safe_ts: u64,
            calls: Arc<AtomicUsize>,
        }
        impl NamedService for FakeTikvSafeTs {
            const NAME: &'static str = "tikvpb.Tikv";
        }

        struct StoreSafeTsSvc {
            safe_ts: u64,
            calls: Arc<AtomicUsize>,
        }
        impl UnaryService<kvrpcpb::StoreSafeTsRequest> for StoreSafeTsSvc {
            type Response = kvrpcpb::StoreSafeTsResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(&mut self, _: tonic::Request<kvrpcpb::StoreSafeTsRequest>) -> Self::Future {
                self.calls.fetch_add(1, Ordering::SeqCst);
                futures::future::ready(Ok(tonic::Response::new(kvrpcpb::StoreSafeTsResponse {
                    safe_ts: self.safe_ts,
                })))
            }
        }

        impl<B> Service<http::Request<B>> for FakeTikvSafeTs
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
                let svc = StoreSafeTsSvc {
                    safe_ts: self.safe_ts,
                    calls: self.calls.clone(),
                };
                Box::pin(async move {
                    let mut grpc = tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                    let resp = match path.as_str() {
                        "/tikvpb.Tikv/GetStoreSafeTS" => grpc.unary(svc, req).await,
                        other => panic!("unexpected TiKV RPC: {other}"),
                    };
                    Ok(resp)
                })
            }
        }

        async fn spawn_tikv(
            safe_ts: u64,
            calls: Arc<AtomicUsize>,
        ) -> (String, tokio::task::JoinHandle<()>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
            let handle = tokio::spawn(async move {
                let _ = Server::builder()
                    .add_service(FakeTikvSafeTs { safe_ts, calls })
                    .serve_with_incoming(incoming)
                    .await;
            });
            (addr, handle)
        }

        let pd_cluster_ts = 777_000u64 << 18;
        let tikv1_ts = 850_000u64 << 18;
        let tikv2_ts = 800_000u64 << 18;
        let tikv_calls = Arc::new(AtomicUsize::new(0));
        let (tikv1_addr, tikv1_srv) = spawn_tikv(tikv1_ts, tikv_calls.clone()).await;
        let (tikv2_addr, tikv2_srv) = spawn_tikv(tikv2_ts, tikv_calls.clone()).await;

        let pd_http_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pd_http_addr = pd_http_listener.local_addr().unwrap().to_string();
        let pd_http_calls = Arc::new(AtomicUsize::new(0));
        let pd_http_realtime = Arc::new(AtomicBool::new(true));
        let pd_http_srv = tokio::spawn({
            let pd_http_calls = pd_http_calls.clone();
            let pd_http_realtime = pd_http_realtime.clone();
            async move {
                loop {
                    let Ok((mut stream, _)) = pd_http_listener.accept().await else {
                        break;
                    };
                    let pd_http_calls = pd_http_calls.clone();
                    let pd_http_realtime = pd_http_realtime.clone();
                    tokio::spawn(async move {
                        let mut buf = [0u8; 4096];
                        let n = stream.read(&mut buf).await.unwrap_or(0);
                        let req_text = String::from_utf8_lossy(&buf[..n]);
                        let first_line = req_text.lines().next().unwrap_or("");
                        // `try_connect_leader` probes cluster members with gRPC (HTTP/2 preface);
                        // close non-HTTP/1.1 probes cleanly so only PD HTTP API requests are served.
                        if !first_line.starts_with("GET /pd/api/v1/min-resolved-ts") {
                            return;
                        }
                        pd_http_calls.fetch_add(1, Ordering::SeqCst);
                        let body = if pd_http_realtime.load(Ordering::SeqCst) {
                            format!(
                                r#"{{"min_resolved_ts":{pd_cluster_ts},"is_real_time":true,"stores_min_resolved_ts":null}}"#
                            )
                        } else {
                            r#"{"min_resolved_ts":0,"is_real_time":false,"stores_min_resolved_ts":null}"#.to_owned()
                        };
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                    });
                }
            }
        });

        let pd_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pd_grpc_addr = pd_listener.local_addr().unwrap().to_string();
        let pd_incoming = TcpIncoming::from_listener(pd_listener, true, None).unwrap();
        let pd_srv = tokio::spawn({
            let pd_grpc_addr = pd_grpc_addr.clone();
            let pd_http_addr = pd_http_addr.clone();
            async move {
                let _ = Server::builder()
                    .add_service(FakePd {
                        pd_grpc_addr,
                        pd_http_addr,
                        stores: vec![
                            metapb::Store {
                                id: STORE_1_ID,
                                address: tikv1_addr,
                                labels: vec![metapb::StoreLabel {
                                    key: crate::pd::DC_LABEL_KEY.to_owned(),
                                    value: "z1".to_owned(),
                                }],
                                ..Default::default()
                            },
                            metapb::Store {
                                id: STORE_2_ID,
                                address: tikv2_addr,
                                labels: vec![metapb::StoreLabel {
                                    key: crate::pd::DC_LABEL_KEY.to_owned(),
                                    value: "z2".to_owned(),
                                }],
                                ..Default::default()
                            },
                        ],
                    })
                    .serve_with_incoming(pd_incoming)
                    .await;
            }
        });

        let config = Config::default().with_batch(BatchConfig {
            max_batch_size: 0,
            ..Default::default()
        });
        let client = Client::new_with_config(vec![pd_grpc_addr], config)
            .await
            .unwrap();

        // 1. Cluster-level PD min-resolved-ts succeeds: updates global min_safe_ts without
        //    calling TiKV StoreSafeTS or emitting per-store / store="cluster" safets metrics.
        client.update_safe_ts().await.unwrap();
        assert_eq!(client.get_min_safe_ts("global"), pd_cluster_ts);
        assert_eq!(client.get_min_safe_ts(""), pd_cluster_ts);
        assert_eq!(pd_http_calls.load(Ordering::SeqCst), 1);
        assert_eq!(tikv_calls.load(Ordering::SeqCst), 0);

        #[cfg(feature = "client-go-metrics")]
        {
            let has_store_or_cluster_metric = |family_name: &str| {
                prometheus::gather()
                    .into_iter()
                    .filter(|mf| mf.get_name() == family_name)
                    .flat_map(|mf| mf.get_metric().to_vec())
                    .any(|m| {
                        m.get_label().iter().any(|l| {
                            l.get_name() == "store"
                                && matches!(l.get_value(), "41098" | "41099" | "cluster")
                        })
                    })
            };
            assert!(
                !has_store_or_cluster_metric("tidb_tikvclient_safets_update_counter"),
                "cluster PD path must not emit tidb_tikvclient_safets_update_counter"
            );
            assert!(
                !has_store_or_cluster_metric("tidb_tikvclient_min_safets_gap_seconds"),
                "cluster PD path must not emit tidb_tikvclient_min_safets_gap_seconds"
            );
        }

        // 2. When PD reports `is_real_time: false`, fall back to per-store StoreSafeTS gRPC.
        pd_http_realtime.store(false, Ordering::SeqCst);
        client.update_safe_ts().await.unwrap();
        assert_eq!(tikv_calls.load(Ordering::SeqCst), 2);
        assert_eq!(client.get_min_safe_ts("global"), tikv2_ts);
        assert_eq!(client.get_min_safe_ts("z1"), tikv1_ts);
        assert_eq!(client.get_min_safe_ts("z2"), tikv2_ts);

        #[cfg(feature = "client-go-metrics")]
        {
            let has_store_metric = |family_name: &str, store: &str| {
                prometheus::gather()
                    .into_iter()
                    .filter(|mf| mf.get_name() == family_name)
                    .flat_map(|mf| mf.get_metric().to_vec())
                    .any(|m| {
                        m.get_label()
                            .iter()
                            .any(|l| l.get_name() == "store" && l.get_value() == store)
                    })
            };
            assert!(has_store_metric(
                "tidb_tikvclient_safets_update_counter",
                "41098"
            ));
            assert!(has_store_metric(
                "tidb_tikvclient_min_safets_gap_seconds",
                "41098"
            ));
        }

        pd_srv.abort();
        pd_http_srv.abort();
        tikv1_srv.abort();
        tikv2_srv.abort();
    }
}
