// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use log::debug;
use log::info;

use crate::backoff::{DEFAULT_REGION_BACKOFF, DEFAULT_STORE_BACKOFF};
use crate::config::Config;
use crate::pd::PdClient;
use crate::pd::PdRpcClient;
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
use crate::transaction::resolve_locks;
use crate::transaction::KVScanner;
use crate::transaction::ResolveLocksContext;
use crate::transaction::ScanOptions;
use crate::transaction::Snapshot;
use crate::transaction::Transaction;
use crate::transaction::TransactionOptions;
use crate::Backoff;
use crate::BoundRange;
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
        let pd = Arc::new(PdRpcClient::connect(&pd_endpoints, config.clone(), true).await?);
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

    /// Stop any running background store-liveness health-check loops.
    pub fn shutdown_liveness(&self) {
        self.pd.shutdown_liveness();
    }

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

    /// Return the cached low-resolution [`Timestamp`], refreshing from PD only when the cache is
    /// empty or expired (older than `LowResolutionTs::MAX_AGE` = 2s).
    ///
    /// If the cache already holds a non-expired timestamp, this returns it directly without
    /// issuing a PD RPC.
    pub async fn low_resolution_ts_or_refresh(&self) -> Result<Timestamp> {
        low_resolution_ts_or_refresh_with_pd(self.pd.clone()).await
    }

    /// Fetch MVCC debug metadata for `key` (`MvccGetByKey`).
    ///
    /// Encodes `key` for the client's configured keyspace (`KeyMode::Txn`), locates the single
    /// region containing `key`, retries region and gRPC errors within `retry_backoff`, and
    /// returns the raw [`MvccGetByKeyResponse`](crate::proto::kvrpcpb::MvccGetByKeyResponse)
    /// with any non-empty `error` string and `info: None` preserved intact.
    pub async fn mvcc_get_by_key(
        &self,
        key: Vec<u8>,
        retry_backoff: Backoff,
    ) -> Result<crate::proto::kvrpcpb::MvccGetByKeyResponse> {
        mvcc_get_by_key_with_pd(self.pd.clone(), self.keyspace, key, retry_backoff).await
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
        let res: bool = self
            .pd
            .clone()
            .update_safepoint(safepoint.version())
            .await?;
        if !res {
            info!(
                requested_safepoint = safepoint.version();
                "GC safepoint not updated: PD already holds a newer safepoint"
            );
        }
        Ok(res)
    }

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

    let mut live_locks = locks;
    loop {
        let resolved_locks = resolve_locks(
            live_locks.encode_keyspace(keyspace, KeyMode::Txn),
            timestamp.clone(),
            pd.clone(),
            keyspace,
        )
        .await?;
        live_locks = resolved_locks.truncate_keyspace(keyspace);
        if live_locks.is_empty() {
            return Ok(live_locks);
        }

        let t = crate::metrics::BackoffType::RegionMiss;
        match backoff.next_step(t, None) {
            None => return Ok(live_locks),
            Some(step) => {
                let err = crate::Error::ResolveLockError(live_locks);
                backoff.finish_step(t, step, &err).await;
                let crate::Error::ResolveLockError(returned_locks) = err else {
                    unreachable!();
                };
                live_locks = returned_locks;
            }
        }
    }
}

pub(crate) async fn low_resolution_ts_or_refresh_with_pd(
    pd: Arc<impl PdClient>,
) -> Result<Timestamp> {
    crate::transaction::low_resolution_timestamp(pd).await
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
    match plan.execute().await {
        Ok(resp) => Ok(resp),
        Err(crate::Error::MultipleKeyErrors(mut errs))
            if errs.len() == 1 && matches!(errs[0], crate::Error::KvError { .. }) =>
        {
            let Some(crate::Error::KvError { message }) = errs.pop() else {
                unreachable!();
            };
            Ok(crate::proto::kvrpcpb::MvccGetByKeyResponse {
                error: message,
                ..Default::default()
            })
        }
        Err(err) => Err(err),
    }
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
    async fn resolve_locks_preserves_region_miss_curve_on_time_budget() {
        let lock = ProtoLockInfo {
            key: b"k".to_vec(),
            primary_lock: b"pk".to_vec(),
            lock_version: u64::MAX - (1 << 18),
            lock_ttl: 60_000,
            ..Default::default()
        };
        let lock_for_resp = lock.clone();
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        lock_ttl: 60_000,
                        lock_info: Some(lock_for_resp.clone()),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                panic!("unexpected request");
            },
        )));
        let bo = Backoff::time_budget(6).start();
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
        // regionMiss sleeps 2ms + 4ms = 6ms, then stops without returning BackoffExhausted.
        assert_eq!(bo.total_sleep_ms(), 6);
        let records = crate::util::log::test_logger::since(start);
        assert!(records.iter().any(|r| {
            r.level == log::Level::Debug
                && r.message == "retry later"
                && r.kv("type") == Some("regionMiss")
                && r.kv("totalSleep") == Some("2")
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
                        region_error: Some(errorpb::Error {
                            not_leader: Some(errorpb::NotLeader {
                                region_id: 1,
                                leader: Some(crate::proto::metapb::Peer {
                                    id: 9,
                                    store_id: 41,
                                    ..Default::default()
                                }),
                            }),
                            ..Default::default()
                        }),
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
    }

    #[tokio::test]
    async fn mvcc_get_by_key_fails_when_region_retry_backoff_exhausted() {
        use crate::proto::errorpb;

        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                assert!(req.is::<kvrpcpb::MvccGetByKeyRequest>());
                Ok(Box::new(kvrpcpb::MvccGetByKeyResponse {
                    region_error: Some(errorpb::Error {
                        region_not_found: Some(errorpb::RegionNotFound { region_id: 1 }),
                        ..Default::default()
                    }),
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
}
