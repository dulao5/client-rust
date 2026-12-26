// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;
use std::collections::HashSet;
use std::iter;
use std::sync::atomic;
use std::sync::atomic::AtomicU8;
use std::sync::Arc;
use std::time::Instant;

use derive_new::new;
use fail::fail_point;
use futures::prelude::*;
use log::{debug, error, info, trace, warn};
use tokio::time::Duration;

use crate::backoff::Backoff;
use crate::kv::HexRepr;
use crate::pd::PdClient;
use crate::pd::PdRpcClient;
use crate::proto::kvrpcpb;
use crate::proto::pdpb::Timestamp;
use crate::request::Collect;
use crate::request::CollectError;
use crate::request::CollectSingle;
use crate::request::CollectWithShard;
use crate::request::DefaultProcessor;
use crate::request::Dispatch;
use crate::request::EncodeKeyspace;
use crate::request::FirstSend;
use crate::request::KeyMode;
use crate::request::Keyspace;
use crate::request::Merge;
use crate::request::NoTarget;
use crate::request::Plan;
use crate::request::PlanBuilder;
use crate::request::Process;
use crate::request::RegionNeedsPlan;
use crate::request::ReplicaRead;
use crate::request::ResolveLock;
use crate::request::RetryOptions;
use crate::request::RetryableMultiRegion;
use crate::request::Targetted;
use crate::request::TruncateKeyspace;
use crate::timestamp::TimestampExt;
use crate::transaction::buffer::Buffer;
use crate::transaction::lowering::*;
use crate::transaction::LostReplies;
use crate::transaction::ReadLockHints;
use crate::util::log::GoDuration;
use crate::BoundRange;
use crate::Error;
use crate::Key;
use crate::KvPair;
use crate::Result;
use crate::Value;

mod scanner;
pub use scanner::KVScanner;
pub use scanner::PageStatus;
pub use scanner::ScanOptions;
pub use scanner::Scanner;

/// Pre-commit schema-validity checker, matching `client-go`'s `SchemaLeaseChecker`
/// (`txnkv/transaction/2pc.go:2076-2110`).
///
/// Invoked by [`Transaction::commit`]:
/// 1. Before sending prewrite in async-commit / 1PC mode with `current_ts`
///    (`2pc.go:2112-2120`), preventing TiKV from assigning a `commit_ts` under a stale schema.
/// 2. After fetching `commit_ts` and before sending `Commit` on the primary key in 2PC mode
///    (`2pc.go:1933-1938`), including after an async-commit / 1PC fallback to 2PC, and (as an
///    intentional safety improvement documented in `specs/transaction/spec.md` §3 #5) on
///    `CommitTsExpired` retries with a newly fetched `commit_ts`.
///
/// Returning `Err(..)` aborts commit before the commit point without marking the outcome
/// undetermined.
pub type SchemaValidator = Arc<dyn Fn(u64) -> Result<()> + Send + Sync>;

/// An undo-able set of actions on the dataset.
///
/// Create a transaction using a [`TransactionClient`](crate::TransactionClient), then run actions
/// (such as `get`, or `put`) on the transaction. Reads are executed immediately, writes are
/// buffered locally. Once complete, `commit` the transaction. Behind the scenes, the client will
/// perform a two phase commit and return success as soon as the writes are guaranteed to be
/// committed (some finalisation may continue in the background after the return, but no data can be
/// lost).
///
/// TiKV transactions use multi-version concurrency control. All reads logically happen at the start
/// of the transaction (at the start timestamp, `start_ts`). Once a transaction is commited, a
/// its writes atomically become visible to other transactions at (logically) the commit timestamp.
///
/// In other words, a transaction can read data that was committed at `commit_ts` < its `start_ts`,
/// and its writes are readable by transactions with `start_ts` >= its `commit_ts`.
///
/// Mutations are buffered locally and sent to the TiKV cluster at the time of commit.
/// In a pessimistic transaction, all write operations and `xxx_for_update` operations will immediately
/// acquire locks from TiKV. Such a lock blocks other transactions from writing to that key.
/// A lock exists until the transaction is committed or rolled back, or the lock reaches its time to
/// live (TTL).
///
/// For details, the [SIG-Transaction](https://github.com/tikv/sig-transaction)
/// provides materials explaining designs and implementations of TiKV transactions.
///
/// # Examples
///
/// ```rust,no_run
/// # use tikv_client::{Config, TransactionClient};
/// # use futures::prelude::*;
/// # futures::executor::block_on(async {
/// let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
/// let mut txn = client.begin_optimistic().await.unwrap();
/// let foo = txn.get("foo".to_owned()).await.unwrap().unwrap();
/// txn.put("bar".to_owned(), foo).await.unwrap();
/// txn.commit().await.unwrap();
/// # });
/// ```
pub struct Transaction<PdC: PdClient = PdRpcClient> {
    status: Arc<AtomicU8>,
    timestamp: Timestamp,
    buffer: Buffer,
    rpc: Arc<PdC>,
    options: TransactionOptions,
    keyspace: Keyspace,
    is_heartbeat_started: bool,
    /// Set once the transaction enters the commit path (`StartedCommit`), where
    /// prewrite may place 2PC locks. Kept as a dedicated flag because the status
    /// transitions to `StartedRollback` on rollback, losing the fact that commit
    /// had started — which a rollback retry would otherwise need to know.
    prewritten: bool,
    start_instant: Instant,
    /// The snapshot's lock hints (client-go `KVSnapshot.resolvedLocks` / `committedLocks`,
    /// txnsnapshot/snapshot.go:124): shared by its point and batch gets.
    lock_hints: ReadLockHints,
    /// Optional pre-commit schema-validity hook (`client-go` `KVTxn.schemaLeaseChecker`).
    schema_validator: Option<SchemaValidator>,
    /// Optional per-snapshot opt-in runtime stats sink (`client-go` `KVSnapshot.SetRuntimeStats`).
    runtime_stats: Option<Arc<crate::SnapshotRuntimeStats>>,
    /// Optional per-attempt RPC target address observer (`client-go` `interceptor.RPCInterceptor`).
    rpc_target_observer: Option<crate::RpcTargetObserver>,
    /// Optional per-attempt RPC trace observer (`client-go` OpenTracing RPC span +
    /// `buildSpanInfoFromResp` + `batchRecvLoop` receive event).
    rpc_trace_observer: Option<crate::RpcTraceObserver>,
    /// Optional `Context.source_stmt.{connection_id, session_alias}` injected on outbound TiKV RPCs.
    source_stmt: Option<crate::SourceStmtInfo>,
}

impl<PdC: PdClient> Transaction<PdC> {
    // go: client-go unionstore.NewUnionStore L3
    // go: client-go transaction.NewTiKVTxn L2
    pub(crate) fn new(
        timestamp: Timestamp,
        rpc: Arc<PdC>,
        mut options: TransactionOptions,
        keyspace: Keyspace,
    ) -> Transaction<PdC> {
        let timestamp_version = timestamp.version();
        if timestamp_version != u64::MAX {
            if options
                .retry_options
                .region_backoff
                .txn_start_ts()
                .is_none()
            {
                options
                    .retry_options
                    .region_backoff
                    .set_txn_start_ts(timestamp_version);
            }
            if options.retry_options.lock_backoff.txn_start_ts().is_none() {
                options
                    .retry_options
                    .lock_backoff
                    .set_txn_start_ts(timestamp_version);
            }
        }
        let status = if options.read_only {
            TransactionStatus::ReadOnly
        } else {
            TransactionStatus::Active
        };
        let source_stmt = options.source_stmt.clone();
        Transaction {
            status: Arc::new(AtomicU8::new(status as u8)),
            timestamp,
            buffer: Buffer::new(options.is_pessimistic())
                .with_read_cache(timestamp_version != u64::MAX),
            rpc,
            options,
            keyspace,
            is_heartbeat_started: false,
            prewritten: false,
            start_instant: std::time::Instant::now(),
            lock_hints: ReadLockHints::new(timestamp_version),
            schema_validator: None,
            runtime_stats: None,
            rpc_target_observer: None,
            rpc_trace_observer: None,
            source_stmt,
        }
    }

    /// Install a pre-commit schema-validity validator (`client-go` `KVTxn.SetSchemaLeaseChecker`,
    /// `txnkv/transaction/txn.go:317`, `2pc.go:1933-1938, 2091-2120`).
    ///
    /// Called with `current_ts` before prewrite when async commit or 1PC is enabled, and with
    /// `commit_ts` before committing the primary key in normal 2PC (including fallback paths).
    // go: client-go transaction.KVTxn.SetSchemaLeaseChecker L2
    pub fn set_schema_validator(
        &mut self,
        validator: impl Fn(u64) -> Result<()> + Send + Sync + 'static,
    ) {
        self.schema_validator = Some(Arc::new(validator));
    }

    /// Clear any previously installed pre-commit schema-validity validator.
    pub fn clear_schema_validator(&mut self) {
        self.schema_validator = None;
    }

    // go: client-go unionstore.KVUnionStore.Get L2
    // go: client-go transaction.KVTxn.Get L2
    /// Create a new 'get' request
    ///
    /// Once resolved this request will result in the fetching of the value associated with the
    /// given key.
    ///
    /// Retuning `Ok(None)` indicates the key does not exist in TiKV.
    ///
    /// # Examples
    /// ```rust,no_run
    /// # use tikv_client::{Value, Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// let key = "TiKV".to_owned();
    /// let result: Option<Value> = txn.get(key).await.unwrap();
    /// # });
    /// ```
    pub async fn get(&mut self, key: impl Into<Key>) -> Result<Option<Value>> {
        trace!("invoking transactional get request");
        self.check_allow_operation().await?;
        let timestamp = self.timestamp.clone();
        let rpc = self.rpc.clone();
        let key = key.into().encode_keyspace(self.keyspace, KeyMode::Txn);
        // One budget for this read (client-go `NewBackofferWithVars(.., getMaxBackoff, ..)`,
        // snapshot.go:750).
        let retry_options = self.options.retry_options.for_read();
        let keyspace = self.keyspace;
        let hints = self.lock_hints.clone();
        let read_timeout = self.options.read_timeout;
        let read_ctx = OwnedReadContext::from_options(&self.options);
        let runtime_stats = self.runtime_stats.clone();
        let rpc_target_observer = self.rpc_target_observer.clone();
        let rpc_trace_observer = self.rpc_trace_observer.clone();
        let source_stmt = self.source_stmt.clone();

        // client-go `KVSnapshot.get` (txnsnapshot/snapshot.go:786): ForRead through the
        // snapshot's `ClientHelper`.
        self.buffer
            .get_or_else(key, |key| {
                execute_point_get(
                    rpc,
                    keyspace,
                    timestamp,
                    key,
                    retry_options,
                    hints,
                    read_timeout,
                    read_ctx,
                    runtime_stats,
                    rpc_target_observer,
                    rpc_trace_observer,
                    source_stmt,
                )
            })
            .await
    }

    /// Create a `get for update` request.
    ///
    /// The request reads and "locks" a key. It is similar to `SELECT ... FOR
    /// UPDATE` in TiDB, and has different behavior in optimistic and
    /// pessimistic transactions.
    ///
    /// # Optimistic transaction
    ///
    /// It reads at the "start timestamp" and caches the value, just like normal
    /// get requests. The lock is written in prewrite and commit, so it cannot
    /// prevent concurrent transactions from writing the same key, but can only
    /// prevent itself from committing.
    ///
    /// # Pessimistic transaction
    ///
    /// It reads at the "current timestamp" and thus does not cache the value.
    /// So following read requests won't be affected by the `get_for_udpate`.
    /// A lock will be acquired immediately with this request, which prevents
    /// concurrent transactions from mutating the keys.
    ///
    /// The "current timestamp" (also called `for_update_ts` of the request) is fetched from PD.
    ///
    /// Note: The behavior of this command under pessimistic transaction does not follow snapshot.
    /// It reads the latest value (using current timestamp), and the value is not cached in the
    /// local buffer. So normal `get`-like commands after `get_for_update` will not be influenced,
    /// they still read values at the transaction's `start_ts`.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Value, Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_pessimistic().await.unwrap();
    /// let key = "TiKV".to_owned();
    /// let result: Value = txn.get_for_update(key).await.unwrap().unwrap();
    /// // now the key "TiKV" is locked, other transactions cannot modify it
    /// // Finish the transaction...
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn get_for_update(&mut self, key: impl Into<Key>) -> Result<Option<Value>> {
        debug!("invoking transactional get_for_update request");
        self.check_allow_operation().await?;
        if !self.is_pessimistic() {
            let key = key.into();
            self.lock_keys(iter::once(key.clone())).await?;
            self.get(key).await
        } else {
            let key = key.into().encode_keyspace(self.keyspace, KeyMode::Txn);
            let mut pairs = self.pessimistic_lock(iter::once(key), true).await?;
            debug_assert!(pairs.len() <= 1);
            match pairs.pop() {
                Some(pair) => Ok(Some(pair.1)),
                None => Ok(None),
            }
        }
    }

    /// Check whether a key exists.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Value, Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_pessimistic().await.unwrap();
    /// let exists = txn.key_exists("k1".to_owned()).await.unwrap();
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn key_exists(&mut self, key: impl Into<Key>) -> Result<bool> {
        debug!("invoking transactional key_exists request");
        Ok(self.get(key).await?.is_some())
    }

    // go: client-go transaction.KVTxn.BatchGet L2
    // go: client-go txnsnapshot.KVSnapshot.BatchGetWithTier L3
    /// Create a new 'batch get' request.
    ///
    /// Once resolved this request will result in the fetching of the values associated with the
    /// given keys.
    ///
    /// Non-existent entries will not appear in the result. The order of the keys is not retained in
    /// the result.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Key, Value, Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # use std::collections::HashMap;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// let keys = vec!["TiKV".to_owned(), "TiDB".to_owned()];
    /// let result: HashMap<Key, Value> = txn
    ///     .batch_get(keys)
    ///     .await
    ///     .unwrap()
    ///     .map(|pair| (pair.0, pair.1))
    ///     .collect();
    /// // Finish the transaction...
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn batch_get(
        &mut self,
        keys: impl IntoIterator<Item = impl Into<Key>>,
    ) -> Result<impl Iterator<Item = KvPair>> {
        debug!("invoking transactional batch_get request");
        self.check_allow_operation().await?;
        let timestamp = self.timestamp.clone();
        let rpc = self.rpc.clone();
        let keyspace = self.keyspace;
        // go: client-go apicodec.codecV2.encodeKeys L2
        let keys = keys
            .into_iter()
            .map(move |k| k.into().encode_keyspace(keyspace, KeyMode::Txn));
        // client-go `batchGetMaxBackoff` (snapshot.go:183); regions are forked from it.
        let mut retry_options = self.options.retry_options.for_read();
        let hints = self.lock_hints.clone();
        let read_timeout = self.options.read_timeout;
        let read_ctx = OwnedReadContext::from_options(&self.options);
        let runtime_stats = self.runtime_stats.clone();
        if runtime_stats.is_some() {
            retry_options.region_backoff = retry_options
                .region_backoff
                .with_snapshot_runtime_stats(runtime_stats.clone());
            retry_options.lock_backoff = retry_options
                .lock_backoff
                .with_snapshot_runtime_stats(runtime_stats.clone());
        }
        let rpc_target_observer = self.rpc_target_observer.clone();
        let rpc_trace_observer = self.rpc_trace_observer.clone();
        let source_stmt = self.source_stmt.clone();

        // client-go `KVSnapshot.batchGetSingleRegion` (txnsnapshot/snapshot.go:591): ForRead
        // through the snapshot's `ClientHelper`.
        // go: client-go transaction.NewBufferBatchGetter L3
        self.buffer
            .batch_get_or_else(keys, move |keys| {
                BatchGet {
                    rpc,
                    keyspace,
                    timestamp,
                    retry_options,
                    hints,
                    read_timeout,
                    read_ctx,
                    runtime_stats,
                    rpc_target_observer,
                    rpc_trace_observer,
                    source_stmt,
                }
                .execute(keys.collect())
            })
            .await
            .map(move |pairs| pairs.map(move |pair| pair.truncate_keyspace(keyspace)))
    }

    /// Create a new 'batch get for update' request.
    ///
    /// Similar to [`get_for_update`](Transaction::get_for_update), but it works
    /// for a batch of keys.
    ///
    /// Non-existent entries will not appear in the result. The order of the
    /// keys is not retained in the result.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Key, Value, Config, TransactionClient, KvPair};
    /// # use futures::prelude::*;
    /// # use std::collections::HashMap;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_pessimistic().await.unwrap();
    /// let keys = vec!["foo".to_owned(), "bar".to_owned()];
    /// let result: Vec<KvPair> = txn
    ///     .batch_get_for_update(keys)
    ///     .await
    ///     .unwrap();
    /// // now "foo" and "bar" are both locked
    /// // Finish the transaction...
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn batch_get_for_update(
        &mut self,
        keys: impl IntoIterator<Item = impl Into<Key>>,
    ) -> Result<Vec<KvPair>> {
        debug!("invoking transactional batch_get_for_update request");
        self.check_allow_operation().await?;
        if !self.is_pessimistic() {
            let keys: Vec<Key> = keys.into_iter().map(|k| k.into()).collect();
            self.lock_keys(keys.clone()).await?;
            Ok(self.batch_get(keys).await?.collect())
        } else {
            let keyspace = self.keyspace;
            let keys = keys
                .into_iter()
                .map(move |k| k.into().encode_keyspace(keyspace, KeyMode::Txn));
            let pairs = self
                .pessimistic_lock(keys, true)
                .await?
                .truncate_keyspace(keyspace);
            Ok(pairs)
        }
    }

    /// Create a new 'scan' request.
    ///
    /// Once resolved this request will result in a `Vec` of all key-value pairs that lie in the
    /// specified range.
    ///
    /// If the number of eligible key-value pairs are greater than `limit`,
    /// only the first `limit` pairs are returned, ordered by key.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Key, KvPair, Value, Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # use std::collections::HashMap;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// let key1: Key = b"foo".to_vec().into();
    /// let key2: Key = b"bar".to_vec().into();
    /// let result: Vec<KvPair> = txn
    ///     .scan(key1..key2, 10)
    ///     .await
    ///     .unwrap()
    ///     .collect();
    /// // Finish the transaction...
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn scan(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = KvPair>> {
        debug!("invoking transactional scan request");
        self.scan_inner(range, limit, false, false).await
    }

    /// Create a new 'scan' request that only returns the keys.
    ///
    /// Once resolved this request will result in a `Vec` of keys that lies in the specified range.
    ///
    /// If the number of eligible keys are greater than `limit`,
    /// only the first `limit` keys are returned, ordered by key.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Key, KvPair, Value, Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # use std::collections::HashMap;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// let key1: Key = b"foo".to_vec().into();
    /// let key2: Key = b"bar".to_vec().into();
    /// let result: Vec<Key> = txn
    ///     .scan_keys(key1..key2, 10)
    ///     .await
    ///     .unwrap()
    ///     .collect();
    /// // Finish the transaction...
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn scan_keys(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = Key>> {
        debug!("invoking transactional scan_keys request");
        Ok(self
            .scan_inner(range, limit, true, false)
            .await?
            .map(KvPair::into_key))
    }

    // go: client-go unionstore.KVUnionStore.IterReverse L3
    // go: client-go transaction.KVTxn.IterReverse L3
    /// Create a 'scan_reverse' request.
    ///
    /// Similar to [`scan`](Transaction::scan), but scans in the reverse direction.
    pub async fn scan_reverse(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = KvPair>> {
        debug!("invoking transactional scan_reverse request");
        self.scan_inner(range, limit, false, true).await
    }

    /// Create a 'scan_keys_reverse' request.
    ///
    /// Similar to [`scan`](Transaction::scan_keys), but scans in the reverse direction.
    pub async fn scan_keys_reverse(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = Key>> {
        debug!("invoking transactional scan_keys_reverse request");
        Ok(self
            .scan_inner(range, limit, true, true)
            .await?
            .map(KvPair::into_key))
    }

    /// A [`CopSender`](crate::CopSender) reading at the transaction's timestamp, inheriting its
    /// configured [`ReplicaRead`] policy.
    pub fn cop_sender(&self) -> Result<super::CopSender<PdC>> {
        Ok(
            super::CopSender::new(self.rpc.clone(), self.keyspace, self.timestamp.clone())?
                .with_replica_read(self.options.replica_read.clone())
                .with_rpc_target_observer(self.rpc_target_observer.clone())
                .with_rpc_trace_observer(self.rpc_trace_observer.clone())
                .with_source_stmt(self.source_stmt.clone()),
        )
    }

    /// Create an owned streaming scanner over `range` with `options`.
    ///
    /// Owned scanners snapshot the transaction's status at creation and are intended for read-only
    /// snapshots: an owned scanner created from an active writable transaction will not
    /// automatically reject reads after the parent commits or rolls back.
    pub(crate) fn owned_scanner(&self, range: BoundRange, options: ScanOptions) -> KVScanner<PdC> {
        KVScanner::from_transaction(self, range, options)
    }

    // go: client-go transaction.KVTxn.Set L2
    /// Sets the value associated with the given key.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Key, Value, Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// let key = "foo".to_owned();
    /// let val = "FOO".to_owned();
    /// txn.put(key, val);
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn put(&mut self, key: impl Into<Key>, value: impl Into<Value>) -> Result<()> {
        trace!("invoking transactional put request");
        self.check_allow_operation().await?;
        let key = key.into().encode_keyspace(self.keyspace, KeyMode::Txn);
        if self.is_pessimistic() {
            self.pessimistic_lock(iter::once(key.clone()), false)
                .await?;
        }
        self.buffer.put(key, value.into());
        Ok(())
    }

    /// Inserts the value associated with the given key.
    ///
    /// Similar to [`put'], but it has an additional constraint that the key should not exist
    /// before this operation.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Key, Value, Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// let key = "foo".to_owned();
    /// let val = "FOO".to_owned();
    /// txn.insert(key, val);
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn insert(&mut self, key: impl Into<Key>, value: impl Into<Value>) -> Result<()> {
        debug!("invoking transactional insert request");
        self.check_allow_operation().await?;
        let key = key.into().encode_keyspace(self.keyspace, KeyMode::Txn);
        if self.buffer.get(&key).is_some() {
            return Err(Error::DuplicateKeyInsertion);
        }
        if self.is_pessimistic() {
            self.pessimistic_lock(
                iter::once((key.clone(), kvrpcpb::Assertion::NotExist)),
                false,
            )
            .await?;
        }
        self.buffer.insert(key, value.into());
        Ok(())
    }

    // go: client-go transaction.KVTxn.Delete L2
    /// Deletes the given key and its value from the database.
    ///
    /// Deleting a non-existent key will not result in an error.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Key, Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// let key = "foo".to_owned();
    /// txn.delete(key);
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn delete(&mut self, key: impl Into<Key>) -> Result<()> {
        debug!("invoking transactional delete request");
        self.check_allow_operation().await?;
        let key = key.into().encode_keyspace(self.keyspace, KeyMode::Txn);
        if self.is_pessimistic() {
            self.pessimistic_lock(iter::once(key.clone()), false)
                .await?;
        }
        self.buffer.delete(key);
        Ok(())
    }

    /// Batch mutate the database.
    ///
    /// Only `Put` and `Delete` are supported.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Key, Config, TransactionClient, transaction::Mutation};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// let mutations = vec![
    ///     Mutation::Delete("k0".to_owned().into()),
    ///     Mutation::Put("k1".to_owned().into(), b"v1".to_vec()),
    /// ];
    /// txn.batch_mutate(mutations).await.unwrap();
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn batch_mutate(
        &mut self,
        mutations: impl IntoIterator<Item = Mutation>,
    ) -> Result<()> {
        debug!("invoking transactional batch mutate request");
        self.check_allow_operation().await?;
        let mutations: Vec<Mutation> = mutations
            .into_iter()
            .map(|mutation| mutation.encode_keyspace(self.keyspace, KeyMode::Txn))
            .collect();
        if self.is_pessimistic() {
            self.pessimistic_lock(mutations.iter().map(|m| m.key().clone()), false)
                .await?;
            for m in mutations {
                self.buffer.mutate(m);
            }
        } else {
            for m in mutations.into_iter() {
                self.buffer.mutate(m);
            }
        }
        Ok(())
    }

    // go: client-go transaction.KVTxn.LockKeys L2
    /// Lock the given keys without mutating their values.
    ///
    /// In optimistic mode, write conflicts are not checked until commit.
    /// So use this command to indicate that
    /// "I do not want to commit if the value associated with this key has been modified".
    /// It's useful to avoid the *write skew* anomaly.
    ///
    /// In pessimistic mode, it is similar to [`batch_get_for_update`](Transaction::batch_get_for_update),
    /// except that it does not read values.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// txn.lock_keys(vec!["TiKV".to_owned(), "Rust".to_owned()]);
    /// // ... Do some actions.
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn lock_keys(
        &mut self,
        keys: impl IntoIterator<Item = impl Into<Key>>,
    ) -> Result<()> {
        debug!("invoking transactional lock_keys request");
        self.check_allow_operation().await?;
        let keyspace = self.keyspace;
        let keys = keys
            .into_iter()
            .map(move |k| k.into().encode_keyspace(keyspace, KeyMode::Txn));
        match self.options.kind {
            TransactionKind::Optimistic => {
                for key in keys {
                    self.buffer.lock(key);
                }
            }
            TransactionKind::Pessimistic(_) => {
                self.pessimistic_lock(keys, false).await?;
            }
        }
        Ok(())
    }

    // go: client-go transaction.KVTxn.Commit L2
    /// Commits the actions of the transaction. On success, we return the commit timestamp (or
    /// `None` if there was nothing to commit).
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, Timestamp, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// // ... Do some actions.
    /// let result: Timestamp = txn.commit().await.unwrap().unwrap();
    /// # });
    /// ```
    pub async fn commit(&mut self) -> Result<Option<Timestamp>> {
        debug!(start_ts = self.timestamp.version(); "committing transaction");
        if !self.transit_status(
            |status| {
                matches!(
                    status,
                    TransactionStatus::StartedCommit | TransactionStatus::Active
                )
            },
            TransactionStatus::StartedCommit,
        ) {
            return Err(Error::OperationAfterCommitError);
        }
        // Record that the commit path has been entered; prewrite may place 2PC
        // locks. A later rollback needs this even after the status has moved on
        // to `StartedRollback` (see `rollback`).
        self.prewritten = true;

        let primary_key = self.buffer.get_primary_key();
        let mutations = self.buffer.to_proto_mutations();
        if mutations.is_empty() {
            assert!(primary_key.is_none());
            self.set_status(TransactionStatus::Committed);
            return Ok(None);
        }

        if primary_key.is_some() {
            self.start_auto_heartbeat().await;
        }

        let res = Committer::new(
            primary_key,
            mutations,
            self.timestamp.clone(),
            self.rpc.clone(),
            self.options.clone(),
            self.keyspace,
            self.buffer.get_write_size() as u64,
            self.start_instant,
            self.schema_validator.clone(),
            self.rpc_target_observer.clone(),
            self.rpc_trace_observer.clone(),
            self.source_stmt.clone(),
        )
        .commit()
        .await;

        if let Ok(commit_ts) = &res {
            self.set_status(TransactionStatus::Committed);
            debug!(
                start_ts = self.timestamp.version(),
                commit_ts:? = commit_ts.as_ref().map(|ts| ts.version()),
                elapsed:% = GoDuration(self.start_instant.elapsed());
                "transaction committed"
            );
        }
        res
    }

    // go: client-go transaction.KVTxn.Rollback L2
    /// Rollback the transaction.
    ///
    /// If it succeeds, all mutations made by this transaction will be discarded.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, Timestamp, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// // ... Do some actions.
    /// txn.rollback().await.unwrap();
    /// # });
    /// ```
    pub async fn rollback(&mut self) -> Result<()> {
        debug!(start_ts = self.timestamp.version(); "rolling back transaction");
        // A transaction that already started committing may have placed prewrite
        // (2PC) locks; use the persisted flag so the committer rolls those back
        // with `BatchRollback` rather than `PessimisticRollback` (which cannot
        // clear them). Reading it from the status would be wrong on a rollback
        // retry: the status is already `StartedRollback` by then, so the fact
        // that commit had started would be lost.
        let prewritten = self.prewritten;
        if !self.transit_status(
            |status| {
                matches!(
                    status,
                    TransactionStatus::StartedRollback
                        | TransactionStatus::Active
                        | TransactionStatus::StartedCommit
                )
            },
            TransactionStatus::StartedRollback,
        ) {
            return Err(Error::OperationAfterCommitError);
        }

        let primary_key = self.buffer.get_primary_key();
        // Only keys that may hold a TiKV lock need rollback (`client-go` `txn.go:969-980`);
        // exclude `CheckNotExist` and read-cache entries.
        let mutations: Vec<kvrpcpb::Mutation> = self
            .buffer
            .locked_keys()
            .into_iter()
            .map(|key| {
                let mut m = kvrpcpb::Mutation::default();
                m.key = key.into();
                m
            })
            .collect();
        let res = Committer::new(
            primary_key,
            mutations,
            self.timestamp.clone(),
            self.rpc.clone(),
            self.options.clone(),
            self.keyspace,
            self.buffer.get_write_size() as u64,
            self.start_instant,
            None,
            self.rpc_target_observer.clone(),
            self.rpc_trace_observer.clone(),
            // Go `KVTxn.Rollback` uses `context.Background()` (`txn.go:957`), so `injectTraceClient`
            // never attaches `Context.source_stmt` on explicit rollback RPCs.
            None,
        )
        .rollback(prewritten)
        .await;

        if res.is_ok() {
            self.set_status(TransactionStatus::Rolledback);
            debug!(start_ts = self.timestamp.version(); "transaction rolled back");
        }
        res
    }

    // go: client-go transaction.KVTxn.StartTS L1
    /// Get the start timestamp of this transaction.
    pub fn start_timestamp(&self) -> Timestamp {
        self.timestamp.clone()
    }

    /// Set the replica-read routing policy for subsequent read operations on this transaction.
    ///
    /// Mirrors client-go `KVSnapshot.SetReplicaRead` (`txnsnapshot/snapshot.go:977-981`).
    /// Writes, pessimistic locks, and lock-resolution RPCs always continue to use leader reads.
    pub fn set_replica_read(&mut self, replica_read: ReplicaRead) {
        self.options.replica_read = replica_read;
    }

    /// Return the currently configured replica-read routing policy.
    pub fn replica_read(&self) -> &ReplicaRead {
        &self.options.replica_read
    }

    // go: client-go txnsnapshot.KVSnapshot.SetIsStalenessReadOnly L2
    /// See [`Snapshot::set_stale_read`](crate::Snapshot::set_stale_read).
    pub(crate) fn set_stale_read(&mut self, stale_read: bool) {
        self.options.stale_read = stale_read;
    }

    pub(crate) fn is_stale_read(&self) -> bool {
        self.options.stale_read
    }

    // go: client-go txnsnapshot.KVSnapshot.SetRuntimeStats L2
    /// Attach or clear an opt-in per-snapshot [`SnapshotRuntimeStats`](crate::SnapshotRuntimeStats)
    /// sink for subsequent `get` and `batch_get` operations (`client-go`
    /// `KVSnapshot.SetRuntimeStats`, `txnkv/txnsnapshot/snapshot.go:938-946`).
    pub fn set_runtime_stats(&mut self, stats: Option<Arc<crate::SnapshotRuntimeStats>>) {
        self.runtime_stats = stats;
    }

    /// Return the currently attached [`SnapshotRuntimeStats`](crate::SnapshotRuntimeStats), if any.
    pub fn runtime_stats(&self) -> Option<&Arc<crate::SnapshotRuntimeStats>> {
        self.runtime_stats.as_ref()
    }

    /// Attach or clear an opt-in per-attempt [`RpcTargetObserver`](crate::RpcTargetObserver)
    /// invoked with the target TiKV store address immediately before each RPC attempt
    /// (`client-go` `KVTxn.SetRPCInterceptor` / `KVSnapshot.SetRPCInterceptor`).
    pub fn set_rpc_target_observer(&mut self, observer: Option<crate::RpcTargetObserver>) {
        self.rpc_target_observer = observer;
    }

    /// Return the currently attached [`RpcTargetObserver`](crate::RpcTargetObserver), if any.
    pub fn rpc_target_observer(&self) -> Option<&crate::RpcTargetObserver> {
        self.rpc_target_observer.as_ref()
    }

    /// Attach or clear an opt-in per-attempt [`RpcTraceObserver`](crate::RpcTraceObserver)
    /// invoked with [`RpcTraceEvent`](crate::RpcTraceEvent) after each RPC attempt completes.
    pub fn set_rpc_trace_observer(&mut self, observer: Option<crate::RpcTraceObserver>) {
        self.rpc_trace_observer = observer;
    }

    /// Return the currently attached [`RpcTraceObserver`](crate::RpcTraceObserver), if any.
    pub fn rpc_trace_observer(&self) -> Option<&crate::RpcTraceObserver> {
        self.rpc_trace_observer.as_ref()
    }

    /// Attach or clear optional [`SourceStmtInfo`](crate::SourceStmtInfo) injected into
    /// `kvrpcpb::Context.source_stmt.{connection_id, session_alias}` on outbound TiKV RPCs.
    pub fn set_source_stmt(&mut self, info: Option<crate::SourceStmtInfo>) {
        self.source_stmt = info;
    }

    /// Return the currently attached [`SourceStmtInfo`](crate::SourceStmtInfo), if any.
    pub fn source_stmt(&self) -> Option<&crate::SourceStmtInfo> {
        self.source_stmt.as_ref()
    }

    // go: client-go transaction.sendTxnHeartBeat L3
    /// Send a heart beat message to keep the transaction alive on the server and update its TTL.
    ///
    /// Returns the TTL set on the transaction's locks by TiKV.
    #[doc(hidden)]
    pub async fn send_heart_beat(&mut self) -> Result<u64> {
        debug!(start_ts = self.timestamp.version(); "sending heartbeat");
        self.check_allow_operation().await?;
        let primary_key = match self.buffer.get_primary_key() {
            Some(k) => k,
            None => return Err(Error::NoPrimaryKey),
        };
        let request = new_heart_beat_request(
            self.timestamp.clone(),
            primary_key,
            self.start_instant.elapsed().as_millis() as u64 + MAX_TTL,
        );
        // client-go `ttlManager.keepAlive` uses `context.Background()` (`2pc.go:1300`) — never intercepted.
        let plan = PlanBuilder::new(self.rpc.clone(), self.keyspace, request)
            .resolve_lock(
                self.timestamp.clone(),
                self.options.retry_options.lock_backoff.clone(),
                self.keyspace,
            )
            .retry_multi_region(self.options.retry_options.region_backoff.clone())
            .extract_error()
            .merge(CollectSingle)
            .post_process_default()
            .plan();
        plan.execute().await
    }

    async fn scan_inner(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
        key_only: bool,
        reverse: bool,
    ) -> Result<impl Iterator<Item = KvPair>> {
        self.check_allow_operation().await?;
        let timestamp = self.timestamp.clone();
        let rpc = self.rpc.clone();
        let retry_options = self.options.retry_options.for_read();
        let keyspace = self.keyspace;
        let read_ctx = OwnedReadContext::from_options(&self.options);
        let rpc_target_observer = self.rpc_target_observer.clone();
        let rpc_trace_observer = self.rpc_trace_observer.clone();
        let source_stmt = self.source_stmt.clone();
        let range = range.into().encode_keyspace(self.keyspace, KeyMode::Txn);

        self.buffer
            .scan_and_fetch(
                range,
                limit,
                !key_only,
                reverse,
                move |new_range, new_limit| async move {
                    let mut request = new_scan_request(
                        new_range,
                        timestamp.clone(),
                        new_limit,
                        key_only,
                        reverse,
                    );
                    apply_read_context(&read_ctx, &mut request.context);
                    let plan = PlanBuilder::new(rpc, keyspace, request)
                        .replica_read(read_ctx.replica_read.clone())
                        .rpc_target_observer(rpc_target_observer)
                        .rpc_trace_observer(rpc_trace_observer)
                        .source_stmt(source_stmt)
                        .resolve_lock(timestamp, retry_options.lock_backoff, keyspace)
                        .lock_region_backoff(retry_options.region_backoff.clone())
                        .retry_multi_region(retry_options.region_backoff)
                        .merge(Collect)
                        .plan();
                    plan.execute().await.map(|r| r.into_iter().collect())
                },
            )
            .await
            .map(move |pairs| pairs.map(move |pair| pair.truncate_keyspace(keyspace)))
    }

    // go: client-go transaction.KVTxn.lockKeys L2
    // go: client-go transaction.actionPessimisticLock.handleSingleBatch L2
    // go: client-go transaction.twoPhaseCommitter.pessimisticLockMutations L2
    /// Pessimistically lock the keys, and optionally retrieve corresponding values.
    /// If a key does not exist, the corresponding pair will not appear in the result.
    ///
    /// Once resolved it acquires locks on the keys in TiKV.
    /// A lock prevents other transactions from mutating the entry until it is released.
    ///
    /// # Panics
    ///
    /// Only valid for pessimistic transactions, panics if called on an optimistic transaction.
    async fn pessimistic_lock(
        &mut self,
        keys: impl IntoIterator<Item = impl PessimisticLock>,
        need_value: bool,
    ) -> Result<Vec<KvPair>> {
        assert!(
            matches!(self.options.kind, TransactionKind::Pessimistic(_)),
            "`pessimistic_lock` is only valid to use with pessimistic transactions"
        );

        let unique_keys = deduplicate_lock_keys(keys);
        if unique_keys.is_empty() {
            return Ok(vec![]);
        }

        // Filter keys already locked in this transaction's buffer when no value/assertion fetch
        // is required (`client-go` `KVTxn.lockKeys`, `txn.go:1395-1447`). For keys already locked
        // that still need values or assertions, track `newly_locking` separately so a partial
        // failure never rolls back pre-existing valid locks.
        let mut to_send: Vec<(Key, kvrpcpb::Assertion)> = Vec::with_capacity(unique_keys.len());
        let mut newly_locking: Vec<Key> = Vec::with_capacity(unique_keys.len());
        for (key, assertion) in unique_keys {
            if !self.buffer.is_locked(&key) {
                newly_locking.push(key.clone());
                to_send.push((key, assertion));
            } else if need_value || assertion != kvrpcpb::Assertion::None {
                to_send.push((key, assertion));
            }
        }
        if to_send.is_empty() {
            return Ok(vec![]);
        }

        debug!(
            start_ts = self.timestamp.version(),
            keys = to_send.len(),
            newly_locking = newly_locking.len(),
            need_value = need_value;
            "acquiring pessimistic lock"
        );

        let has_existing_primary = self.buffer.get_primary_key().is_some();
        // `client-go` `txn.go:1532`: `isFirstLock` is strictly single-key so multi-key requests
        // (which may split across 16 KiB chunks or regions) never bypass TiKV deadlock detection.
        let is_first_lock = !has_existing_primary && to_send.len() == 1;
        let first_key = to_send[0].0.clone();
        // we do not set the primary key here, because pessimistic lock request
        // can fail, in which case the keys may not be part of the transaction.
        // go: client-go transaction.KVTxn.selectPrimaryForPessimisticLock L2
        let primary_lock = self
            .buffer
            .get_primary_key()
            .unwrap_or_else(|| first_key.clone());
        let for_update_ts = self.rpc.clone().get_timestamp().await?;
        let lock_ttl = self.start_instant.elapsed().as_millis() as u64 + MAX_TTL;

        // Primary-first locking (`client-go` `2pc.go:1029, 2177-2228`): when this transaction has
        // not yet locked its primary key and `to_send` has multiple keys, execute ONLY the single
        // `<= TXN_COMMIT_BATCH_SIZE` (`16 KiB`) chunk containing `primary_lock` synchronously
        // first, and send any overflow keys in `primary_region` or other regions in the second
        // wave so non-primary chunks cannot race ahead of `primary_lock`.
        let (primary_batch, secondary_batch) = if !has_existing_primary && to_send.len() > 1 {
            let encoded_primary = primary_lock
                .clone()
                .encode_keyspace(self.keyspace, KeyMode::Txn);
            match self.rpc.region_for_key(&encoded_primary).await {
                Ok(primary_region) => {
                    let (in_primary, mut in_secondary): (Vec<_>, Vec<_>) =
                        to_send.into_iter().partition(|(k, _)| {
                            let encoded = k.clone().encode_keyspace(self.keyspace, KeyMode::Txn);
                            primary_region.contains(&encoded)
                        });
                    if in_primary.is_empty() {
                        let mut rest = in_secondary;
                        let first = rest.remove(0);
                        (vec![first], rest)
                    } else {
                        let mut primary_chunk = Vec::new();
                        let mut chunk_size: u64 = 0;
                        let mut rest_in_primary = Vec::new();
                        for entry in in_primary {
                            if entry.0 == primary_lock {
                                chunk_size += entry
                                    .0
                                    .clone()
                                    .encode_keyspace(self.keyspace, KeyMode::Txn)
                                    .len() as u64;
                                primary_chunk.push(entry);
                            } else {
                                rest_in_primary.push(entry);
                            }
                        }
                        for entry in rest_in_primary {
                            let item_size = entry
                                .0
                                .clone()
                                .encode_keyspace(self.keyspace, KeyMode::Txn)
                                .len() as u64;
                            if chunk_size + item_size < TXN_COMMIT_BATCH_SIZE
                                || primary_chunk.is_empty()
                            {
                                chunk_size += item_size;
                                primary_chunk.push(entry);
                            } else {
                                in_secondary.push(entry);
                            }
                        }
                        (primary_chunk, in_secondary)
                    }
                }
                Err(_) => {
                    let mut rest = to_send;
                    let first = rest.remove(0);
                    (vec![first], rest)
                }
            }
        } else {
            (to_send, Vec::new())
        };

        let newly_set: HashSet<Key> = newly_locking.iter().cloned().collect();
        let primary_result = self
            .execute_pessimistic_lock_batch(
                primary_batch.clone(),
                primary_lock.clone(),
                lock_ttl,
                for_update_ts.clone(),
                need_value,
                is_first_lock,
            )
            .await;

        let pairs = match primary_result {
            Err(err) => {
                let inner = unwrap_pessimistic_lock_error(err);
                let primary_newly: Vec<Key> = primary_batch
                    .into_iter()
                    .map(|(k, _)| k)
                    .filter(|k| newly_set.contains(k))
                    .collect();
                if !primary_newly.is_empty()
                    && (primary_newly.len() > 1 || !is_definite_lock_rejection(&inner))
                {
                    if let Err(rb_err) = self
                        .pessimistic_lock_rollback(
                            primary_newly.into_iter(),
                            self.timestamp.clone(),
                            for_update_ts,
                        )
                        .await
                    {
                        warn!(
                            start_ts = self.timestamp.version(),
                            error:% = rb_err;
                            "pessimistic lock cleanup rollback failed"
                        );
                    }
                }
                return Err(inner);
            }
            Ok(mut primary_pairs) => {
                if !secondary_batch.is_empty() {
                    match self
                        .execute_pessimistic_lock_batch(
                            secondary_batch,
                            primary_lock,
                            lock_ttl,
                            for_update_ts.clone(),
                            need_value,
                            false,
                        )
                        .await
                    {
                        Ok(secondary_pairs) => {
                            primary_pairs.extend(secondary_pairs);
                            primary_pairs
                        }
                        Err(err) => {
                            let inner = unwrap_pessimistic_lock_error(err);
                            if !newly_locking.is_empty() {
                                if let Err(rb_err) = self
                                    .pessimistic_lock_rollback(
                                        newly_locking.into_iter(),
                                        self.timestamp.clone(),
                                        for_update_ts,
                                    )
                                    .await
                                {
                                    warn!(
                                        start_ts = self.timestamp.version(),
                                        error:% = rb_err;
                                        "pessimistic lock cleanup rollback failed"
                                    );
                                }
                            }
                            return Err(inner);
                        }
                    }
                } else {
                    primary_pairs
                }
            }
        };

        // Advance `for_update_ts` and record locked keys only after locks are acquired.
        self.options.push_for_update_ts(for_update_ts);
        // primary key will be set here if needed
        // go: client-go transaction.KVTxn.resetPrimary L2
        self.buffer.primary_key_or(&first_key);

        self.start_auto_heartbeat().await;

        for key in newly_locking {
            self.buffer.lock(key);
        }

        Ok(pairs)
    }

    async fn execute_pessimistic_lock_batch(
        &self,
        keys: Vec<(Key, kvrpcpb::Assertion)>,
        primary_lock: Key,
        lock_ttl: u64,
        for_update_ts: Timestamp,
        need_value: bool,
        is_first_lock: bool,
    ) -> Result<Vec<KvPair>> {
        let mut request = new_pessimistic_lock_request(
            keys.into_iter(),
            primary_lock,
            self.timestamp.clone(),
            lock_ttl,
            for_update_ts,
            need_value,
        );
        request.is_first_lock = is_first_lock;
        let plan = PlanBuilder::new(self.rpc.clone(), self.keyspace, request)
            .rpc_target_observer(self.rpc_target_observer.clone())
            .rpc_trace_observer(self.rpc_trace_observer.clone())
            .source_stmt(self.source_stmt.clone())
            .resolve_lock_for_pessimistic_lock(
                self.timestamp.clone(),
                self.options.retry_options.lock_backoff.clone(),
                self.keyspace,
            )
            .preserve_shard()
            .retry_multi_region_preserve_results(self.options.retry_options.region_backoff.clone())
            .merge(CollectWithShard)
            .plan();
        plan.execute().await
    }

    // go: client-go transaction.KVTxn.asyncPessimisticRollback L2
    // go: client-go transaction.actionPessimisticRollback.handleSingleBatch L2
    // go: client-go transaction.twoPhaseCommitter.pessimisticRollbackMutations L2
    /// Rollback pessimistic lock
    async fn pessimistic_lock_rollback(
        &mut self,
        keys: impl Iterator<Item = Key>,
        start_version: Timestamp,
        for_update_ts: Timestamp,
    ) -> Result<()> {
        let keys: Vec<_> = keys.into_iter().collect();
        if keys.is_empty() {
            return Ok(());
        }
        debug!(
            start_ts = start_version.version(),
            for_update_ts = for_update_ts.version(),
            keys = keys.len();
            "rolling back pessimistic lock"
        );

        let mut req = new_pessimistic_rollback_request(
            keys.clone().into_iter(),
            start_version,
            for_update_ts,
        );
        req.context
            .get_or_insert_with(Default::default)
            .max_execution_duration_ms = MAX_WRITE_EXECUTION_TIME_MS;
        // Skip ResolveLocks and ignore PessimisticRollbackResponse.errors (`pessimistic.go:650-663`).
        let plan = PlanBuilder::new(self.rpc.clone(), self.keyspace, req)
            .rpc_target_observer(self.rpc_target_observer.clone())
            .rpc_trace_observer(self.rpc_trace_observer.clone())
            .source_stmt(self.source_stmt.clone())
            .retry_multi_region(self.options.retry_options.region_backoff.clone())
            .plan();
        plan.execute().await?;

        for key in keys {
            self.buffer.unlock(&key);
        }
        Ok(())
    }

    // go: client-go transaction.KVTxn.Valid L2
    /// Checks if the transaction can perform arbitrary operations.
    async fn check_allow_operation(&self) -> Result<()> {
        match self.get_status() {
            TransactionStatus::ReadOnly | TransactionStatus::Active => Ok(()),
            TransactionStatus::Committed
            | TransactionStatus::Rolledback
            | TransactionStatus::StartedCommit
            | TransactionStatus::StartedRollback
            | TransactionStatus::Dropped => Err(Error::OperationAfterCommitError),
        }
    }

    fn is_pessimistic(&self) -> bool {
        matches!(self.options.kind, TransactionKind::Pessimistic(_))
    }

    // go: client-go transaction.ttlManager.run L2
    async fn start_auto_heartbeat(&mut self) {
        if !self.options.heartbeat_option.is_auto_heartbeat() || self.is_heartbeat_started {
            return;
        }
        let Some(primary_key) = self.buffer.get_primary_key() else {
            return;
        };
        self.is_heartbeat_started = true;

        let status = self.status.clone();
        let start_ts = self.timestamp.clone();
        let region_backoff = self.options.retry_options.region_backoff.clone();
        let rpc = self.rpc.clone();
        let heartbeat_interval = match self.options.heartbeat_option {
            HeartbeatOption::NoHeartbeat => DEFAULT_HEARTBEAT_INTERVAL,
            HeartbeatOption::FixedTime(heartbeat_interval) => heartbeat_interval,
        };
        let start_instant = self.start_instant;
        let keyspace = self.keyspace;
        debug!(
            start_ts = self.timestamp.version(),
            interval:% = GoDuration(heartbeat_interval);
            "starting auto-heartbeat"
        );

        // go: client-go transaction.keepAlive L3
        let heartbeat_task = async move {
            loop {
                tokio::time::sleep(heartbeat_interval).await;
                {
                    let status: TransactionStatus = status.load(atomic::Ordering::Acquire).into();
                    if matches!(
                        status,
                        TransactionStatus::Rolledback
                            | TransactionStatus::Committed
                            | TransactionStatus::Dropped
                    ) {
                        break;
                    }
                }
                let request = new_heart_beat_request(
                    start_ts.clone(),
                    primary_key.clone(),
                    start_instant.elapsed().as_millis() as u64 + MAX_TTL,
                );
                // client-go `ttlManager.keepAlive` uses `context.Background()` (`2pc.go:1300`) — never intercepted.
                let plan = PlanBuilder::new(rpc.clone(), keyspace, request)
                    .retry_multi_region(region_backoff.clone())
                    .merge(CollectSingle)
                    .plan();
                plan.execute().await?;
            }
            Ok::<(), Error>(())
        };

        let start_ts_for_log = self.timestamp.version();
        // go: client-go transaction.KVTxn.spawn L3
        tokio::spawn(async move {
            if let Err(err) = heartbeat_task.await {
                error!(
                    start_ts = start_ts_for_log,
                    error:% = err;
                    "auto-heartbeat task terminated"
                );
            }
        });
    }

    fn get_status(&self) -> TransactionStatus {
        self.status.load(atomic::Ordering::Acquire).into()
    }

    // go: client-go transaction.KVTxn.close L3
    fn set_status(&self, status: TransactionStatus) {
        self.status.store(status as u8, atomic::Ordering::Release);
    }

    fn transit_status<F>(&self, check_status: F, next: TransactionStatus) -> bool
    where
        F: Fn(TransactionStatus) -> bool,
    {
        let mut current = self.get_status();
        while check_status(current) {
            if current == next {
                return true;
            }
            match self.status.compare_exchange_weak(
                current as u8,
                next as u8,
                atomic::Ordering::AcqRel,
                atomic::Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(x) => current = x.into(),
            }
        }
        false
    }
}

/// A point get at `u64::MAX` (TiDB's autocommit point get with MaxTS): reads the latest
/// committed version without a TSO, at high priority, with client-go's lock handling for
/// such reads (`KVSnapshot.get` with `version == maxTimestamp`, txnsnapshot/snapshot.go:880-935):
///
/// - TiKV itself ignores a lock on the read key when the key is the lock's primary and the
///   transaction uses neither async commit nor 1PC (`check_ts_conflict_si`).
/// - Only the *first* lock met blocks the read. If a retry meets a lock of another
///   transaction, that transaction started after the read began, so the read may ignore it
///   (snapshot.go:900: `cli.resolvedLocks.Put(lock.TxnID)`).
/// - The first lock is resolved for read with `caller_start_ts = u64::MAX`
///   ([`resolve_locks_for_read`](crate::transaction::lock::resolve_locks_for_read)): a live
///   transaction for which TiKV answers `MinCommitTsPushed` is not committed, so the read
///   ignores it; a committed one is read through; anything else (a live async-commit
///   transaction) is waited for with the lock backoff.
///
/// `hints` are the snapshot's lock hints (`KVSnapshot.resolvedLocks` / `committedLocks`): they
/// are sent with every request and kept for the snapshot's later reads.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct OwnedReadContext {
    pub priority: Option<kvrpcpb::CommandPri>,
    pub isolation_level: Option<kvrpcpb::IsolationLevel>,
    pub request_source: Option<String>,
    pub not_fill_cache: bool,
    pub task_id: u64,
    pub resource_group_tag: Vec<u8>,
    pub resource_group_name: String,
    pub override_priority: u64,
    pub replica_read: ReplicaRead,
    pub stale_read: bool,
}

impl OwnedReadContext {
    pub(super) fn from_options(options: &TransactionOptions) -> Self {
        Self {
            priority: options.priority,
            isolation_level: options.isolation_level,
            request_source: options.request_source.clone(),
            not_fill_cache: options.not_fill_cache,
            task_id: options.task_id,
            resource_group_tag: options.resource_group_tag.clone(),
            resource_group_name: options.resource_group_name.clone(),
            override_priority: options.override_priority,
            replica_read: options.replica_read.clone(),
            // Stale reads are for read-only transactions (client-go has them on `KVSnapshot`
            // only: `SetIsStalenessReadOnly`).
            stale_read: options.stale_read && options.read_only,
        }
    }
}

pub(super) fn apply_read_context(
    read_ctx: &OwnedReadContext,
    context: &mut Option<kvrpcpb::Context>,
) {
    let has_source = read_ctx
        .request_source
        .as_deref()
        .is_some_and(|s| !s.is_empty());
    let has_rg_tag = !read_ctx.resource_group_tag.is_empty();
    let has_rg_name = !read_ctx.resource_group_name.is_empty();
    let has_override_priority = read_ctx.override_priority != 0;
    if read_ctx.priority.is_none()
        && read_ctx.isolation_level.is_none()
        && !has_source
        && !read_ctx.not_fill_cache
        && read_ctx.task_id == 0
        && !has_rg_tag
        && !has_rg_name
        && !has_override_priority
    {
        return;
    }
    let ctx = context.get_or_insert_with(Default::default);
    if let Some(pri) = read_ctx.priority {
        // go: client-go txnutil.Priority.ToPB L2
        ctx.priority = pri as i32;
    }
    if let Some(level) = read_ctx.isolation_level {
        ctx.isolation_level = level as i32;
    }
    if let Some(src) = read_ctx.request_source.as_deref() {
        if !src.is_empty() {
            ctx.request_source = src.to_owned();
        }
    }
    if read_ctx.not_fill_cache {
        ctx.not_fill_cache = true;
    }
    if read_ctx.task_id != 0 {
        ctx.task_id = read_ctx.task_id;
    }
    if has_rg_tag {
        ctx.resource_group_tag = read_ctx.resource_group_tag.clone();
    }
    if has_rg_name || has_override_priority {
        let rc = ctx
            .resource_control_context
            .get_or_insert_with(Default::default);
        if has_rg_name {
            rc.resource_group_name = read_ctx.resource_group_name.clone();
        }
        if has_override_priority {
            rc.override_priority = read_ctx.override_priority;
        }
    }
}

type BatchGetPlan<PdC> =
    RetryableMultiRegion<ResolveLock<Dispatch<kvrpcpb::BatchGetRequest>, PdC>, PdC>;

/// A batch get of a snapshot: what every request of it needs.
struct BatchGet<PdC: PdClient> {
    rpc: Arc<PdC>,
    keyspace: Keyspace,
    timestamp: Timestamp,
    /// For the whole read; every region gets its own copy of what is left.
    retry_options: RetryOptions,
    hints: ReadLockHints,
    read_timeout: Option<Duration>,
    read_ctx: OwnedReadContext,
    runtime_stats: Option<Arc<crate::SnapshotRuntimeStats>>,
    rpc_target_observer: Option<crate::RpcTargetObserver>,
    rpc_trace_observer: Option<crate::RpcTraceObserver>,
    source_stmt: Option<crate::SourceStmtInfo>,
}

impl<PdC: PdClient> BatchGet<PdC> {
    // go: client-go txnsnapshot.KVSnapshot.batchGetKeysByRegions L2
    async fn execute(self, keys: Vec<Key>) -> Result<Vec<KvPair>> {
        let keys = if self.starts_at_leader() {
            let first = self.request(Vec::new());
            let run_plan = |part| self.execute_in_region(part).boxed();
            match first.send_first_batch(keys, run_plan).await {
                Ok(pairs) => return pairs,
                Err(keys) => keys,
            }
        } else {
            keys
        };
        let backoff = self.retry_options.region_backoff.clone();
        self.plan(keys.into_iter().map(Into::into).collect(), None, backoff)
            .merge(Collect)
            .plan()
            .execute()
            .await
    }

    /// Whether the first attempt can be sent without the retry plan, as for a point get.
    fn starts_at_leader(&self) -> bool {
        !self.read_ctx.stale_read
            && self.read_ctx.replica_read == ReplicaRead::leader()
            && self.read_timeout.is_none()
            && self.rpc_trace_observer.is_none()
    }

    /// Run the retry plan for the keys in one region.
    async fn execute_in_region(&self, part: RegionNeedsPlan) -> Result<Vec<KvPair>> {
        // client-go's `bo.Fork()` + `Clone()` per batch; a read of one region keeps the budget
        // itself (snapshot.go:489-503).
        let backoff = if part.single {
            self.retry_options.region_backoff.clone()
        } else {
            self.retry_options.region_backoff.fork()
        };
        let plan = self.plan(part.keys, part.outcome, backoff).plan();
        Collect.merge(plan.execute_in_region(part.region).await?)
    }

    fn request(
        &self,
        keys: Vec<Vec<u8>>,
    ) -> PlanBuilder<PdC, Dispatch<kvrpcpb::BatchGetRequest>, NoTarget> {
        let mut request =
            crate::transaction::requests::new_batch_get_request(keys, self.timestamp.version());
        apply_read_context(&self.read_ctx, &mut request.context);
        PlanBuilder::new(self.rpc.clone(), self.keyspace, request)
            .read_lock_hints(self.hints.clone())
            .snapshot_runtime_stats(self.runtime_stats.clone())
            .rpc_target_observer(self.rpc_target_observer.clone())
            .source_stmt(self.source_stmt.clone())
    }

    // go: client-go txnsnapshot.KVSnapshot.batchGetSingleRegion L2
    fn plan(
        &self,
        keys: Vec<Vec<u8>>,
        first_outcome: Option<Result<kvrpcpb::BatchGetResponse>>,
        region_backoff: Backoff,
    ) -> PlanBuilder<PdC, BatchGetPlan<PdC>, Targetted> {
        self.request(keys)
            .first_outcome(first_outcome)
            // `tikv_client_read_timeout`, per region (snapshot.go:631).
            .read_timeout(self.read_timeout, true)
            .replica_read(self.read_ctx.replica_read.clone())
            // Per region, as client-go's `isStaleness` in `batchGetSingleRegion`.
            .stale_read(self.read_ctx.stale_read, true)
            .rpc_trace_observer(self.rpc_trace_observer.clone())
            // `NewClientHelper(.., resolveLite = false)` (snapshot.go:591).
            .resolve_lock_for_read(
                self.timestamp.clone(),
                self.retry_options.lock_backoff.clone(),
                self.keyspace,
                self.hints.clone(),
                false,
            )
            .lock_region_backoff(region_backoff.clone())
            .retry_multi_region(region_backoff)
    }
}

/// The first attempt of a point get, sent without the retry plan when it goes to the leader and
/// nothing about it needs the plan (see [`PlanBuilder::send_first`]).
#[allow(clippy::too_many_arguments)]
async fn first_point_get<PdC: PdClient>(
    rpc: &Arc<PdC>,
    keyspace: Keyspace,
    key: &Key,
    timestamp: &Timestamp,
    hints: &ReadLockHints,
    read_timeout: Option<Duration>,
    read_ctx: &OwnedReadContext,
    runtime_stats: &Option<Arc<crate::SnapshotRuntimeStats>>,
    rpc_target_observer: &Option<crate::RpcTargetObserver>,
    rpc_trace_observer: &Option<crate::RpcTraceObserver>,
    source_stmt: &Option<crate::SourceStmtInfo>,
) -> FirstSend {
    if read_ctx.stale_read
        || read_ctx.replica_read != ReplicaRead::leader()
        || read_timeout.is_some()
        || rpc_trace_observer.is_some()
    {
        return FirstSend::NotSent;
    }
    let mut request = new_get_request(key.clone(), timestamp.clone());
    apply_read_context(read_ctx, &mut request.context);
    PlanBuilder::new(rpc.clone(), keyspace, request)
        .read_lock_hints(hints.clone())
        .snapshot_runtime_stats(runtime_stats.clone())
        .rpc_target_observer(rpc_target_observer.clone())
        .source_stmt(source_stmt.clone())
        .send_first(key)
        .await
}

// go: client-go txnsnapshot.KVSnapshot.get L2
#[allow(clippy::too_many_arguments)]
pub(super) async fn execute_point_get<PdC: PdClient>(
    rpc: Arc<PdC>,
    keyspace: Keyspace,
    timestamp: Timestamp,
    key: Key,
    retry_options: RetryOptions,
    hints: ReadLockHints,
    read_timeout: Option<Duration>,
    read_ctx: OwnedReadContext,
    runtime_stats: Option<Arc<crate::SnapshotRuntimeStats>>,
    rpc_target_observer: Option<crate::RpcTargetObserver>,
    rpc_trace_observer: Option<crate::RpcTraceObserver>,
    source_stmt: Option<crate::SourceStmtInfo>,
) -> Result<Option<Value>> {
    if timestamp.version() == u64::MAX {
        return get_at_max_ts(
            rpc,
            keyspace,
            key,
            retry_options,
            hints,
            read_timeout,
            read_ctx,
            runtime_stats,
            rpc_target_observer,
            rpc_trace_observer,
            source_stmt,
        )
        .await;
    }
    let region_backoff = retry_options
        .region_backoff
        .with_snapshot_runtime_stats(runtime_stats.clone());
    let lock_backoff = retry_options
        .lock_backoff
        .with_snapshot_runtime_stats(runtime_stats.clone());
    let first = first_point_get(
        &rpc,
        keyspace,
        &key,
        &timestamp,
        &hints,
        read_timeout,
        &read_ctx,
        &runtime_stats,
        &rpc_target_observer,
        &rpc_trace_observer,
        &source_stmt,
    )
    .await;
    let (region, first_outcome) = match first {
        FirstSend::Clean(response) => return DefaultProcessor.process(Ok(response)),
        FirstSend::NeedsPlan(region, outcome) => (Some(region), Some(outcome)),
        FirstSend::NotSent => (None, None),
    };
    let mut request = new_get_request(key.clone(), timestamp.clone());
    apply_read_context(&read_ctx, &mut request.context);
    let plan = PlanBuilder::new(rpc, keyspace, request)
        .first_outcome(first_outcome)
        .read_lock_hints(hints.clone())
        // `tikv_client_read_timeout` (snapshot.go:845).
        .read_timeout(read_timeout, false)
        .replica_read(read_ctx.replica_read)
        .stale_read(read_ctx.stale_read, false)
        .snapshot_runtime_stats(runtime_stats)
        .rpc_target_observer(rpc_target_observer)
        .rpc_trace_observer(rpc_trace_observer)
        .source_stmt(source_stmt)
        // `NewClientHelper(.., resolveLite = true)` (snapshot.go:786).
        .resolve_lock_for_read(timestamp, lock_backoff, keyspace, hints, true)
        // client-go: the snapshot's own `Backoffer` (getMaxBackoff 20 s,
        // snapshot.go:698, used at :750), for the read and its lock
        // resolution alike, not a fixed budget (tidb-rs
        // `client-go-parity.md` P0-1).
        .lock_region_backoff(region_backoff.clone())
        .retry_multi_region(region_backoff)
        .plan();
    DefaultProcessor.process(plan.execute_single_key(&key, region).await)
}

#[allow(clippy::too_many_arguments)]
async fn get_at_max_ts<PdC: PdClient>(
    rpc: Arc<PdC>,
    keyspace: Keyspace,
    key: Key,
    retry_options: RetryOptions,
    hints: ReadLockHints,
    read_timeout: Option<Duration>,
    mut read_ctx: OwnedReadContext,
    runtime_stats: Option<Arc<crate::SnapshotRuntimeStats>>,
    rpc_target_observer: Option<crate::RpcTargetObserver>,
    rpc_trace_observer: Option<crate::RpcTraceObserver>,
    source_stmt: Option<crate::SourceStmtInfo>,
) -> Result<Option<Value>> {
    let region_backoff = retry_options
        .region_backoff
        .with_snapshot_runtime_stats(runtime_stats.clone());
    let mut lock_backoff = crate::transaction::LockBackoff::new(
        retry_options
            .lock_backoff
            .with_snapshot_runtime_stats(runtime_stats.clone()),
    );
    let mut first_lock: Option<u64> = None;
    let mut resolving_guard: Option<crate::transaction::ResolvingLocksGuard<PdC>> = None;
    // client-go uses `tikv_client_read_timeout` for the first attempt of the whole get only
    // (`useConfigurableKVTimeout`, snapshot.go:845), not again after a lock.
    let mut read_timeout = read_timeout;
    if read_ctx.priority.is_none() {
        read_ctx.priority = Some(kvrpcpb::CommandPri::High);
    }
    loop {
        // go: client-go txnsnapshot.KVSnapshot.get beforeSendPointGet L1
        fail_point!("before-send-point-get");
        let first = first_point_get(
            &rpc,
            keyspace,
            &key,
            &Timestamp::from_version(u64::MAX),
            &hints,
            read_timeout,
            &read_ctx,
            &runtime_stats,
            &rpc_target_observer,
            &rpc_trace_observer,
            &source_stmt,
        )
        .await;
        let (region, first_outcome) = match first {
            FirstSend::Clean(response) => return DefaultProcessor.process(Ok(response)),
            FirstSend::NeedsPlan(region, outcome) => (Some(region), Some(outcome)),
            FirstSend::NotSent => (None, None),
        };
        let mut request = new_get_request(key.clone(), Timestamp::from_version(u64::MAX));
        apply_read_context(&read_ctx, &mut request.context);
        // A lock fails the plan at once (no lock backoff): it is handled below.
        let plan = PlanBuilder::new(rpc.clone(), keyspace, request)
            .first_outcome(first_outcome)
            .read_lock_hints(hints.clone())
            .read_timeout(read_timeout.take(), false)
            .replica_read(read_ctx.replica_read.clone())
            .snapshot_runtime_stats(runtime_stats.clone())
            .rpc_target_observer(rpc_target_observer.clone())
            .rpc_trace_observer(rpc_trace_observer.clone())
            .source_stmt(source_stmt.clone())
            .resolve_lock(
                Timestamp::from_version(u64::MAX),
                Backoff::no_backoff(),
                keyspace,
            )
            // The caller's budget, as for `get` (P0-1).
            .retry_multi_region(region_backoff.clone())
            .plan();
        let mut locks = match plan.execute_single_key(&key, region).await {
            Err(Error::ResolveLockError(locks)) if !locks.is_empty() => locks,
            other => return DefaultProcessor.process(other),
        };
        let lock = locks.swap_remove(0);
        match first_lock {
            Some(first) if first != lock.lock_version => {
                hints.put_resolved([lock.lock_version]);
                continue;
            }
            _ => first_lock = Some(lock.lock_version),
        }
        resolving_guard
            .get_or_insert_with(|| crate::transaction::ResolvingLocksGuard::new(rpc.clone()))
            .record_or_update(u64::MAX, std::slice::from_ref(&lock), keyspace);
        let outcome = {
            let _rl_guard =
                crate::util::exec_details::ResolveLockStatsGuard::start(runtime_stats.clone());
            crate::transaction::lock::resolve_locks_for_read(
                vec![lock],
                Timestamp::from_version(u64::MAX),
                rpc.clone(),
                keyspace,
                // `KVSnapshot.get`'s helper resolves lite (snapshot.go:786).
                true,
                region_backoff.clone(),
                rpc_target_observer.clone(),
                rpc_trace_observer.clone(),
                source_stmt.clone(),
            )
            .await?
        };
        hints.record(u64::MAX, &outcome);
        if !outcome.live.is_empty() {
            // `bo.BackoffWithMaxSleepTxnLockFast(msBeforeExpired)` (snapshot.go:927).
            lock_backoff
                .wait_or_exhausted(outcome.ms_before_expired, rpc.clone(), outcome.live)
                .await?;
        }
    }
}

impl<PdC: PdClient> Drop for Transaction<PdC> {
    fn drop(&mut self) {
        debug!(
            start_ts = self.timestamp.version(),
            status:? = self.get_status();
            "dropping transaction"
        );
        if std::thread::panicking() {
            return;
        }
        if self.get_status() == TransactionStatus::Active {
            let start_ts = self.timestamp.version();
            match self.options.check_level {
                CheckLevel::Panic => {
                    panic!("dropping an active transaction (start_ts: {start_ts}). Consider commit or rollback it.")
                }
                CheckLevel::Warn => {
                    warn!(
                        start_ts = start_ts;
                        "dropping an active transaction; consider commit or rollback it"
                    )
                }
                // Even with the drop check disabled, leave a debug breadcrumb so
                // an unfinished transaction is not completely silent.
                CheckLevel::None => {
                    debug!(
                        start_ts = start_ts;
                        "dropping an active transaction (drop check disabled)"
                    )
                }
            }
        }
        self.set_status(TransactionStatus::Dropped);
    }
}

/// The default max TTL of a lock in milliseconds. Also called `ManagedLockTTL` in TiDB.
const MAX_TTL: u64 = 20000;
/// Maximum server-side execution time for cleanup / rollback RPCs (`client-go`
/// `maxWriteExecutionTime = 20s`, `txnkv/transaction/cleanup.go:47`, `pessimistic.go:634`).
const MAX_WRITE_EXECUTION_TIME_MS: u64 = 20_000;
/// The default TTL of a lock in milliseconds.
const DEFAULT_LOCK_TTL: u64 = 3000;
/// The default heartbeat interval
const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_millis(MAX_TTL / 2);
// go: client-go kv.init L2
/// TiKV recommends each RPC packet should be less than around 1MB. We keep KV size of
/// each request below 16KB.
pub const TXN_COMMIT_BATCH_SIZE: u64 = 16 * 1024;
const TTL_FACTOR: f64 = 6000.0;

/// Deduplicate pessimistic-lock input keys while preserving first-seen order (so primary-key
/// selection remains deterministic) and upgrading a weaker `Assertion::None` when a duplicate
/// carries a non-empty assertion.
fn deduplicate_lock_keys(
    keys: impl IntoIterator<Item = impl PessimisticLock>,
) -> Vec<(Key, kvrpcpb::Assertion)> {
    let mut index: HashMap<Key, usize> = HashMap::new();
    let mut out: Vec<(Key, kvrpcpb::Assertion)> = Vec::new();
    for item in keys {
        let assertion = item.assertion();
        let key = item.key();
        if let Some(&pos) = index.get(&key) {
            if out[pos].1 == kvrpcpb::Assertion::None && assertion != kvrpcpb::Assertion::None {
                out[pos].1 = assertion;
            }
        } else {
            index.insert(key.clone(), out.len());
            out.push((key, assertion));
        }
    }
    out
}

fn unwrap_pessimistic_lock_error(err: Error) -> Error {
    match err {
        Error::PessimisticLockError { inner, .. } => *inner,
        other => other,
    }
}

/// Returns `true` only when TiKV definitely rejected the pessimistic lock without placing a lock
/// (`WriteConflict` or `AlreadyExist`), matching `client-go`'s
/// `keyMayBeLocked := !IsErrWriteConflict(err) && !IsErrKeyExist(err)` (`txn.go:1558`).
fn is_definite_lock_rejection(err: &Error) -> bool {
    match err.root() {
        Error::KeyError(key_err) => key_err.conflict.is_some() || key_err.already_exist.is_some(),
        Error::MultipleKeyErrors(errors) => {
            !errors.is_empty() && errors.iter().all(is_definite_lock_rejection)
        }
        _ => false,
    }
}

/// Optimistic or pessimistic transaction.
#[derive(Clone, PartialEq, Debug)]
pub enum TransactionKind {
    Optimistic,
    /// Argument is the transaction's for_update_ts
    Pessimistic(Timestamp),
}

/// Options for configuring a transaction.
///
/// `TransactionOptions` has a builder-style API.
#[derive(Clone, PartialEq, Debug)]
pub struct TransactionOptions {
    /// Optimistic or pessimistic (default) transaction.
    kind: TransactionKind,
    /// Try using 1pc rather than 2pc (default is to always use 2pc).
    try_one_pc: bool,
    /// Try to use async commit (default is not to).
    async_commit: bool,
    /// Is the transaction read only? (Default is no).
    read_only: bool,
    /// How to retry in the event of certain errors.
    retry_options: RetryOptions,
    /// The deadline of the first attempt of a point get / BatchGet to each region (TiDB's
    /// `tikv_client_read_timeout`); `None`: client-go's default timeouts.
    read_timeout: Option<Duration>,
    /// Optional TiKV `Context.priority` for transactional reads (`get`/`batch_get`/`scan`/`scanner`).
    pub(super) priority: Option<kvrpcpb::CommandPri>,
    /// Optional TiKV `Context.isolation_level` for transactional reads (`get`/`batch_get`/`scan`/`scanner`).
    pub(super) isolation_level: Option<kvrpcpb::IsolationLevel>,
    /// Optional TiKV `Context.request_source` for transactional reads (`get`/`batch_get`/`scan`/`scanner`).
    pub(super) request_source: Option<String>,
    /// Optional TiKV `Context.source_stmt.{connection_id, session_alias}` injected on outbound RPCs.
    pub(super) source_stmt: Option<crate::SourceStmtInfo>,
    /// Whether TiKV should skip filling the block cache for reads (`Context.not_fill_cache`).
    pub(super) not_fill_cache: bool,
    /// Task identifier for TiKV scheduling (`Context.task_id`).
    pub(super) task_id: u64,
    /// Resource group tag attached to requests (`Context.resource_group_tag`).
    pub(super) resource_group_tag: Vec<u8>,
    /// Resource group name forwarded in `Context.resource_control_context.resource_group_name`.
    pub(super) resource_group_name: String,
    /// Optional explicit override for `Context.resource_control_context.override_priority`
    /// (`0` leaves it unset so an installed [`ResourceGroupController`](crate::ResourceGroupController)
    /// populates the group's configured priority; non-zero e.g. `1` for runaway `COOLDOWN` is preserved).
    pub(super) override_priority: u64,
    /// Replica-read routing policy for transactional reads (`get`, `batch_get`, `scan`, `scanner`).
    pub(super) replica_read: ReplicaRead,
    /// Send `get` / `batch_get` as stale reads (client-go `KVSnapshot.isStaleness`).
    pub(super) stale_read: bool,
    /// What to do if the transaction is dropped without an attempt to commit or rollback
    check_level: CheckLevel,
    #[doc(hidden)]
    heartbeat_option: HeartbeatOption,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum HeartbeatOption {
    NoHeartbeat,
    FixedTime(Duration),
}

impl Default for TransactionOptions {
    fn default() -> TransactionOptions {
        Self::new_pessimistic()
    }
}

impl TransactionOptions {
    /// Default options for an optimistic transaction.
    pub fn new_optimistic() -> TransactionOptions {
        TransactionOptions {
            kind: TransactionKind::Optimistic,
            try_one_pc: false,
            async_commit: false,
            read_only: false,
            retry_options: RetryOptions::default_optimistic(),
            read_timeout: None,
            priority: None,
            isolation_level: None,
            request_source: None,
            source_stmt: None,
            not_fill_cache: false,
            task_id: 0,
            resource_group_tag: Vec::new(),
            resource_group_name: String::new(),
            override_priority: 0,
            replica_read: ReplicaRead::leader(),
            stale_read: false,
            check_level: CheckLevel::Panic,
            heartbeat_option: HeartbeatOption::FixedTime(DEFAULT_HEARTBEAT_INTERVAL),
        }
    }

    // go: client-go transaction.KVTxn.SetPessimistic L3
    /// Default options for a pessimistic transaction.
    pub fn new_pessimistic() -> TransactionOptions {
        TransactionOptions {
            kind: TransactionKind::Pessimistic(Timestamp::from_version(0)),
            try_one_pc: false,
            async_commit: false,
            read_only: false,
            retry_options: RetryOptions::default_pessimistic(),
            read_timeout: None,
            priority: None,
            isolation_level: None,
            request_source: None,
            source_stmt: None,
            not_fill_cache: false,
            task_id: 0,
            resource_group_tag: Vec::new(),
            resource_group_name: String::new(),
            override_priority: 0,
            replica_read: ReplicaRead::leader(),
            stale_read: false,
            check_level: CheckLevel::Panic,
            heartbeat_option: HeartbeatOption::FixedTime(DEFAULT_HEARTBEAT_INTERVAL),
        }
    }

    // go: client-go transaction.KVTxn.SetEnableAsyncCommit L2
    // go: client-go transaction.twoPhaseCommitter.checkAsyncCommit L3
    /// Try to use async commit.
    #[must_use]
    pub fn use_async_commit(mut self) -> TransactionOptions {
        self.async_commit = true;
        self
    }

    // go: client-go transaction.KVTxn.SetEnable1PC L2
    // go: client-go transaction.twoPhaseCommitter.checkOnePC L3
    /// Try to use 1pc.
    #[must_use]
    pub fn try_one_pc(mut self) -> TransactionOptions {
        self.try_one_pc = true;
        self
    }

    /// Make the transaction read only.
    #[must_use]
    pub fn read_only(mut self) -> TransactionOptions {
        self.read_only = true;
        self
    }

    /// Don't automatically resolve locks and retry if keys are locked.
    #[must_use]
    pub fn no_resolve_locks(mut self) -> TransactionOptions {
        self.retry_options.lock_backoff = Backoff::no_backoff();
        self
    }

    /// Don't automatically resolve regions with PD if we have outdated region information.
    #[must_use]
    pub fn no_resolve_regions(mut self) -> TransactionOptions {
        self.retry_options.region_backoff = Backoff::no_backoff();
        self
    }

    /// Set RetryOptions.
    #[must_use]
    pub fn retry_options(mut self, options: RetryOptions) -> TransactionOptions {
        self.retry_options = options;
        self
    }

    // go: client-go txnsnapshot.KVSnapshot.SetKVReadTimeout L2
    /// TiDB's `tikv_client_read_timeout` for this transaction's point gets and BatchGets: the
    /// first attempt to each region is sent with `timeout` as its RPC timeout and as
    /// `Context.max_execution_duration_ms`, and retries use the default timeout, as client-go
    /// does (`KVSnapshot.SetKVReadTimeout`, txnsnapshot/snapshot.go:631, :845, :1243).
    /// `None` (the default) or zero: client-go's default timeouts only.
    #[must_use]
    pub fn read_timeout(mut self, timeout: Option<Duration>) -> TransactionOptions {
        self.read_timeout = timeout.filter(|t| !t.is_zero());
        self
    }

    // go: client-go transaction.KVTxn.SetPriority L2
    // go: client-go txnsnapshot.KVSnapshot.SetPriority L2
    /// Set TiKV `Context.priority` for this transaction's reads (`get`, `batch_get`, `scan`,
    /// `scanner`). `None` leaves the default priority (`Normal`, or `High` for `u64::MAX` gets).
    #[must_use]
    pub fn priority(mut self, priority: Option<kvrpcpb::CommandPri>) -> TransactionOptions {
        self.priority = priority;
        self
    }

    // go: client-go txnsnapshot.KVSnapshot.SetIsolationLevel L2
    /// Set TiKV `Context.isolation_level` for this transaction's reads (`get`, `batch_get`, `scan`,
    /// `scanner`). `None` leaves the default (`IsolationLevel::Si`).
    #[must_use]
    pub fn isolation_level(
        mut self,
        isolation_level: Option<kvrpcpb::IsolationLevel>,
    ) -> TransactionOptions {
        self.isolation_level = isolation_level;
        self
    }

    // go: client-go transaction.KVTxn.SetRequestSourceType L3
    /// Set TiKV `Context.request_source` for this transaction's reads (`get`, `batch_get`, `scan`,
    /// `scanner`), e.g. `"internal_meta"`. `None` or empty leaves it unset.
    #[must_use]
    pub fn request_source(mut self, source: Option<String>) -> TransactionOptions {
        self.request_source = source.filter(|s| !s.is_empty());
        self
    }

    /// Set optional [`SourceStmtInfo`](crate::SourceStmtInfo) injected into
    /// `kvrpcpb::Context.source_stmt.{connection_id, session_alias}` on outbound TiKV RPCs.
    #[must_use]
    pub fn source_stmt(mut self, info: Option<crate::SourceStmtInfo>) -> TransactionOptions {
        self.source_stmt = info;
        self
    }

    // go: client-go txnsnapshot.KVSnapshot.SetNotFillCache L2
    /// Set TiKV `Context.not_fill_cache` for this transaction's reads (`get`, `batch_get`, `scan`,
    /// `scanner`).
    #[must_use]
    pub fn not_fill_cache(mut self, not_fill_cache: bool) -> TransactionOptions {
        self.not_fill_cache = not_fill_cache;
        self
    }

    // go: client-go txnsnapshot.KVSnapshot.SetTaskID L2
    /// Set TiKV `Context.task_id` for this transaction's reads (`get`, `batch_get`, `scan`,
    /// `scanner`).
    #[must_use]
    pub fn task_id(mut self, task_id: u64) -> TransactionOptions {
        self.task_id = task_id;
        self
    }

    // go: client-go transaction.KVTxn.SetResourceGroupTag L2
    // go: client-go txnsnapshot.KVSnapshot.SetResourceGroupTag L2
    /// Set TiKV `Context.resource_group_tag` for this transaction's reads (`get`, `batch_get`,
    /// `scan`, `scanner`).
    #[must_use]
    pub fn resource_group_tag(mut self, tag: impl Into<Vec<u8>>) -> TransactionOptions {
        self.resource_group_tag = tag.into();
        self
    }

    // go: client-go transaction.KVTxn.SetResourceGroupName L2
    // go: client-go txnsnapshot.KVSnapshot.SetResourceGroupName L2
    /// Set TiKV `Context.resource_control_context.resource_group_name` for this transaction's
    /// reads (`get`, `batch_get`, `scan`, `scanner`).
    #[must_use]
    pub fn resource_group_name(mut self, name: impl Into<String>) -> TransactionOptions {
        self.resource_group_name = name.into();
        self
    }

    /// Set TiKV `Context.resource_control_context.override_priority` for this transaction's reads
    /// (`0` = unset, allowing an attached [`ResourceGroupController`](crate::ResourceGroupController)
    /// to supply the group priority; non-zero e.g. `1` for runaway `COOLDOWN` is preserved).
    #[must_use]
    pub fn override_priority(mut self, priority: u64) -> TransactionOptions {
        self.override_priority = priority;
        self
    }

    /// Configure replica-read routing (`Leader`, `Follower`, `Mixed`, `PreferLeader`, and
    /// optional store label filters) for this transaction's reads (`get`, `batch_get`, `scan`,
    /// `scanner`).
    ///
    /// Writes, pessimistic locks, and lock-resolution RPCs always use leader reads.
    #[must_use]
    pub fn replica_read(mut self, replica_read: ReplicaRead) -> TransactionOptions {
        self.replica_read = replica_read;
        self
    }

    // go: client-go txnsnapshot.KVSnapshot.SetIsStalenessReadOnly L2
    /// Send this transaction's `get` and `batch_get` as stale reads (client-go
    /// `KVSnapshot.SetIsStalenessReadOnly(true)`, which they turn into
    /// `req.EnableStaleWithMixedReplicaRead()`, `txnsnapshot/snapshot.go:627, :821`). Off by
    /// default; off, nothing changes. The caller picks a start timestamp TiKV can serve as a
    /// stale read (e.g. one at or below the stores' safe ts).
    ///
    /// The replica selector then works as client-go's for a stale read: `Mixed` over all peers
    /// (learners included) keeping the `match_labels` of [`replica_read`](Self::replica_read);
    /// the first attempt carries `Context.stale_read = true` (or is a replica read to a follower
    /// whose labels do not match); `DataIsNotReady` retries on the leader without `stale_read`;
    /// a lock makes the read go to the leader without `stale_read` once it is resolved
    /// (`DisableStaleReadMeetLock`). `scan` and `scanner` are not affected, as in client-go,
    /// whose `Scanner` never sends stale reads.
    ///
    /// Only read-only transactions use it: [`Client::snapshot`](crate::TransactionClient::snapshot)
    /// or [`read_only`](Self::read_only) (client-go has it on `KVSnapshot` only). A writing
    /// transaction ignores it.
    #[must_use]
    pub fn stale_read(mut self, stale_read: bool) -> TransactionOptions {
        self.stale_read = stale_read;
        self
    }

    /// Set the behavior when dropping a transaction without an attempt to commit or rollback it.
    #[must_use]
    pub fn drop_check(mut self, level: CheckLevel) -> TransactionOptions {
        self.check_level = level;
        self
    }

    fn push_for_update_ts(&mut self, for_update_ts: Timestamp) {
        match &mut self.kind {
            TransactionKind::Optimistic => unreachable!(),
            TransactionKind::Pessimistic(old_for_update_ts) => {
                self.kind = TransactionKind::Pessimistic(Timestamp::from_version(std::cmp::max(
                    old_for_update_ts.version(),
                    for_update_ts.version(),
                )));
            }
        }
    }

    #[must_use]
    pub fn heartbeat_option(mut self, heartbeat_option: HeartbeatOption) -> TransactionOptions {
        self.heartbeat_option = heartbeat_option;
        self
    }

    // Returns true if these options describe a pessimistic transaction.
    // go: client-go transaction.KVTxn.IsPessimistic L2
    pub fn is_pessimistic(&self) -> bool {
        match self.kind {
            TransactionKind::Pessimistic(_) => true,
            TransactionKind::Optimistic => false,
        }
    }
}

/// Determines what happens when a transaction is dropped without being rolled back or committed.
///
/// The default is to panic.
#[derive(Clone, Eq, PartialEq, Debug)]
pub enum CheckLevel {
    /// The program will panic.
    ///
    /// Note that if the thread is already panicking, then we will not double-panic and abort, but
    /// just ignore the issue.
    Panic,
    /// Log a warning.
    Warn,
    /// Do nothing
    None,
}

impl HeartbeatOption {
    pub fn is_auto_heartbeat(&self) -> bool {
        !matches!(self, HeartbeatOption::NoHeartbeat)
    }
}

#[derive(Clone, Eq, PartialEq, Debug)]
pub enum Mutation {
    Put(Key, Value),
    Delete(Key),
}

impl Mutation {
    pub fn key(&self) -> &Key {
        match self {
            Mutation::Put(key, _) => key,
            Mutation::Delete(key) => key,
        }
    }
}

struct CommitTsExpiredHex<'a>(&'a kvrpcpb::CommitTsExpired);

impl std::fmt::Display for CommitTsExpiredHex<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{{StartTs:{} AttemptedCommitTs:{} Key:{} MinCommitTs:{}}}",
            self.0.start_ts,
            self.0.attempted_commit_ts,
            HexRepr(&self.0.key),
            self.0.min_commit_ts,
        )
    }
}

// go: client-go transaction.newTwoPhaseCommitter L2
/// A struct wrapping the details of two-phase commit protocol (2PC).
///
/// The two phases are `prewrite` and `commit`.
/// Generally, the `prewrite` phase is to send data to all regions and write them.
/// The `commit` phase is to mark all written data as successfully committed.
///
/// The committer implements `prewrite`, `commit` and `rollback` functions.
#[allow(clippy::too_many_arguments)]
#[derive(new)]
struct Committer<PdC: PdClient = PdRpcClient> {
    primary_key: Option<Key>,
    mutations: Vec<kvrpcpb::Mutation>,
    start_version: Timestamp,
    rpc: Arc<PdC>,
    options: TransactionOptions,
    keyspace: Keyspace,
    #[new(default)]
    undetermined: bool,
    /// Of the prewrite, if it may commit the transaction.
    #[new(default)]
    lost_replies: Arc<LostReplies>,
    write_size: u64,
    start_instant: Instant,
    schema_validator: Option<SchemaValidator>,
    rpc_target_observer: Option<crate::RpcTargetObserver>,
    rpc_trace_observer: Option<crate::RpcTraceObserver>,
    source_stmt: Option<crate::SourceStmtInfo>,
}

/// Default async-commit / 1PC safe window (2 seconds), matching `client-go`'s
/// `config.AsyncCommit.SafeWindow` (`txnkv/transaction/2pc.go:2122`).
const ASYNC_COMMIT_SAFE_WINDOW_MS: u64 = 2_000;
const TS_LOGICAL_BITS: u32 = 18;

impl<PdC: PdClient> Committer<PdC> {
    /// Validate that the schema has not changed incompatibly at `check_ts`
    /// (`client-go` `twoPhaseCommitter.checkSchemaValid`, `txnkv/transaction/2pc.go:2091-2110`).
    // go: client-go transaction.twoPhaseCommitter.checkSchemaValid L2
    fn check_schema_valid(&self, check_ts: u64) -> Result<()> {
        fail_point!("fail-check-schema-valid", |_| {
            Err(Error::StringError(
                "mock check schema valid failure".to_owned(),
            ))
        });
        if let Some(validator) = &self.schema_validator {
            validator(check_ts)?;
        }
        Ok(())
    }

    async fn commit(mut self) -> Result<Option<Timestamp>> {
        debug!(start_ts = self.start_version.version(); "committing (2pc)");

        // All-`CheckNotExists` transactions write no locks (`client-go` `2pc.go:771-774`, `1891`):
        // disable async commit and 1PC so prewrite only checks key non-existence.
        if self.primary_key.is_none() {
            self.options.async_commit = false;
            self.options.try_one_pc = false;
        }

        // go: client-go transaction.twoPhaseCommitter.execute L2
        // Every prewrite sets `min_commit_ts >= max(start_ts, for_update_ts) + 1`
        // (`prewrite.go:121-125`). When async commit or 1PC may calculate `commit_ts` on TiKV,
        // additionally fetch a fresh PD TSO before prewrite starts so `min_commit_ts > latest_ts`
        // preserves linearizability (`2pc.go:1776-1801`), and compute `max_commit_ts`
        // (`2pc.go:2112-2132`). Fetching before prewrite also ensures a PD TSO failure is NOT
        // misclassified as `UndeterminedError` (no prewrite RPC has been sent yet).
        let for_update_ts = match &self.options.kind {
            TransactionKind::Optimistic => 0,
            TransactionKind::Pessimistic(ts) => ts.version(),
        };
        let min_floor = self
            .start_version
            .version()
            .max(for_update_ts)
            .saturating_add(1);
        // go: client-go transaction.twoPhaseCommitter.isAsyncCommit L2
        // go: client-go transaction.twoPhaseCommitter.isOnePC L2
        // Upfront single-shard 1PC check (`client-go` `2pc.go:1607-1616`): if `try_one_pc` is
        // requested but mutations span multiple regions or exceed one `16 KiB` prewrite batch,
        // disable 1PC before prewrite so both the prewrite RPC and failure cleanup treat it as
        // 2PC/async-commit.
        if self.options.try_one_pc && !self.fits_single_one_pc_shard().await {
            self.options.try_one_pc = false;
        }
        let (min_commit_ts, max_commit_ts) = if self.options.async_commit || self.options.try_one_pc
        {
            // go: client-go transaction.KVTxn.GetTimestampForCommit L2
            let latest_ts = match self.rpc.clone().get_timestamp().await {
                Ok(ts) => ts,
                Err(e) => {
                    if matches!(self.options.kind, TransactionKind::Pessimistic(_)) {
                        self.spawn_cleanup(false);
                    }
                    return Err(e);
                }
            };
            // go: client-go transaction.twoPhaseCommitter.calculateMaxCommitTS L2
            let elapsed_ms = self.start_instant.elapsed().as_millis() as u64;
            let min_commit_ts = latest_ts.version().saturating_add(1).max(min_floor);
            let current_ts = self
                .start_version
                .version()
                .saturating_add(elapsed_ms.saturating_mul(1 << TS_LOGICAL_BITS));
            // Validate schema before async-commit / 1PC prewrite (`2pc.go:2112-2120`):
            // TiKV chooses `commit_ts` during prewrite, so stale schemas must abort here.
            if let Err(e) = self.check_schema_valid(current_ts) {
                if matches!(self.options.kind, TransactionKind::Pessimistic(_)) {
                    self.spawn_cleanup(false);
                }
                return Err(e);
            }
            let max_commit_ts =
                current_ts.saturating_add(ASYNC_COMMIT_SAFE_WINDOW_MS << TS_LOGICAL_BITS);
            (min_commit_ts, max_commit_ts)
        } else {
            (min_floor, 0)
        };

        let min_commit_ts = match self.prewrite(min_commit_ts, max_commit_ts).await {
            Ok(ts) => ts,
            Err(e) => {
                // With async commit or 1PC the PREWRITE is the commit point: when the
                // server reports the outcome as unknown (errorpb.UndeterminedResult),
                // or we never received its answer at all (a gRPC error), the
                // transaction may already be durable, and a plain error would invite
                // the caller to replay it. client-go marks undetermined the same way
                // (prewrite.go, prewrite1BatchReqHandler.drop: any RPC error on an
                // async-commit/1PC prewrite sets the committer's undetermined error). An
                // answer lost earlier counts too, whatever the last attempt met.
                return if (self.options.async_commit || self.options.try_one_pc)
                    && (is_commit_outcome_unknown(&e) || self.lost_replies.any())
                {
                    Err(Error::UndeterminedError(Box::new(e)))
                } else {
                    // Re-check single-shard 1PC if a multi-key region split occurred mid-prewrite
                    // on `EpochNotMatch` (in which case `PrewriteRequest::apply_shard` fell back
                    // to 2PC and may have placed 2PC prewrite locks).
                    if self.options.try_one_pc
                        && self.mutations.len() > 1
                        && !self.fits_single_one_pc_shard().await
                    {
                        self.options.try_one_pc = false;
                    }
                    // Determinate prewrite failure cleanup (`client-go` `2pc.go:1668-1672`):
                    // - Non-1PC (2PC / async-commit / multi-region 1PC fallback): `BatchRollback`
                    // - Pessimistic single-region 1PC: `PessimisticRollback` (no 2PC locks placed)
                    // - Optimistic single-region 1PC: no rollback RPCs (avoids durable tombstones)
                    if !self.options.try_one_pc {
                        self.spawn_cleanup(true);
                    } else if matches!(self.options.kind, TransactionKind::Pessimistic(_)) {
                        self.spawn_cleanup(false);
                    }
                    Err(e)
                };
            }
        };

        // `after-prewrite` failpoint simulates a client crash right after prewrite (intentionally
        // skipping `spawn_cleanup` so crash-recovery / lock-resolution tests observe live locks).
        fail_point!("after-prewrite", |_| {
            Err(Error::StringError(
                "failpoint: after-prewrite return error".to_owned(),
            ))
        });

        // If we didn't use 1pc, prewrite will set `try_one_pc` to false.
        if self.options.try_one_pc {
            return Ok(min_commit_ts);
        }

        // Strip `Op::CheckNotExists` before Phase 2 commit (`client-go`
        // `stripNoNeedCommitKeys`, `2pc.go:1891, 2052-2068`). If every mutation was
        // `CheckNotExists`, prewrite wrote no locks and Phase 2 is a no-op.
        self.strip_no_need_commit_keys();
        if self.mutations.is_empty() {
            return Ok(None);
        }

        let commit_ts = if self.options.async_commit {
            min_commit_ts.unwrap()
        } else {
            // go: client-go transaction.twoPhaseCommitter.commitMutations L2
            match self.commit_primary_with_retry().await {
                Ok(commit_ts) => commit_ts,
                Err(e) => {
                    // go: client-go transaction.twoPhaseCommitter.getUndeterminedErr L2
                    return if self.undetermined {
                        Err(Error::UndeterminedError(Box::new(e)))
                    } else {
                        self.spawn_cleanup(true);
                        Err(e)
                    };
                }
            }
        };
        tokio::spawn(self.commit_secondary(commit_ts.clone()).map(|res| {
            if let Err(e) = res {
                debug!(
                    "action type" = "commit",
                    error:% = e;
                    "2PC async doActionOnBatches"
                );
            }
        }));
        Ok(Some(commit_ts))
    }

    // go: client-go transaction.twoPhaseCommitter.stripNoNeedCommitKeys L2
    fn strip_no_need_commit_keys(&mut self) {
        self.mutations
            .retain(|m| m.op != kvrpcpb::Op::CheckNotExists as i32);
    }

    // go: client-go transaction.twoPhaseCommitter.checkOnePCFallBack L3
    async fn fits_single_one_pc_shard(&self) -> bool {
        if self.mutations.is_empty() {
            return false;
        }
        if self.mutations.len() == 1 {
            return true;
        }
        let mut total_size: u64 = 0;
        let mut encoded_keys = Vec::with_capacity(self.mutations.len());
        for m in &self.mutations {
            let encoded = Key::from(m.key.clone()).encode_keyspace(self.keyspace, KeyMode::Txn);
            total_size = total_size
                .saturating_add(encoded.len() as u64)
                .saturating_add(m.value.len() as u64);
            if total_size >= TXN_COMMIT_BATCH_SIZE {
                return false;
            }
            encoded_keys.push(encoded);
        }
        match self.rpc.region_for_key(&encoded_keys[0]).await {
            Ok(region) => encoded_keys.iter().all(|k| region.contains(k)),
            Err(_) => false,
        }
    }

    // go: client-go transaction.twoPhaseCommitter.cleanup L2
    fn spawn_cleanup(mut self, prewritten: bool) {
        fail_point!("commitFailedSkipCleanup", |_| {});
        // client-go `twoPhaseCommitter.cleanup` runs every branch (including pessimistic
        // rollback) on `c.store.Ctx()` (`2pc.go:1639`) — never intercepted or traced by the
        // statement that spawned it.
        self.rpc_target_observer = None;
        self.rpc_trace_observer = None;
        self.source_stmt = None;
        let start_ts = self.start_version.version();
        tokio::spawn(async move {
            if let Err(err) = self.rollback(prewritten).await {
                debug!(
                    start_ts = start_ts,
                    error:% = err;
                    "2PC background cleanup failed"
                );
            }
        });
    }

    // go: client-go transaction.twoPhaseCommitter.doActionOnMutations L2
    // go: client-go transaction.twoPhaseCommitter.prewriteMutations L2
    async fn prewrite(
        &mut self,
        min_commit_ts: u64,
        max_commit_ts: u64,
    ) -> Result<Option<Timestamp>> {
        debug!(
            start_ts = self.start_version.version(),
            mutations = self.mutations.len();
            "prewriting"
        );
        // Fall back to `mutations[0].key` when every mutation is `Op::CheckNotExists`
        // (`client-go` `2pc.go:771-774`) so TiKV receives a non-empty `primary_lock`.
        let primary_lock = self
            .primary_key
            .clone()
            .unwrap_or_else(|| Key::from(self.mutations[0].key.clone()));
        let elapsed = self.start_instant.elapsed().as_millis() as u64;
        let lock_ttl = self.calc_txn_lock_ttl();
        let mut request = match &self.options.kind {
            TransactionKind::Optimistic => new_prewrite_request(
                self.mutations.clone(),
                primary_lock,
                self.start_version.clone(),
                lock_ttl + elapsed,
            ),
            TransactionKind::Pessimistic(for_update_ts) => new_pessimistic_prewrite_request(
                self.mutations.clone(),
                primary_lock,
                self.start_version.clone(),
                lock_ttl + elapsed,
                for_update_ts.clone(),
            ),
        };

        request.use_async_commit = self.options.async_commit;
        request.try_one_pc = self.options.try_one_pc;
        if self.options.async_commit {
            // go: client-go transaction.twoPhaseCommitter.asyncSecondaries L3
            // Exclude both the primary key and `Op::CheckNotExists` (no lock is placed on TiKV,
            // `client-go` `2pc.go:781-791`).
            request.secondaries = self
                .mutations
                .iter()
                .filter(|m| {
                    m.op != kvrpcpb::Op::CheckNotExists as i32
                        && self.primary_key.as_ref().unwrap() != m.key.as_ref()
                })
                .map(|m| m.key.clone())
                .collect();
        }
        request.min_commit_ts = min_commit_ts;
        let force_zero_min_commit_ts = (|| {
            fail_point!("mock-zero-min-commit-ts", |_| true);
            false
        })();
        if force_zero_min_commit_ts {
            request.min_commit_ts = 0;
        }
        request.max_commit_ts = max_commit_ts;
        // Ensure pessimistic async-commit lock TTL exceeds `max_commit_ts - start_ts`
        // (`prewrite.go:143-148`) so resolving an expired lock falls back to 2PC.
        if self.options.async_commit
            && max_commit_ts > 0
            && matches!(self.options.kind, TransactionKind::Pessimistic(_))
        {
            let safe_ttl = (max_commit_ts >> TS_LOGICAL_BITS)
                .saturating_sub(self.start_version.version() >> TS_LOGICAL_BITS)
                .saturating_add(1);
            if safe_ttl > request.lock_ttl {
                request.lock_ttl = safe_ttl;
            }
        }

        let lost_replies = (self.options.async_commit || self.options.try_one_pc)
            .then(|| self.lost_replies.clone());
        let builder = if matches!(self.options.kind, TransactionKind::Optimistic) {
            PlanBuilder::new(self.rpc.clone(), self.keyspace, request)
                .lost_replies(lost_replies)
                .rpc_target_observer(self.rpc_target_observer.clone())
                .rpc_trace_observer(self.rpc_trace_observer.clone())
                .source_stmt(self.source_stmt.clone())
                .resolve_lock_for_optimistic_prewrite(
                    self.start_version.clone(),
                    self.options.retry_options.lock_backoff.clone(),
                    self.keyspace,
                )
        } else {
            PlanBuilder::new(self.rpc.clone(), self.keyspace, request)
                .lost_replies(lost_replies)
                .rpc_target_observer(self.rpc_target_observer.clone())
                .rpc_trace_observer(self.rpc_trace_observer.clone())
                .source_stmt(self.source_stmt.clone())
                .resolve_lock_for_pessimistic_prewrite(
                    self.start_version.clone(),
                    self.options.retry_options.lock_backoff.clone(),
                    self.keyspace,
                )
        };
        // With async commit or 1PC this prewrite IS the commit point, so an unknown
        // apply outcome must not be retried away or overwritten by a later error
        // (stricter than client-go, in the safe direction; commit() classifies it).
        // An ordinary 2PC prewrite retries, as client-go's does.
        let builder = if self.options.async_commit || self.options.try_one_pc {
            builder.retry_multi_region_terminal_on_undetermined(
                self.options.retry_options.region_backoff.clone(),
            )
        } else {
            builder.retry_multi_region(self.options.retry_options.region_backoff.clone())
        };
        let plan = builder.merge(CollectError).extract_error().plan();
        let response = plan.execute().await?;

        // go: client-go transaction.actionPrewrite.handleSingleBatch L2
        if self.options.try_one_pc && response.len() == 1 {
            if response[0].one_pc_commit_ts != 0 {
                return Ok(Timestamp::try_from_version(response[0].one_pc_commit_ts));
            }
            // TiKV fell back from 1PC to normal 2PC (`prewrite.go:378-389`): prewrite locks
            // are already placed, so disable both 1PC and async commit and finish via 2PC.
            if response[0].min_commit_ts != 0 {
                return Err(Error::ProtocolViolation {
                    message: "MinCommitTs must be 0 when 1PC falls back to 2PC".to_owned(),
                });
            }
            warn!(
                start_ts = self.start_version.version();
                "1pc failed and falls back to normal 2pc commit procedure"
            );
            // go: client-go transaction.twoPhaseCommitter.setOnePC L2
            self.options.try_one_pc = false;
            // go: client-go transaction.twoPhaseCommitter.setAsyncCommit L2
            self.options.async_commit = false;
            return Ok(None);
        }

        self.options.try_one_pc = false;

        if self.options.async_commit && response.iter().any(|r| r.min_commit_ts == 0) {
            // TiKV returned `min_commit_ts == 0` on at least one shard (`prewrite.go:407-420`):
            // async commit cannot proceed, so fall back to normal 2PC.
            warn!(
                start_ts = self.start_version.version();
                "async commit cannot proceed since min_commit_ts is zero, falling back to normal 2pc"
            );
            self.options.async_commit = false;
        }

        let min_commit_ts = response
            .iter()
            .map(|r| {
                assert_eq!(r.one_pc_commit_ts, 0);
                r.min_commit_ts
            })
            .max()
            .map(Timestamp::from_version);

        Ok(min_commit_ts)
    }

    // go: client-go transaction.actionCommit.handleSingleBatch L2
    // go: client-go transaction.twoPhaseCommitter.commitTxn L2
    // go: client-go transaction.twoPhaseCommitter.doActionOnGroupMutations L3
    /// Commits the primary key and returns the commit version
    async fn commit_primary(&mut self) -> Result<Timestamp> {
        debug!(start_ts = self.start_version.version(); "committing primary");
        let primary_key = self.primary_key.clone().into_iter();
        let commit_version = self.rpc.clone().get_timestamp().await?;
        // Validate schema at `commit_version` before committing the primary key
        // (`2pc.go:1933-1938`); covers normal 2PC, async-commit/1PC fallbacks, and
        // `CommitTsExpired` retries.
        self.check_schema_valid(commit_version.version())?;
        let req = new_commit_request(
            primary_key,
            self.start_version.clone(),
            commit_version.clone(),
        );
        let lost_replies = Arc::new(LostReplies::default());
        let plan = PlanBuilder::new(self.rpc.clone(), self.keyspace, req)
            .lost_replies(Some(lost_replies.clone()))
            .rpc_target_observer(self.rpc_target_observer.clone())
            .rpc_trace_observer(self.rpc_trace_observer.clone())
            .source_stmt(self.source_stmt.clone())
            .resolve_lock(
                self.start_version.clone(),
                self.options.retry_options.lock_backoff.clone(),
                self.keyspace,
            )
            // The primary commit is THE commit point: client-go returns
            // ErrResultUndetermined here rather than retrying (commit.go), so an
            // unknown outcome can never be overwritten by a later retry error.
            .retry_multi_region_terminal_on_undetermined(
                self.options.retry_options.region_backoff.clone(),
            )
            .extract_error()
            .plan();
        plan.execute()
            .inspect_err(|e| {
                debug!(
                    error:? = e,
                    start_ts = self.start_version.version();
                    "commit primary error"
                );
                // We don't know whether the transaction is committed or not if we fail to receive
                // the response — or if the server itself reports the raft outcome as unknown
                // (errorpb.UndeterminedResult). Then, we mark the transaction as undetermined
                // and propagate the error to the user. Failing-to-receive means ANY gRPC error:
                // dispatch failures are `Error::GrpcAPI` since the tonic migration (the old
                // `Error::Grpc`-only match here was a grpcio-era leftover that no longer caught
                // them), and client-go's equivalent (sender.GetRPCError(), commit.go) likewise
                // covers status errors and connection failures alike.
                //
                // PROVENANCE NOTE: this plan wraps the commit in `resolve_lock`, so an
                // undetermined error could in principle originate from an auxiliary
                // CheckTxnStatus/ResolveLock RPC rather than the commit dispatch itself. That
                // only over-reports (marks undetermined when the commit was actually rejected),
                // which is the SAFE direction — the caller verifies instead of assuming a clean
                // outcome. Distinguishing per-layer error provenance is a precision improvement,
                // not a safety fix, and is left as follow-up.
                // go: client-go transaction.twoPhaseCommitter.setUndeterminedErr L2
                // An answer lost earlier counts too, whatever the last attempt met.
                if is_commit_outcome_unknown(e) || lost_replies.any() {
                    self.undetermined = true;
                }
            })
            .await?;

        Ok(commit_version)
    }

    async fn commit_primary_with_retry(&mut self) -> Result<Timestamp> {
        loop {
            match self.commit_primary().await {
                Ok(commit_version) => return Ok(commit_version),
                Err(Error::MultipleKeyErrors(mut errors)) => match errors.pop() {
                    Some(Error::KeyError(key_err)) => {
                        if let Some(expired) = key_err.commit_ts_expired {
                            // Ref: https://github.com/tikv/client-go/blob/tidb-8.5/txnkv/transaction/commit.go
                            info!(
                                txnStartTS = self.start_version.version(),
                                info:% = CommitTsExpiredHex(&expired);
                                "2PC commitTS rejected by TiKV, retry with a newer commitTS"
                            );

                            let primary_key = self.primary_key.as_ref().unwrap();
                            if primary_key != expired.key.as_ref() {
                                error!(
                                    txnStartTS = self.start_version.version(),
                                    key:% = HexRepr(&expired.key),
                                    primary:% = HexRepr(primary_key.as_ref()),
                                    batchIsPrimary = true;
                                    "2PC commitTS rejected by TiKV, but the key is not the primary key"
                                );
                                return Err(Error::StringError("2PC commitTS rejected by TiKV, but the key is not the primary key".to_string()));
                            }

                            // Do not retry for a txn which has a too large min_commit_ts.
                            // 3600000 << 18 = 943718400000
                            if expired
                                .min_commit_ts
                                .saturating_sub(expired.attempted_commit_ts)
                                > 943718400000
                            {
                                let msg = format!("2PC min_commit_ts is too large, we got min_commit_ts: {}, and attempted_commit_ts: {}",
                                                     expired.min_commit_ts, expired.attempted_commit_ts);
                                return Err(Error::StringError(msg));
                            }
                            continue;
                        } else {
                            return Err(Error::KeyError(key_err));
                        }
                    }
                    Some(err) => return Err(err),
                    None => unreachable!(),
                },
                Err(err) => return Err(err),
            }
        }
    }

    async fn commit_secondary(self, commit_version: Timestamp) -> Result<()> {
        debug!(
            start_ts = self.start_version.version(),
            mutations = self.mutations.len();
            "committing secondary keys"
        );
        let start_version = self.start_version.clone();
        let mutations_len = self.mutations.len();
        let primary_only = mutations_len == 1;
        #[cfg(not(feature = "integration-tests"))]
        let mutations = self.mutations.into_iter();

        #[cfg(feature = "integration-tests")]
        let mutations = self.mutations.into_iter().take({
            // Truncate mutation to a new length as `percent/100`.
            // Return error when truncate to zero.
            let fp = || -> Result<usize> {
                #[allow(unused_mut)]
                let mut new_len = mutations_len;
                fail_point!("before-commit-secondary", |percent| {
                    let percent = percent.unwrap().parse::<usize>().unwrap();
                    new_len = mutations_len * percent / 100;
                    if new_len == 0 {
                        Err(Error::StringError(
                            "failpoint: before-commit-secondary return error".to_owned(),
                        ))
                    } else {
                        debug!(
                            old_len = mutations_len,
                            new_len = new_len;
                            "failpoint: before-commit-secondary truncate mutation"
                        );
                        Ok(new_len)
                    }
                });
                Ok(new_len)
            };
            fp()?
        });

        let req = if self.options.async_commit {
            let keys = mutations.map(|m| m.key.into());
            new_commit_request(keys, start_version.clone(), commit_version)
        } else if primary_only {
            return Ok(());
        } else {
            let primary_key = self.primary_key.unwrap();
            let keys = mutations
                .map(|m| m.key.into())
                .filter(|key| &primary_key != key);
            new_commit_request(keys, start_version.clone(), commit_version)
        };
        // client-go commits secondaries in the background with `c.store.Ctx()` (`2pc.go:1045`,
        // `:2005`) — never intercepted.
        let plan = PlanBuilder::new(self.rpc, self.keyspace, req)
            .resolve_lock(
                start_version,
                self.options.retry_options.lock_backoff,
                self.keyspace,
            )
            .retry_multi_region(self.options.retry_options.region_backoff)
            .extract_error()
            .plan();
        plan.execute().await?;
        Ok(())
    }

    // go: client-go transaction.twoPhaseCommitter.cleanupMutations L3
    /// Roll back the transaction.
    ///
    /// `prewritten` must be `true` when the transaction has already started
    /// committing (its prewrite may have placed 2PC locks). A pessimistic
    /// transaction that has been prewritten holds `Put`/`Delete` (2PC) locks,
    /// which `PessimisticRollback` cannot remove — it only clears
    /// `LockType::Pessimistic` locks and would silently leave the prewrite locks
    /// behind. Those are rolled back with `BatchRollback` (as the optimistic
    /// path and client-go's commit cleanup do), which rolls back by `start_ts`
    /// regardless of lock type. Only a pessimistic transaction that has *not*
    /// been prewritten (locks still pessimistic) uses the narrower
    /// `PessimisticRollback`.
    async fn rollback(self, prewritten: bool) -> Result<()> {
        debug!(
            start_ts = self.start_version.version(),
            prewritten = prewritten;
            "rolling back (2pc)"
        );
        fail_point!("before-rollback", |_| {
            Err(Error::StringError(
                "failpoint: before-rollback return error".to_owned(),
            ))
        });
        // Exclude `Op::CheckNotExists` (no lock is ever placed on TiKV for it).
        let rollback_keys: Vec<Key> = self
            .mutations
            .into_iter()
            .filter(|m| m.op != kvrpcpb::Op::CheckNotExists as i32)
            .map(|mutation| mutation.key.into())
            .collect();
        if rollback_keys.is_empty() {
            return Ok(());
        }
        let start_version = self.start_version.clone();
        let region_backoff = self.options.retry_options.region_backoff.clone();
        let rpc = self.rpc;
        let keyspace = self.keyspace;
        let rpc_target_observer = self.rpc_target_observer;
        let rpc_trace_observer = self.rpc_trace_observer;
        let source_stmt = self.source_stmt;
        match self.options.kind {
            TransactionKind::Pessimistic(for_update_ts) if !prewritten => {
                // go: client-go transaction.KVTxn.rollbackPessimisticLocks L2
                // Skip ResolveLocks and ignore PessimisticRollbackResponse.errors
                // (`client-go` `pessimistic.go:650-663`).
                let mut req = new_pessimistic_rollback_request(
                    rollback_keys.into_iter(),
                    start_version,
                    for_update_ts,
                );
                req.context
                    .get_or_insert_with(Default::default)
                    .max_execution_duration_ms = MAX_WRITE_EXECUTION_TIME_MS;
                let plan = PlanBuilder::new(rpc, keyspace, req)
                    .rpc_target_observer(rpc_target_observer)
                    .rpc_trace_observer(rpc_trace_observer)
                    .source_stmt(source_stmt)
                    .retry_multi_region(region_backoff)
                    .plan();
                plan.execute().await?;
            }
            // Optimistic, or pessimistic after prewrite: BatchRollback clears
            // both pessimistic and 2PC locks by start_ts.
            _ => {
                // go: client-go transaction.actionCleanup.handleSingleBatch L3
                // Roll back the primary key synchronously FIRST (`client-go` `2pc.go:1028-1034`,
                // `cleanup.go:64-104`) without ResolveLocks. If the primary fails (for example,
                // already committed), abort immediately without touching secondaries so we never
                // break transaction atomicity.
                let (primary_keys, secondary_keys): (Vec<Key>, Vec<Key>) = match &self.primary_key {
                    Some(pk) => rollback_keys.into_iter().partition(|k| k == pk),
                    None => (Vec::new(), rollback_keys),
                };
                if !primary_keys.is_empty() {
                    let mut req =
                        new_batch_rollback_request(primary_keys.into_iter(), start_version.clone());
                    req.context
                        .get_or_insert_with(Default::default)
                        .max_execution_duration_ms = MAX_WRITE_EXECUTION_TIME_MS;
                    // client-go cleanup uses `c.store.Ctx()` (`2pc.go:1639`) — never intercepted.
                    let plan = PlanBuilder::new(rpc.clone(), keyspace, req)
                        .retry_multi_region(region_backoff.clone())
                        .extract_error()
                        .plan();
                    plan.execute().await?;
                }
                if !secondary_keys.is_empty() {
                    let mut req =
                        new_batch_rollback_request(secondary_keys.into_iter(), start_version);
                    req.context
                        .get_or_insert_with(Default::default)
                        .max_execution_duration_ms = MAX_WRITE_EXECUTION_TIME_MS;
                    // client-go cleanup uses `c.store.Ctx()` (`2pc.go:1639`) — never intercepted.
                    let plan = PlanBuilder::new(rpc, keyspace, req)
                        .retry_multi_region(region_backoff)
                        .extract_error()
                        .plan();
                    plan.execute().await?;
                }
            }
        }
        Ok(())
    }

    // go: client-go transaction.txnLockTTL L2
    fn calc_txn_lock_ttl(&mut self) -> u64 {
        let mut lock_ttl = DEFAULT_LOCK_TTL;
        if self.write_size > TXN_COMMIT_BATCH_SIZE {
            let size_mb = self.write_size as f64 / 1024.0 / 1024.0;
            lock_ttl = (TTL_FACTOR * size_mb.sqrt()) as u64;
            lock_ttl = lock_ttl.clamp(DEFAULT_LOCK_TTL, MAX_TTL);
        }
        lock_ttl
    }
}

/// Is the outcome of a commit-point request unknown?
///
/// Two ways to lose certainty: we failed to receive a response (a gRPC error — the
/// analogue of client-go's `sender.GetRPCError()`, which records *any* error from the
/// RPC call: status errors and connection failures alike), or we received one and the
/// server itself reported the raft apply outcome unknown
/// (`errorpb.UndeterminedResult`). Note `Error::GrpcAPI` is the variant every KV RPC
/// dispatch failure takes since the tonic migration; `Error::Grpc` is only connection
/// establishment.
///
/// A budget that ran out on such an error reports it inside [`Error::BackoffExhausted`]; the
/// outcome is still unknown, so the last error is what is classified ([`Error::root`]).
fn is_commit_outcome_unknown(e: &Error) -> bool {
    let e = e.root();
    crate::request::plan::is_grpc_error(e) || crate::request::plan::is_undetermined_region_error(e)
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
#[repr(u8)]
enum TransactionStatus {
    /// The transaction is read-only [`Snapshot`](super::Snapshot), no need to commit or rollback or panic on drop.
    ReadOnly = 0,
    /// The transaction have not been committed or rolled back.
    Active = 1,
    /// The transaction has committed.
    Committed = 2,
    /// The transaction has tried to commit. Only `commit` is allowed.
    StartedCommit = 3,
    /// The transaction has rolled back.
    Rolledback = 4,
    /// The transaction has tried to rollback. Only `rollback` is allowed.
    StartedRollback = 5,
    /// The transaction has been dropped.
    Dropped = 6,
}

impl From<u8> for TransactionStatus {
    fn from(num: u8) -> Self {
        match num {
            0 => TransactionStatus::ReadOnly,
            1 => TransactionStatus::Active,
            2 => TransactionStatus::Committed,
            3 => TransactionStatus::StartedCommit,
            4 => TransactionStatus::Rolledback,
            5 => TransactionStatus::StartedRollback,
            6 => TransactionStatus::Dropped,
            _ => panic!("Unknown transaction status {}", num),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::io;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::time::Duration;

    use fail::FailScenario;

    use crate::mock::MockKvClient;
    use crate::mock::MockPdClient;
    use crate::pd::PdClient;
    use crate::proto::kvrpcpb;
    use crate::proto::pdpb::Timestamp;
    use crate::request::Keyspace;
    use crate::transaction::HeartbeatOption;
    use crate::TimestampExt;
    use crate::Transaction;
    use crate::TransactionOptions;

    #[rstest::rstest]
    #[case(Keyspace::Disable)]
    #[case(Keyspace::Enable { keyspace_id: 0 })]
    #[tokio::test]
    async fn test_optimistic_heartbeat(#[case] keyspace: Keyspace) -> Result<(), io::Error> {
        let scenario = FailScenario::setup();
        fail::cfg("after-prewrite", "sleep(1500)").unwrap();
        let heartbeats = Arc::new(AtomicUsize::new(0));
        let heartbeats_cloned = heartbeats.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.downcast_ref::<kvrpcpb::TxnHeartBeatRequest>().is_some() {
                    heartbeats_cloned.fetch_add(1, Ordering::SeqCst);
                    Ok(Box::<kvrpcpb::TxnHeartBeatResponse>::default() as Box<dyn Any>)
                } else if req.downcast_ref::<kvrpcpb::PrewriteRequest>().is_some() {
                    Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>)
                } else {
                    Ok(Box::<kvrpcpb::CommitResponse>::default() as Box<dyn Any>)
                }
            },
        )));
        let key1 = "key1".to_owned();
        let mut heartbeat_txn = Transaction::new(
            Timestamp::default(),
            pd_client,
            TransactionOptions::new_optimistic()
                .heartbeat_option(HeartbeatOption::FixedTime(Duration::from_secs(1))),
            keyspace,
        );
        heartbeat_txn.put(key1.clone(), "foo").await.unwrap();
        let heartbeat_txn_handle = tokio::task::spawn_blocking(move || {
            assert!(futures::executor::block_on(heartbeat_txn.commit()).is_ok())
        });
        assert_eq!(heartbeats.load(Ordering::SeqCst), 0);
        heartbeat_txn_handle.await.unwrap();
        assert_eq!(heartbeats.load(Ordering::SeqCst), 1);
        scenario.teardown();
        Ok(())
    }

    #[rstest::rstest]
    #[case(Keyspace::Disable)]
    #[case(Keyspace::Enable { keyspace_id: 0 })]
    #[tokio::test]
    async fn test_pessimistic_heartbeat(#[case] keyspace: Keyspace) -> Result<(), io::Error> {
        let heartbeats = Arc::new(AtomicUsize::new(0));
        let heartbeats_cloned = heartbeats.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.downcast_ref::<kvrpcpb::TxnHeartBeatRequest>().is_some() {
                    heartbeats_cloned.fetch_add(1, Ordering::SeqCst);
                    Ok(Box::<kvrpcpb::TxnHeartBeatResponse>::default() as Box<dyn Any>)
                } else if req.downcast_ref::<kvrpcpb::PrewriteRequest>().is_some() {
                    Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>)
                } else if req
                    .downcast_ref::<kvrpcpb::PessimisticLockRequest>()
                    .is_some()
                {
                    Ok(Box::<kvrpcpb::PessimisticLockResponse>::default() as Box<dyn Any>)
                } else {
                    Ok(Box::<kvrpcpb::CommitResponse>::default() as Box<dyn Any>)
                }
            },
        )));
        let key1 = "key1".to_owned();
        let mut heartbeat_txn = Transaction::new(
            Timestamp::default(),
            pd_client,
            TransactionOptions::new_pessimistic()
                .heartbeat_option(HeartbeatOption::FixedTime(Duration::from_secs(1))),
            keyspace,
        );
        heartbeat_txn.put(key1.clone(), "foo").await.unwrap();
        assert_eq!(heartbeats.load(Ordering::SeqCst), 0);
        tokio::time::sleep(tokio::time::Duration::from_millis(1500)).await;
        assert_eq!(heartbeats.load(Ordering::SeqCst), 1);
        let heartbeat_txn_handle = tokio::spawn(async move {
            assert!(heartbeat_txn.commit().await.is_ok());
        });
        heartbeat_txn_handle.await.unwrap();
        Ok(())
    }

    #[tokio::test]
    async fn commit_logs_start_ts() {
        let start = crate::util::log::test_logger::checkpoint();

        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |req: &dyn Any| {
                if req.downcast_ref::<kvrpcpb::PrewriteRequest>().is_some() {
                    Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>)
                } else {
                    Ok(Box::<kvrpcpb::CommitResponse>::default() as Box<dyn Any>)
                }
            },
        )));

        // A unique start_ts so the assertion cannot be satisfied by any other
        // test's log records if the process is shared (e.g. plain `cargo test`).
        let start_ts = 424242;
        let mut txn = Transaction::new(
            Timestamp::from_version(start_ts),
            pd_client,
            TransactionOptions::new_optimistic(),
            Keyspace::Disable,
        );
        txn.put("key1".to_owned(), "value").await.unwrap();
        txn.commit().await.unwrap();

        let logs = crate::util::log::test_logger::since(start);
        assert!(
            logs.iter()
                .any(|record| record.kv("start_ts") == Some(&start_ts.to_string())),
            "expected a lifecycle log carrying start_ts={start_ts} KV; captured: {logs:?}"
        );
    }

    #[test]
    fn commit_outcome_unknown_errors_are_recognized() {
        use super::is_commit_outcome_unknown;

        // The case an `Error::Grpc`-only match would miss: every KV RPC dispatch
        // failure is `Error::GrpcAPI` since the tonic migration.
        assert!(is_commit_outcome_unknown(&crate::Error::GrpcAPI(
            tonic::Status::unavailable("no response received")
        )));
        // The server received the request but reports the raft apply outcome unknown.
        assert!(is_commit_outcome_unknown(&crate::Error::RegionError(
            Box::new(crate::proto::errorpb::Error {
                undetermined_result: Some(crate::proto::errorpb::UndeterminedResult::default()),
                ..Default::default()
            })
        )));
        // Determinate failures stay plain failures.
        assert!(!is_commit_outcome_unknown(&crate::Error::StringError(
            "rejected".to_owned()
        )));
        assert!(!is_commit_outcome_unknown(&crate::Error::RegionError(
            Box::new(crate::proto::errorpb::Error {
                server_is_busy: Some(crate::proto::errorpb::ServerIsBusy::default()),
                ..Default::default()
            })
        )));
    }

    /// A point get at `u64::MAX`: high priority, no TSO for the read itself; the first lock
    /// of a live transaction for which TiKV answers `MinCommitTsPushed` is bypassed through
    /// `resolved_locks`, and a later lock of another transaction is bypassed outright.
    /// R1 (#101): a transaction met through a lock is put into the snapshot's lock hints
    /// (here `canAccess`: committed at 5, before the read at 10), and every later get and
    /// batch get of the same snapshot sends them (client-go `KVSnapshot.resolvedLocks` /
    /// `committedLocks`).
    #[tokio::test]
    async fn snapshot_reads_share_lock_hints() {
        let contexts = Arc::new(Mutex::new(Vec::<(Vec<u64>, Vec<u64>)>::new()));
        let contexts_captured = contexts.clone();
        let gets = AtomicUsize::new(0);
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                let ctx = |c: &Option<kvrpcpb::Context>| {
                    let c = c.as_ref().unwrap();
                    (c.resolved_locks.clone(), c.committed_locks.clone())
                };
                if let Some(req) = req.downcast_ref::<kvrpcpb::GetRequest>() {
                    contexts_captured.lock().unwrap().push(ctx(&req.context));
                    let locked =
                        (gets.fetch_add(1, Ordering::SeqCst) == 0).then(|| kvrpcpb::LockInfo {
                            key: b"k".to_vec(),
                            primary_lock: b"p".to_vec(),
                            lock_version: 3,
                            lock_ttl: 3000,
                            ..Default::default()
                        });
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        error: locked.map(|l| {
                            Box::new(kvrpcpb::KeyError {
                                locked: Some(l),
                                ..Default::default()
                            })
                        }),
                        value: b"v".to_vec(),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                    contexts_captured.lock().unwrap().push(ctx(&req.context));
                    return Ok(Box::<kvrpcpb::BatchGetResponse>::default() as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    assert_eq!(req.caller_start_ts, 10);
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 5,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::ResolveLockRequest>() {
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected request {:?}", req.type_id());
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::from_version(10),
            pd_client,
            TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        );
        assert_eq!(txn.get(b"k".to_vec()).await.unwrap(), Some(b"v".to_vec()));
        assert_eq!(txn.get(b"k2".to_vec()).await.unwrap(), Some(b"v".to_vec()));
        assert_eq!(
            txn.batch_get(vec![b"k3".to_vec()]).await.unwrap().count(),
            0
        );
        assert_eq!(
            *contexts.lock().unwrap(),
            vec![
                (vec![], vec![]),
                // The retry of the first get, then the snapshot's later reads.
                (vec![], vec![3]),
                (vec![], vec![3]),
                (vec![], vec![3]),
            ]
        );
    }

    /// A mock cluster for the low-resolution timestamp tests (R7, #8 review): one key whose
    /// lock (transaction 7) TiKV rolls back once a CheckTxnStatus carries a `current_ts` at or
    /// past `rollback_from` (physical ms), and whose Get is locked until then. The PD clock
    /// is `tso(n)` for the n-th TSO fetch.
    fn low_res_cluster(
        lock_physical: i64,
        lock_ttl: u64,
        rollback_from: i64,
        tso: impl Fn(usize) -> i64 + Send + Sync + 'static,
    ) -> (Arc<MockPdClient>, Arc<AtomicUsize>) {
        let rolled_back = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let tso_fetches = Arc::new(AtomicUsize::new(0));
        let fetches = tso_fetches.clone();
        let lock = kvrpcpb::LockInfo {
            key: b"k".to_vec(),
            primary_lock: b"p".to_vec(),
            lock_version: Timestamp {
                physical: lock_physical,
                ..Default::default()
            }
            .version(),
            lock_ttl,
            txn_size: 100,
            ..Default::default()
        };
        let pd = MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            if req.is::<kvrpcpb::GetRequest>() {
                let locked = !rolled_back.load(Ordering::SeqCst);
                return Ok(Box::new(kvrpcpb::GetResponse {
                    error: locked.then(|| {
                        Box::new(kvrpcpb::KeyError {
                            locked: Some(lock.clone()),
                            ..Default::default()
                        })
                    }),
                    value: b"v".to_vec(),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if let Some(req) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                if Timestamp::from_version(req.current_ts).physical >= rollback_from {
                    rolled_back.store(true, Ordering::SeqCst);
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        action: kvrpcpb::Action::TtlExpireRollback as i32,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                    lock_ttl,
                    lock_info: Some(lock.clone()),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::ResolveLockRequest>() {
                return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
            }
            panic!("unexpected request {:?}", req.type_id());
        }))
        .with_timestamp_hook(move || Timestamp {
            physical: tso(fetches.fetch_add(1, Ordering::SeqCst)),
            ..Default::default()
        });
        (Arc::new(pd), tso_fetches)
    }

    /// #8 review: the last TSO is 1 s old and the lock expires 1 ms after it, so every round
    /// sees 1 ms left. The lock backoff (16 attempts) is charged in sleep time, so the read
    /// keeps waiting until the low-resolution timestamp is refreshed (after 2 s) and the lock
    /// is rolled back, as client-go does. Charging one attempt per capped sleep failed after
    /// ~16 ms with `ResolveLockError`.
    #[tokio::test(start_paused = true)]
    async fn max_ts_get_survives_a_stale_low_resolution_ts() {
        let start = tokio::time::Instant::now();
        let (pd, _) = low_res_cluster(500, 501, 1001, move |_| {
            1000 + start.elapsed().as_millis() as i64
        });
        // An earlier read fetched a TSO (physical 1000); 1 s passes.
        pd.clone().get_timestamp().await.unwrap();
        tokio::time::advance(Duration::from_secs(1)).await;
        let mut txn = Transaction::new(
            Timestamp::from_version(u64::MAX),
            pd,
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(crate::RetryOptions::new(
                    crate::Backoff::no_jitter_backoff(2, 500, 10),
                    crate::Backoff::no_jitter_backoff(2, 500, 16),
                )),
            Keyspace::Disable,
        );
        assert_eq!(txn.get(b"k".to_vec()).await.unwrap(), Some(b"v".to_vec()));
        // It waited for the refresh (the low-resolution timestamp's 2 s), not longer.
        let waited = start.elapsed();
        assert!(waited >= Duration::from_secs(2), "{waited:?}");
        assert!(waited < Duration::from_secs(3), "{waited:?}");
    }

    /// #8 review: when the low-resolution timestamp says the lock has expired but TiKV (with
    /// that timestamp) still reports it live, the retry is immediate; the second such retry
    /// first refreshes the timestamp with a TSO (and sleeps 1 ms), which lets TiKV roll the
    /// lock back. A lock backoff of a single 1 ms step is enough.
    #[tokio::test(start_paused = true)]
    async fn max_ts_get_refreshes_the_ts_when_stuck_at_expiry() {
        // TSO fetches: 1000, 2000, ...; the lock expired at 999 by its TTL, but TiKV only
        // rolls it back from 2000 on.
        let (pd, tso_fetches) = low_res_cluster(500, 499, 2000, |n| 1000 + 1000 * n as i64);
        pd.clone().get_timestamp().await.unwrap();
        let mut txn = Transaction::new(
            Timestamp::from_version(u64::MAX),
            pd,
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(crate::RetryOptions::new(
                    crate::Backoff::no_jitter_backoff(2, 500, 10),
                    crate::Backoff::no_jitter_backoff(1, 1, 1),
                )),
            Keyspace::Disable,
        );
        assert_eq!(txn.get(b"k".to_vec()).await.unwrap(), Some(b"v".to_vec()));
        assert_eq!(tso_fetches.load(Ordering::SeqCst), 2);
    }

    /// #8 review (non-blocking): if TiKV keeps a lock live even with fresh timestamps while
    /// every round sees no time left, the read neither spins nor waits forever: each refresh
    /// round sleeps 1 ms charged to the lock backoff, so it gives up once the budget's worth
    /// of rounds is spent (here 3 steps of 2 ms → 6 refresh rounds, 12 rounds in all).
    #[tokio::test(start_paused = true)]
    async fn max_ts_get_gives_up_when_stuck_at_expiry_forever() {
        // TiKV never rolls the lock back (rollback_from is out of reach).
        let (pd, tso_fetches) = low_res_cluster(500, 499, i64::MAX, |n| 1000 + 1000 * n as i64);
        pd.clone().get_timestamp().await.unwrap();
        let mut txn = Transaction::new(
            Timestamp::from_version(u64::MAX),
            pd,
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(crate::RetryOptions::new(
                    crate::Backoff::no_jitter_backoff(2, 500, 10),
                    crate::Backoff::no_jitter_backoff(2, 2, 3),
                )),
            Keyspace::Disable,
        );
        let err = txn.get(b"k".to_vec()).await.unwrap_err();
        assert!(matches!(err, crate::Error::ResolveLockError(_)), "{err:?}");
        // The initial fetch plus one per refresh round.
        assert_eq!(tso_fetches.load(Ordering::SeqCst), 1 + 6);
    }

    #[tokio::test]
    async fn get_at_max_ts_bypasses_uncommitted_locks() {
        let gets = Arc::new(Mutex::new(Vec::<kvrpcpb::GetRequest>::new()));
        let gets_captured = gets.clone();
        let lock = |txn: u64| kvrpcpb::LockInfo {
            key: b"k".to_vec(),
            primary_lock: b"p".to_vec(),
            lock_version: txn,
            lock_ttl: 3000,
            lock_type: kvrpcpb::Op::Put as i32,
            ..Default::default()
        };
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::GetRequest>() {
                    let mut gets = gets_captured.lock().unwrap();
                    gets.push(req.clone());
                    let locked = match gets.len() {
                        1 => Some(lock(10)),
                        2 => Some(lock(20)),
                        _ => None,
                    };
                    let resp = kvrpcpb::GetResponse {
                        error: locked.map(|l| {
                            Box::new(kvrpcpb::KeyError {
                                locked: Some(l),
                                ..Default::default()
                            })
                        }),
                        value: b"v".to_vec(),
                        ..Default::default()
                    };
                    return Ok(Box::new(resp) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    assert_eq!(req.caller_start_ts, u64::MAX);
                    assert_eq!(req.lock_ts, 10);
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        lock_ttl: 3000,
                        lock_info: Some(lock(10)),
                        action: kvrpcpb::Action::MinCommitTsPushed as i32,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                panic!("unexpected request {:?}", req.type_id());
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::from_version(u64::MAX),
            pd_client,
            TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        );
        assert_eq!(txn.get(b"k".to_vec()).await.unwrap(), Some(b"v".to_vec()));
        let gets = gets.lock().unwrap();
        assert_eq!(gets.len(), 3);
        for g in gets.iter() {
            assert_eq!(g.version, u64::MAX);
            let ctx = g.context.as_ref().unwrap();
            assert_eq!(ctx.priority, kvrpcpb::CommandPri::High as i32);
        }
        assert!(gets[0].context.as_ref().unwrap().resolved_locks.is_empty());
        assert_eq!(gets[1].context.as_ref().unwrap().resolved_locks, vec![10]);
        assert_eq!(
            gets[2].context.as_ref().unwrap().resolved_locks,
            vec![10, 20]
        );
    }

    /// The caller's retry budget, for P0-1 tests: 48 region attempts of 1 ms (tidb-rs uses
    /// 48 attempts, ~20.5 s), so that more than `DEFAULT_REGION_BACKOFF`'s 10 retries fit.
    fn wide_region_budget() -> TransactionOptions {
        TransactionOptions::new_optimistic().retry_options(crate::RetryOptions::new(
            crate::Backoff::no_jitter_backoff(1, 1, 48),
            crate::Backoff::no_jitter_backoff(1, 1, 16),
        ))
    }

    fn region_not_initialized() -> crate::proto::errorpb::Error {
        crate::proto::errorpb::Error {
            region_not_initialized: Some(crate::proto::errorpb::RegionNotInitialized::default()),
            ..Default::default()
        }
    }

    fn region_not_found() -> crate::proto::errorpb::Error {
        crate::proto::errorpb::Error {
            region_not_found: Some(crate::proto::errorpb::RegionNotFound::default()),
            ..Default::default()
        }
    }

    /// P0-1 (tidb-rs `client-go-parity.md` §9): a point get, at a TSO or at MaxTS, retries
    /// region errors on the caller's `RetryOptions::region_backoff`, as client-go's snapshot
    /// uses its own 20 s `Backoffer` (`getMaxBackoff`, txnsnapshot/snapshot.go:698). With the
    /// hardcoded `DEFAULT_REGION_BACKOFF` (10 attempts, ~1.5 s) 15 region errors in a row
    /// failed the read; this is what a TiKV killed under load produced (tools/ab/faults
    /// kill_tikv).
    #[rstest::rstest]
    #[case::tso(100)]
    #[case::max_ts(u64::MAX)]
    #[tokio::test]
    async fn test_point_get_uses_callers_region_budget(#[case] read_ts: u64) {
        let gets = Arc::new(AtomicUsize::new(0));
        let gets_cloned = gets.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                assert!(req.downcast_ref::<kvrpcpb::GetRequest>().is_some());
                let n = gets_cloned.fetch_add(1, Ordering::SeqCst);
                let resp = if n < 15 {
                    kvrpcpb::GetResponse {
                        region_error: Some(Box::new(region_not_initialized())),
                        ..Default::default()
                    }
                } else {
                    kvrpcpb::GetResponse {
                        value: b"v".to_vec(),
                        ..Default::default()
                    }
                };
                Ok(Box::new(resp) as Box<dyn Any>)
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::from_version(read_ts),
            pd_client,
            wide_region_budget(),
            Keyspace::Disable,
        );
        assert_eq!(txn.get(b"k".to_vec()).await.unwrap(), Some(b"v".to_vec()));
        assert_eq!(gets.load(Ordering::SeqCst), 16);
        txn.rollback().await.unwrap();
    }

    /// P0-1: the lock resolution of a point get retries its own requests (here
    /// CheckTxnStatus) on the caller's region budget too: client-go resolves with the read's
    /// `Backoffer` (`ResolveLocks(bo, ..)`).
    #[tokio::test]
    async fn test_point_get_lock_resolution_uses_callers_region_budget() {
        let checks = Arc::new(AtomicUsize::new(0));
        let checks_cloned = checks.clone();
        let gets = Arc::new(AtomicUsize::new(0));
        let gets_cloned = gets.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.downcast_ref::<kvrpcpb::GetRequest>().is_some() {
                    let resp = if gets_cloned.fetch_add(1, Ordering::SeqCst) == 0 {
                        kvrpcpb::GetResponse {
                            error: Some(Box::new(kvrpcpb::KeyError {
                                locked: Some(kvrpcpb::LockInfo {
                                    key: b"k".to_vec(),
                                    primary_lock: b"k".to_vec(),
                                    lock_version: 50,
                                    lock_ttl: 3000,
                                    ..Default::default()
                                }),
                                ..Default::default()
                            })),
                            ..Default::default()
                        }
                    } else {
                        kvrpcpb::GetResponse {
                            value: b"v".to_vec(),
                            ..Default::default()
                        }
                    };
                    Ok(Box::new(resp) as Box<dyn Any>)
                } else if req
                    .downcast_ref::<kvrpcpb::CheckTxnStatusRequest>()
                    .is_some()
                {
                    let resp = if checks_cloned.fetch_add(1, Ordering::SeqCst) < 15 {
                        kvrpcpb::CheckTxnStatusResponse {
                            region_error: Some(Box::new(region_not_initialized())),
                            ..Default::default()
                        }
                    } else {
                        // Committed at 60, before the read at 100: read through it.
                        kvrpcpb::CheckTxnStatusResponse {
                            commit_version: 60,
                            action: kvrpcpb::Action::NoAction as i32,
                            ..Default::default()
                        }
                    };
                    Ok(Box::new(resp) as Box<dyn Any>)
                } else if req.downcast_ref::<kvrpcpb::ResolveLockRequest>().is_some() {
                    Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>)
                } else {
                    panic!("unexpected request");
                }
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            wide_region_budget(),
            Keyspace::Disable,
        );
        assert_eq!(txn.get(b"k".to_vec()).await.unwrap(), Some(b"v".to_vec()));
        assert_eq!(checks.load(Ordering::SeqCst), 16);
        assert_eq!(gets.load(Ordering::SeqCst), 2);
        txn.rollback().await.unwrap();
    }

    /// client-go's budget for a read: `Backoff::time_budget(20 000)` for both region errors
    /// and lock waits, as tidb-rs sets it (P0-1b).
    fn go_budget() -> TransactionOptions {
        let budget = crate::Backoff::time_budget(20_000);
        TransactionOptions::new_optimistic()
            .retry_options(crate::RetryOptions::new(budget.clone(), budget))
    }

    /// P0-1b: ServerIsBusy is waited for as client-go does (2–10 s steps, not charged to the
    /// 20 s budget, config/retry/config.go:144). 60 in a row take minutes and would exhaust
    /// any attempt-counted budget; the read still succeeds.
    #[tokio::test(start_paused = true)]
    async fn test_point_get_waits_out_server_busy() {
        let gets = Arc::new(AtomicUsize::new(0));
        let gets_cloned = gets.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                assert!(req.downcast_ref::<kvrpcpb::GetRequest>().is_some());
                let resp = if gets_cloned.fetch_add(1, Ordering::SeqCst) < 60 {
                    kvrpcpb::GetResponse {
                        region_error: Some(Box::new(crate::proto::errorpb::Error {
                            server_is_busy: Some(crate::proto::errorpb::ServerIsBusy {
                                reason: "busy".to_owned(),
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }
                } else {
                    kvrpcpb::GetResponse {
                        value: b"v".to_vec(),
                        ..Default::default()
                    }
                };
                Ok(Box::new(resp) as Box<dyn Any>)
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            go_budget(),
            Keyspace::Disable,
        );
        let start = tokio::time::Instant::now();
        assert_eq!(txn.get(b"k".to_vec()).await.unwrap(), Some(b"v".to_vec()));
        assert_eq!(gets.load(Ordering::SeqCst), 61);
        // 2 + 4 + 8 s steps, then 10 s ones, each at least half (equal jitter).
        assert!(
            start.elapsed() > Duration::from_secs(200),
            "{:?}",
            start.elapsed()
        );
        txn.rollback().await.unwrap();
    }

    /// P0-1b: a read and its lock resolution draw from one budget, as client-go's `bo`. Here
    /// the read spends most of it on region errors, then meets a lock whose CheckTxnStatus
    /// keeps failing: the read gives up once the shared 20 s are spent, instead of the
    /// resolution starting a budget of its own (Lucky's "budgets multiply" on client-rust#11).
    #[tokio::test(start_paused = true)]
    async fn test_point_get_and_its_lock_resolution_share_the_budget() {
        let gets = Arc::new(AtomicUsize::new(0));
        let gets_cloned = gets.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.downcast_ref::<kvrpcpb::GetRequest>().is_some() {
                    // 30 region errors: 510 ms + 22 × 500 ms (11.5 s) of the 20 s.
                    let resp = if gets_cloned.fetch_add(1, Ordering::SeqCst) < 30 {
                        kvrpcpb::GetResponse {
                            region_error: Some(Box::new(crate::proto::errorpb::Error {
                                region_not_found: Some(Default::default()),
                                ..Default::default()
                            })),
                            ..Default::default()
                        }
                    } else {
                        kvrpcpb::GetResponse {
                            error: Some(Box::new(kvrpcpb::KeyError {
                                locked: Some(kvrpcpb::LockInfo {
                                    key: b"k".to_vec(),
                                    primary_lock: b"k".to_vec(),
                                    lock_version: 50,
                                    lock_ttl: 3000,
                                    ..Default::default()
                                }),
                                ..Default::default()
                            })),
                            ..Default::default()
                        }
                    };
                    Ok(Box::new(resp) as Box<dyn Any>)
                } else if req
                    .downcast_ref::<kvrpcpb::CheckTxnStatusRequest>()
                    .is_some()
                {
                    Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        region_error: Some(Box::new(region_not_initialized())),
                        ..Default::default()
                    }) as Box<dyn Any>)
                } else {
                    panic!("unexpected request");
                }
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            go_budget(),
            Keyspace::Disable,
        );
        let start = tokio::time::Instant::now();
        assert!(txn.get(b"k".to_vec()).await.is_err());
        // The budget's 20 s plus at most one last regionNotInitialized step (1 s); a separate
        // budget for the resolution would have added another 20 s.
        assert!(
            start.elapsed() < Duration::from_secs(21),
            "{:?}",
            start.elapsed()
        );
        txn.rollback().await.unwrap();
    }

    /// What the first attempt of a point get meets, for the comparison below.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum FirstAttempt {
        Value,
        NotFound,
        RegionError,
        NotLeader,
        Lock,
        KeyError,
        TransportError,
        NoRegion,
        NoStore,
    }

    /// Run a point get whose first attempt meets `first`; everything after it succeeds. Returns
    /// the result and, in order, every request sent (kind, store) and every cache update.
    /// `through_plan`: a trace observer makes the first attempt go through the retry plan.
    async fn point_get_events(
        first: FirstAttempt,
        read_ts: u64,
        through_plan: bool,
    ) -> (String, Vec<String>) {
        use crate::mock::MockPdClient as Pd;

        let events = Arc::new(Mutex::new(Vec::<String>::new()));
        let sends = Arc::new(AtomicUsize::new(0));
        let client = |store: u64| {
            let (events, sends) = (events.clone(), sends.clone());
            MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::GetRequest>() {
                    let ctx = req.context.as_ref().unwrap();
                    events.lock().unwrap().push(format!(
                        "get v={} store={store} region={} peer={:?} resolved={:?}",
                        req.version, ctx.region_id, ctx.peer, ctx.resolved_locks
                    ));
                    let ok = kvrpcpb::GetResponse {
                        value: b"v".to_vec(),
                        ..Default::default()
                    };
                    if sends.fetch_add(1, Ordering::SeqCst) > 0 {
                        return Ok(Box::new(ok) as Box<dyn Any>);
                    }
                    let resp = match first {
                        FirstAttempt::NotFound => kvrpcpb::GetResponse {
                            not_found: true,
                            ..Default::default()
                        },
                        FirstAttempt::RegionError => kvrpcpb::GetResponse {
                            region_error: Some(Box::new(region_not_found())),
                            ..Default::default()
                        },
                        FirstAttempt::NotLeader => kvrpcpb::GetResponse {
                            region_error: Some(Box::new(crate::proto::errorpb::Error {
                                not_leader: Some(crate::proto::errorpb::NotLeader {
                                    region_id: 2,
                                    leader: Some(crate::proto::metapb::Peer {
                                        id: 9,
                                        store_id: 43,
                                        ..Default::default()
                                    }),
                                }),
                                ..Default::default()
                            })),
                            ..Default::default()
                        },
                        FirstAttempt::Lock => kvrpcpb::GetResponse {
                            error: Some(Box::new(kvrpcpb::KeyError {
                                locked: Some(kvrpcpb::LockInfo {
                                    key: b"k".to_vec(),
                                    primary_lock: b"k".to_vec(),
                                    lock_version: 50,
                                    lock_ttl: 3000,
                                    ..Default::default()
                                }),
                                ..Default::default()
                            })),
                            ..Default::default()
                        },
                        FirstAttempt::KeyError => kvrpcpb::GetResponse {
                            error: Some(Box::new(kvrpcpb::KeyError {
                                abort: "aborted".to_owned(),
                                ..Default::default()
                            })),
                            ..Default::default()
                        },
                        FirstAttempt::TransportError => {
                            return Err(crate::Error::GrpcAPI(tonic::Status::unavailable("down")))
                        }
                        _ => ok,
                    };
                    return Ok(Box::new(resp) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    events.lock().unwrap().push("check txn".to_owned());
                    // Committed at 60, before the read: read through it.
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 60,
                        action: kvrpcpb::Action::NoAction as i32,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                assert!(req.is::<kvrpcpb::ResolveLockRequest>());
                Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>)
            })
        };
        // The region cache: the leader the client learned, if any.
        let leader = Arc::new(Mutex::new(Pd::region2().leader));
        let (lookups, stores) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let pd = Pd::new(client(42))
            .with_region_for_key_hook({
                let leader = leader.clone();
                move |_| {
                    if first == FirstAttempt::NoRegion
                        && lookups.fetch_add(1, Ordering::SeqCst) == 0
                    {
                        return Err(crate::Error::GrpcAPI(tonic::Status::unavailable("no PD")));
                    }
                    let mut region = Pd::region2();
                    region.leader = leader.lock().unwrap().clone();
                    Ok(region)
                }
            })
            .with_map_region_to_store_hook({
                let clients = [(42, client(42)), (43, client(43))];
                move |region| {
                    if first == FirstAttempt::NoStore && stores.fetch_add(1, Ordering::SeqCst) == 0
                    {
                        return Err(crate::Error::GrpcAPI(tonic::Status::unavailable("no PD")));
                    }
                    let id = region.leader.as_ref().unwrap().store_id;
                    let (_, client) = clients.iter().find(|(s, _)| *s == id).unwrap();
                    Ok(crate::store::RegionStore::new(
                        region,
                        Arc::new(client.clone()),
                    ))
                }
            })
            .with_update_leader_hook({
                let events = events.clone();
                move |_, peer| {
                    let event = format!("new leader {}", peer.store_id);
                    events.lock().unwrap().push(event);
                    *leader.lock().unwrap() = Some(peer);
                    Ok(())
                }
            })
            .with_invalidate_region_hook({
                let events = events.clone();
                move |_| events.lock().unwrap().push("invalidate".to_owned())
            });
        let mut txn = Transaction::new(
            Timestamp::from_version(read_ts),
            Arc::new(pd),
            wide_region_budget().read_only(),
            Keyspace::Disable,
        );
        if through_plan {
            txn.set_rpc_trace_observer(Some(crate::RpcTraceObserver::new(|_| {})));
        }
        let result = format!("{:?}", txn.get(b"k".to_vec()).await);
        let events = events.lock().unwrap().clone();
        (result, events)
    }

    /// The first attempt of a point get is sent without the retry plan. Whatever it meets, the
    /// result, the requests that TiKV sees, their order and the updates of the region cache are
    /// those of a read whose first attempt goes through the plan.
    #[rstest::rstest]
    #[case(FirstAttempt::Value, 1)]
    #[case(FirstAttempt::NotFound, 1)]
    #[case(FirstAttempt::RegionError, 2)]
    #[case(FirstAttempt::NotLeader, 2)]
    #[case(FirstAttempt::Lock, 2)]
    #[case(FirstAttempt::KeyError, 1)]
    #[case(FirstAttempt::TransportError, 2)]
    #[case(FirstAttempt::NoRegion, 1)]
    #[case(FirstAttempt::NoStore, 1)]
    #[tokio::test(start_paused = true)]
    async fn test_first_point_get_attempt_equals_the_plans(
        #[case] first: FirstAttempt,
        #[case] gets: usize,
        #[values(100, u64::MAX)] read_ts: u64,
    ) {
        let direct = point_get_events(first, read_ts, false).await;
        let mut plan = point_get_events(first, read_ts, true).await;
        if first == FirstAttempt::NoStore {
            // Nothing was sent, so the plan starts from the beginning: a store that is found the
            // second time does not cost the cached region.
            assert_eq!(plan.1.remove(0), "invalidate");
        }
        assert_eq!(direct, plan);
        let sent = direct.1.iter().filter(|e| e.starts_with("get")).count();
        assert_eq!(sent, gets, "{:?}", direct.1);
    }

    /// Like [`point_get_events`], for a batch get of two keys in one region, which answers,
    /// and `k` and `l` in another one, whose first attempt meets `first`. The pairs are sorted.
    async fn batch_get_events(first: FirstAttempt, through_plan: bool) -> (String, Vec<String>) {
        use crate::mock::MockPdClient as Pd;

        fn pair(key: &[u8]) -> kvrpcpb::KvPair {
            kvrpcpb::KvPair {
                key: key.to_vec(),
                value: [b"v", key].concat(),
                ..Default::default()
            }
        }
        fn error(key: &[u8], error: kvrpcpb::KeyError) -> kvrpcpb::KvPair {
            kvrpcpb::KvPair {
                key: key.to_vec(),
                error: Some(Box::new(error)),
                ..Default::default()
            }
        }
        let region_error = |error| kvrpcpb::BatchGetResponse {
            region_error: Some(Box::new(error)),
            ..Default::default()
        };

        let events = Arc::new(Mutex::new(Vec::<String>::new()));
        let sends = Arc::new(AtomicUsize::new(0));
        let client = |store: u64| {
            let (events, sends) = (events.clone(), sends.clone());
            MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                    let ctx = req.context.as_ref().unwrap();
                    events.lock().unwrap().push(format!(
                        "get {:?} v={} store={store} region={} peer={:?} resolved={:?} retry={}",
                        req.keys,
                        req.version,
                        ctx.region_id,
                        ctx.peer,
                        ctx.resolved_locks,
                        ctx.is_retry_request
                    ));
                    let ok = kvrpcpb::BatchGetResponse {
                        pairs: req.keys.iter().map(|key| pair(key)).collect(),
                        ..Default::default()
                    };
                    if ctx.region_id == 1 || sends.fetch_add(1, Ordering::SeqCst) > 0 {
                        return Ok(Box::new(ok) as Box<dyn Any>);
                    }
                    let resp = match first {
                        FirstAttempt::NotFound => kvrpcpb::BatchGetResponse::default(),
                        FirstAttempt::RegionError => region_error(region_not_found()),
                        FirstAttempt::NotLeader => region_error(crate::proto::errorpb::Error {
                            not_leader: Some(crate::proto::errorpb::NotLeader {
                                region_id: 2,
                                leader: Some(crate::proto::metapb::Peer {
                                    id: 9,
                                    store_id: 43,
                                    ..Default::default()
                                }),
                            }),
                            ..Default::default()
                        }),
                        // The other key of the region is not asked again.
                        FirstAttempt::Lock => kvrpcpb::BatchGetResponse {
                            pairs: vec![
                                pair(b"k"),
                                error(
                                    b"l",
                                    kvrpcpb::KeyError {
                                        locked: Some(kvrpcpb::LockInfo {
                                            key: b"l".to_vec(),
                                            primary_lock: b"l".to_vec(),
                                            lock_version: 50,
                                            lock_ttl: 3000,
                                            ..Default::default()
                                        }),
                                        ..Default::default()
                                    },
                                ),
                            ],
                            ..Default::default()
                        },
                        FirstAttempt::KeyError => kvrpcpb::BatchGetResponse {
                            pairs: vec![
                                pair(b"k"),
                                error(
                                    b"l",
                                    kvrpcpb::KeyError {
                                        abort: "aborted".to_owned(),
                                        ..Default::default()
                                    },
                                ),
                            ],
                            ..Default::default()
                        },
                        FirstAttempt::TransportError => {
                            return Err(crate::Error::GrpcAPI(tonic::Status::unavailable("down")))
                        }
                        _ => ok,
                    };
                    return Ok(Box::new(resp) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    events.lock().unwrap().push("check txn".to_owned());
                    // Committed at 60, before the read: read through it.
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 60,
                        action: kvrpcpb::Action::NoAction as i32,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                assert!(req.is::<kvrpcpb::ResolveLockRequest>());
                Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>)
            })
        };
        // The region cache: the leader the client learned, if any.
        let leader = Arc::new(Mutex::new(Pd::region2().leader));
        let (lookups, stores) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let pd = Pd::new(client(42))
            .with_region_for_key_hook({
                let leader = leader.clone();
                move |key| {
                    if Pd::region1().contains(key) {
                        return Ok(Pd::region1());
                    }
                    if first == FirstAttempt::NoRegion
                        && lookups.fetch_add(1, Ordering::SeqCst) == 0
                    {
                        return Err(crate::Error::GrpcAPI(tonic::Status::unavailable("no PD")));
                    }
                    let mut region = Pd::region2();
                    region.leader = leader.lock().unwrap().clone();
                    Ok(region)
                }
            })
            .with_map_region_to_store_hook({
                let clients = [41, 42, 43].map(|store| (store, client(store)));
                move |region| {
                    if first == FirstAttempt::NoStore
                        && region.id() == 2
                        && stores.fetch_add(1, Ordering::SeqCst) == 0
                    {
                        return Err(crate::Error::GrpcAPI(tonic::Status::unavailable("no PD")));
                    }
                    let id = region.leader.as_ref().unwrap().store_id;
                    let (_, client) = clients.iter().find(|(s, _)| *s == id).unwrap();
                    Ok(crate::store::RegionStore::new(
                        region,
                        Arc::new(client.clone()),
                    ))
                }
            })
            .with_update_leader_hook({
                let events = events.clone();
                move |_, peer| {
                    let event = format!("new leader {}", peer.store_id);
                    events.lock().unwrap().push(event);
                    *leader.lock().unwrap() = Some(peer);
                    Ok(())
                }
            })
            .with_invalidate_region_hook({
                let events = events.clone();
                move |_| events.lock().unwrap().push("invalidate".to_owned())
            });
        let mut txn = Transaction::new(
            Timestamp::from_version(100),
            Arc::new(pd),
            wide_region_budget().read_only(),
            Keyspace::Disable,
        );
        if through_plan {
            txn.set_rpc_trace_observer(Some(crate::RpcTraceObserver::new(|_| {})));
        }
        let keys = [b"l", b"\x01", b"k", b"\x02"].map(|key| key.to_vec());
        let result = txn.batch_get(keys).await.map(|pairs| {
            let mut pairs: Vec<crate::KvPair> = pairs.collect();
            pairs.sort_by(|a, b| a.0.cmp(&b.0));
            pairs
        });
        let result = format!("{result:?}");
        let events = events.lock().unwrap().clone();
        (result, events)
    }

    /// As [`test_first_point_get_attempt_equals_the_plans`], for the regions of a batch get.
    #[rstest::rstest]
    #[case(FirstAttempt::Value, 2)]
    #[case(FirstAttempt::NotFound, 2)]
    #[case(FirstAttempt::RegionError, 3)]
    #[case(FirstAttempt::NotLeader, 3)]
    #[case(FirstAttempt::Lock, 3)]
    #[case(FirstAttempt::KeyError, 2)]
    #[case(FirstAttempt::TransportError, 3)]
    #[case(FirstAttempt::NoRegion, 2)]
    #[case(FirstAttempt::NoStore, 2)]
    #[tokio::test(start_paused = true)]
    async fn test_first_batch_get_attempt_equals_the_plans(
        #[case] first: FirstAttempt,
        #[case] gets: usize,
    ) {
        let direct = batch_get_events(first, false).await;
        let mut plan = batch_get_events(first, true).await;
        if first == FirstAttempt::NoStore {
            // As for a point get: a store that is found the second time does not cost the
            // cached region.
            let invalidate = plan.1.iter().position(|e| e == "invalidate").unwrap();
            plan.1.remove(invalidate);
        }
        assert_eq!(direct, plan);
        assert_eq!(direct.0.starts_with("Err"), first == FirstAttempt::KeyError);
        let sent = direct.1.iter().filter(|e| e.starts_with("get")).count();
        assert_eq!(sent, gets, "{:?}", direct.1);
    }

    /// A region of a batch get that needs a retry does not wait for the other regions: here
    /// region 1 answers only when region 2, which first has a region error, was asked again.
    #[tokio::test(start_paused = true)]
    async fn test_batch_get_regions_retry_independently() {
        #[derive(Clone)]
        struct Client {
            region2_done: Arc<tokio::sync::Notify>,
            region2_asked: Arc<AtomicUsize>,
        }

        #[async_trait::async_trait]
        impl crate::store::KvClient for Client {
            async fn dispatch(
                &self,
                req: &dyn crate::store::Request,
            ) -> crate::Result<Box<dyn Any>> {
                let req = req.as_any().downcast_ref::<kvrpcpb::BatchGetRequest>();
                let mut response = kvrpcpb::BatchGetResponse::default();
                if req.unwrap().context.as_ref().unwrap().region_id == 1 {
                    self.region2_done.notified().await;
                } else if self.region2_asked.fetch_add(1, Ordering::SeqCst) == 0 {
                    response.region_error = Some(Box::new(region_not_found()));
                } else {
                    self.region2_done.notify_one();
                }
                Ok(Box::new(response) as Box<dyn Any>)
            }
        }

        let client = Client {
            region2_done: Default::default(),
            region2_asked: Default::default(),
        };
        let pd = MockPdClient::default().with_map_region_to_store_hook(move |region| {
            Ok(crate::store::RegionStore::new(
                region,
                Arc::new(client.clone()),
            ))
        });
        let mut txn = Transaction::new(
            Timestamp::from_version(100),
            Arc::new(pd),
            wide_region_budget().read_only(),
            Keyspace::Disable,
        );
        let read = txn.batch_get([vec![1], vec![20]]);
        let pairs = tokio::time::timeout(Duration::from_secs(60), read).await;
        assert_eq!(pairs.expect("no region waits").unwrap().count(), 0);
    }

    /// Retries of the same region (here ServerIsBusy) run in a loop on the same task: 400 in a
    /// row on the default test thread stack. They used to recurse, one more level of futures
    /// per retry, and 20 already overflowed the stack (P0-1b).
    #[tokio::test(start_paused = true)]
    async fn test_same_region_retries_do_not_grow_the_stack() {
        let gets = Arc::new(AtomicUsize::new(0));
        let gets_cloned = gets.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |_: &dyn Any| {
                let resp = if gets_cloned.fetch_add(1, Ordering::SeqCst) < 400 {
                    kvrpcpb::GetResponse {
                        region_error: Some(Box::new(crate::proto::errorpb::Error {
                            server_is_busy: Some(Default::default()),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }
                } else {
                    kvrpcpb::GetResponse {
                        value: b"v".to_vec(),
                        ..Default::default()
                    }
                };
                Ok(Box::new(resp) as Box<dyn Any>)
            },
        )));
        let options = TransactionOptions::new_optimistic().retry_options(crate::RetryOptions::new(
            crate::Backoff::no_jitter_backoff(1, 1, 1000),
            crate::Backoff::no_jitter_backoff(1, 1, 16),
        ));
        let mut txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            options,
            Keyspace::Disable,
        );
        assert_eq!(txn.get(b"k".to_vec()).await.unwrap(), Some(b"v".to_vec()));
        assert_eq!(gets.load(Ordering::SeqCst), 401);
        txn.rollback().await.unwrap();
    }

    /// P0-1b: the regions of a BatchGet each get a copy of the read's budget (client-go's
    /// `bo.Fork()` + `Clone()` per batch, txnsnapshot/snapshot.go:496-503), and a region's
    /// lock resolution draws from that region's copy. Here each of two regions meets a lock
    /// whose CheckTxnStatus fails with 22 region errors (about 13 s of backoff) before
    /// answering: 26 s in total, but 13 s per region, so the read succeeds as it does in
    /// client-go. Charging both resolutions to one shared budget would fail it.
    #[tokio::test(start_paused = true)]
    async fn test_batch_get_regions_resolve_on_their_own_budget() {
        use std::collections::HashMap;
        let checks: Arc<Mutex<HashMap<Vec<u8>, usize>>> = Default::default();
        let checks_cloned = checks.clone();
        let locked: Arc<Mutex<HashMap<Vec<u8>, bool>>> = Default::default();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                    let mut locked = locked.lock().unwrap();
                    let pairs = req
                        .keys
                        .iter()
                        .map(|key| {
                            if locked.insert(key.clone(), true).is_none() {
                                kvrpcpb::KvPair {
                                    key: key.clone(),
                                    error: Some(Box::new(kvrpcpb::KeyError {
                                        locked: Some(kvrpcpb::LockInfo {
                                            key: key.clone(),
                                            primary_lock: key.clone(),
                                            lock_version: 50,
                                            lock_ttl: 3000,
                                            ..Default::default()
                                        }),
                                        ..Default::default()
                                    })),
                                    ..Default::default()
                                }
                            } else {
                                kvrpcpb::KvPair {
                                    key: key.clone(),
                                    value: b"v".to_vec(),
                                    ..Default::default()
                                }
                            }
                        })
                        .collect();
                    Ok(Box::new(kvrpcpb::BatchGetResponse {
                        pairs,
                        ..Default::default()
                    }) as Box<dyn Any>)
                } else if let Some(req) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    let mut checks = checks_cloned.lock().unwrap();
                    let n = checks.entry(req.primary_key.clone()).or_default();
                    *n += 1;
                    let resp = if *n <= 22 {
                        kvrpcpb::CheckTxnStatusResponse {
                            region_error: Some(Box::new(region_not_initialized())),
                            ..Default::default()
                        }
                    } else {
                        kvrpcpb::CheckTxnStatusResponse {
                            commit_version: 60,
                            action: kvrpcpb::Action::NoAction as i32,
                            ..Default::default()
                        }
                    };
                    Ok(Box::new(resp) as Box<dyn Any>)
                } else if req.downcast_ref::<kvrpcpb::ResolveLockRequest>().is_some() {
                    Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>)
                } else {
                    panic!("unexpected request");
                }
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            go_budget(),
            Keyspace::Disable,
        );
        // Keys 5 and 20 are in the mock's first and second region.
        let start = tokio::time::Instant::now();
        let got: Vec<_> = txn
            .batch_get(vec![vec![5u8], vec![20u8]])
            .await
            .unwrap()
            .collect();
        assert_eq!(got.len(), 2);
        {
            let checks = checks.lock().unwrap();
            assert_eq!(checks.get(&vec![5u8]), Some(&23));
            assert_eq!(checks.get(&vec![20u8]), Some(&23));
        }
        // The two regions back off in parallel: about 13 s, not 26.
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "{:?}",
            start.elapsed()
        );
        txn.rollback().await.unwrap();
    }

    /// Lucky's note on client-rust#12: when the budget runs out, report the kind of error it
    /// slept on longest, as client-go does (`longestSleepCfg`, config/retry/backoff.go:175-180),
    /// with the last error inside.
    #[tokio::test(start_paused = true)]
    async fn test_exhausted_budget_reports_the_longest_sleep() {
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |_: &dyn Any| {
                Ok(Box::new(kvrpcpb::GetResponse {
                    region_error: Some(Box::new(region_not_initialized())),
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            go_budget(),
            Keyspace::Disable,
        );
        match txn.get(b"k".to_vec()).await {
            Err(crate::Error::BackoffExhausted { kind, last }) => {
                assert_eq!(kind, crate::metrics::BackoffType::RegionNotInitialized);
                assert_eq!(kind.go_config(), "regionNotInitialized");
                assert!(
                    matches!(*last, crate::Error::RegionError(ref e) if e.region_not_initialized.is_some()),
                    "{last:?}"
                );
            }
            other => panic!("{other:?}"),
        }
        txn.rollback().await.unwrap();
    }

    /// Lucky's note on client-rust#12: a read's lock resolution must draw from the read's
    /// started budget; handing it the unstarted template is caught in debug builds.
    #[cfg(debug_assertions)]
    #[tokio::test]
    #[should_panic(expected = "unstarted time budget")]
    async fn test_read_lock_resolution_requires_a_started_budget() {
        use crate::request::Plan;
        use crate::request::PlanBuilder;
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |_: &dyn Any| Ok(Box::<kvrpcpb::GetResponse>::default() as Box<dyn Any>),
        )));
        let hints = crate::transaction::ReadLockHints::new(100);
        let request = crate::transaction::lowering::new_get_request(
            b"k".to_vec().into(),
            Timestamp::from_version(100),
        );
        // As the scanner does: one region, no `RetryableMultiRegion` to start the budget.
        let region_store = pd_client
            .clone()
            .map_region_to_store(MockPdClient::region1())
            .await
            .unwrap();
        let plan = PlanBuilder::new(pd_client, Keyspace::Disable, request)
            .read_lock_hints(hints.clone())
            .single_region_with_store(region_store)
            .await
            .unwrap()
            .resolve_lock_for_read(
                Timestamp::from_version(100),
                crate::Backoff::time_budget(20_000),
                Keyspace::Disable,
                hints,
                true,
            )
            .plan();
        let _ = plan.execute().await;
    }

    /// #13 review: an async-commit prewrite whose time budget runs out on gRPC errors still
    /// reports the outcome as unknown. The budget wraps the gRPC error in
    /// `BackoffExhausted { kind: TikvRpc, .. }`, and `is_commit_outcome_unknown` looks
    /// through it; reporting a plain failure could make the caller retry or roll back a
    /// transaction that may be durable.
    #[tokio::test(start_paused = true)]
    async fn test_async_commit_prewrite_out_of_budget_on_grpc_errors_is_undetermined() {
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.downcast_ref::<kvrpcpb::PrewriteRequest>().is_some() {
                    Err(crate::Error::GrpcAPI(tonic::Status::unavailable(
                        "store down",
                    )))
                } else {
                    Ok(Box::<kvrpcpb::BatchRollbackResponse>::default() as Box<dyn Any>)
                }
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            go_budget().use_async_commit(),
            Keyspace::Disable,
        );
        txn.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
        match txn.commit().await {
            Err(crate::Error::UndeterminedError(e)) => assert!(
                matches!(
                    *e,
                    crate::Error::BackoffExhausted {
                        kind: crate::metrics::BackoffType::TikvRpc,
                        ..
                    }
                ),
                "{e:?}"
            ),
            other => panic!("{other:?}"),
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum CommitPoint {
        PrimaryCommit,
        AsyncCommitPrewrite,
        OnePcPrewrite,
    }

    impl CommitPoint {
        fn options(self) -> TransactionOptions {
            match self {
                CommitPoint::PrimaryCommit => go_budget(),
                CommitPoint::AsyncCommitPrewrite => go_budget().use_async_commit(),
                CommitPoint::OnePcPrewrite => go_budget().try_one_pc(),
            }
        }
    }

    /// Commits keys 5 and 20 (two regions; only key 5 with 1PC). `answer` is called for the
    /// n-th request of the commit point to a region: with n and the first key. Returns the
    /// outcome and whether anything was rolled back.
    async fn commit_with_answers(
        at: CommitPoint,
        answer: impl Fn(usize, u8) -> crate::Result<Answer> + Send + Sync + 'static,
    ) -> (crate::Result<Option<Timestamp>>, bool) {
        let rolled_back = Arc::new(AtomicUsize::new(0));
        let seen = rolled_back.clone();
        let sent = Mutex::new(std::collections::HashMap::<u8, usize>::new());
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                let answer = |key: &[u8]| {
                    let mut sent = sent.lock().unwrap();
                    let n = sent.entry(key[0]).or_default();
                    *n += 1;
                    answer(*n, key[0])
                };
                if let Some(req) = req.downcast_ref::<kvrpcpb::PrewriteRequest>() {
                    let mut resp = kvrpcpb::PrewriteResponse::default();
                    if at == CommitPoint::PrimaryCommit {
                        return Ok(Box::new(resp) as Box<dyn Any>);
                    }
                    match answer(&req.mutations[0].key)? {
                        Answer::Done if at == CommitPoint::OnePcPrewrite => {
                            resp.one_pc_commit_ts = 200
                        }
                        Answer::Done => resp.min_commit_ts = 200,
                        Answer::RegionError(e) => resp.region_error = Some(Box::new(e)),
                        Answer::KeyError(e) => resp.errors = vec![e],
                    }
                    Ok(Box::new(resp))
                } else if let Some(req) = req.downcast_ref::<kvrpcpb::CommitRequest>() {
                    let mut resp = kvrpcpb::CommitResponse::default();
                    if at == CommitPoint::PrimaryCommit && req.keys[0][0] == 5 {
                        match answer(&req.keys[0])? {
                            Answer::Done => {}
                            Answer::RegionError(e) => resp.region_error = Some(Box::new(e)),
                            Answer::KeyError(e) => resp.error = Some(e),
                        }
                    }
                    Ok(Box::new(resp))
                } else {
                    assert!(req.is::<kvrpcpb::BatchRollbackRequest>());
                    seen.fetch_add(1, Ordering::SeqCst);
                    Ok(Box::<kvrpcpb::BatchRollbackResponse>::default())
                }
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            at.options(),
            Keyspace::Disable,
        );
        txn.put(vec![5u8], b"v".to_vec()).await.unwrap();
        if at != CommitPoint::OnePcPrewrite {
            txn.put(vec![20u8], b"v".to_vec()).await.unwrap();
        }
        let result = txn.commit().await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        (result, rolled_back.load(Ordering::SeqCst) > 0)
    }

    enum Answer {
        Done,
        RegionError(crate::proto::errorpb::Error),
        KeyError(kvrpcpb::KeyError),
    }

    fn lost_reply() -> crate::Error {
        crate::Error::GrpcAPI(tonic::Status::unavailable("connection reset"))
    }

    fn aborted() -> kvrpcpb::KeyError {
        kvrpcpb::KeyError {
            abort: "conflict".to_owned(),
            ..Default::default()
        }
    }

    /// TiKV may have applied the request whose reply was lost. Region errors of the later
    /// attempts say nothing about that, so the outcome is unknown and nothing is rolled back
    /// (client-go commit.go:114, prewrite.go:270-283).
    #[rstest::rstest]
    #[tokio::test(start_paused = true)]
    async fn a_lost_reply_is_not_forgotten_after_region_errors(
        #[values(
            CommitPoint::PrimaryCommit,
            CommitPoint::AsyncCommitPrewrite,
            CommitPoint::OnePcPrewrite
        )]
        at: CommitPoint,
    ) {
        let (result, rolled_back) = commit_with_answers(at, |n, key| match (n, key) {
            (_, 20) => Ok(Answer::Done),
            (1, _) => Err(lost_reply()),
            _ => Ok(Answer::RegionError(region_not_initialized())),
        })
        .await;
        assert!(
            matches!(result, Err(crate::Error::UndeterminedError(_))),
            "{result:?}"
        );
        assert!(!rolled_back);
    }

    /// The commit of the primary key is idempotent: a key error means that the lost attempt did
    /// not commit either (commit.go:151-154). A prewrite may meet the traces of its own
    /// committed transaction, so there the outcome stays unknown.
    #[rstest::rstest]
    #[case(CommitPoint::PrimaryCommit, false)]
    #[case(CommitPoint::AsyncCommitPrewrite, true)]
    #[case(CommitPoint::OnePcPrewrite, true)]
    #[tokio::test(start_paused = true)]
    async fn a_key_error_after_a_lost_reply(#[case] at: CommitPoint, #[case] unknown: bool) {
        let (result, rolled_back) = commit_with_answers(at, |n, key| match (n, key) {
            (_, 20) => Ok(Answer::Done),
            (1, _) => Err(lost_reply()),
            _ => Ok(Answer::KeyError(aborted())),
        })
        .await;
        assert_eq!(
            matches!(result, Err(crate::Error::UndeterminedError(_))),
            unknown,
            "{result:?}"
        );
        assert!(result.is_err());
        assert_eq!(rolled_back, !unknown);
    }

    /// Once the retry succeeded, the lost reply says nothing about the failure of another region.
    #[tokio::test(start_paused = true)]
    async fn an_answered_retry_settles_a_lost_reply() {
        let (result, rolled_back) =
            commit_with_answers(CommitPoint::AsyncCommitPrewrite, |n, key| match (n, key) {
                (1, 5) => Err(lost_reply()),
                (_, 5) => Ok(Answer::Done),
                _ => Ok(Answer::KeyError(aborted())),
            })
            .await;
        assert!(
            matches!(result, Err(ref e) if !matches!(e, crate::Error::UndeterminedError(_))),
            "{result:?}"
        );
        assert!(rolled_back);
    }

    fn deadline_ms(ctx: &Option<kvrpcpb::Context>) -> u64 {
        ctx.as_ref().map_or(0, |c| c.max_execution_duration_ms)
    }

    /// P0-2, `tikv_client_read_timeout`: a point get's first attempt carries the read timeout
    /// as its deadline; the retry after a region error does not (client-go
    /// `useConfigurableKVTimeout`, txnsnapshot/snapshot.go:845). With no deadline the request
    /// is sent with the default 30 s.
    #[rstest::rstest]
    #[case::tso(100)]
    #[case::max_ts(u64::MAX)]
    #[tokio::test]
    async fn test_read_timeout_applies_to_the_first_attempt_of_a_get(#[case] read_ts: u64) {
        let deadlines = Arc::new(Mutex::new(Vec::new()));
        let deadlines_cloned = deadlines.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                let req = req.downcast_ref::<kvrpcpb::GetRequest>().unwrap();
                let mut deadlines = deadlines_cloned.lock().unwrap();
                deadlines.push(deadline_ms(&req.context));
                let resp = if deadlines.len() == 1 {
                    kvrpcpb::GetResponse {
                        region_error: Some(Box::new(region_not_found())),
                        ..Default::default()
                    }
                } else {
                    kvrpcpb::GetResponse {
                        value: b"v".to_vec(),
                        ..Default::default()
                    }
                };
                Ok(Box::new(resp) as Box<dyn Any>)
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::from_version(read_ts),
            pd_client,
            wide_region_budget().read_timeout(Some(Duration::from_millis(100))),
            Keyspace::Disable,
        );
        assert_eq!(txn.get(b"k".to_vec()).await.unwrap(), Some(b"v".to_vec()));
        assert_eq!(*deadlines.lock().unwrap(), [100, 0]);
        txn.rollback().await.unwrap();
    }

    /// P0-2: a BatchGet's first attempt to *each region* carries the read timeout, also after
    /// a region error re-splits the keys (client-go `batchGetSingleRegion`,
    /// txnsnapshot/snapshot.go:631).
    #[tokio::test]
    async fn test_read_timeout_applies_per_region_of_a_batch_get() {
        let deadlines = Arc::new(Mutex::new(Vec::new()));
        let deadlines_cloned = deadlines.clone();
        let failed = Arc::new(AtomicUsize::new(0));
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                let req = req.downcast_ref::<kvrpcpb::BatchGetRequest>().unwrap();
                deadlines_cloned
                    .lock()
                    .unwrap()
                    .push((req.keys.clone(), deadline_ms(&req.context)));
                // The first request to the region of key 5 fails once.
                let resp =
                    if req.keys == vec![vec![5u8]] && failed.fetch_add(1, Ordering::SeqCst) == 0 {
                        kvrpcpb::BatchGetResponse {
                            region_error: Some(Box::new(region_not_found())),
                            ..Default::default()
                        }
                    } else {
                        kvrpcpb::BatchGetResponse {
                            pairs: req
                                .keys
                                .iter()
                                .map(|k| kvrpcpb::KvPair {
                                    key: k.clone(),
                                    value: b"v".to_vec(),
                                    ..Default::default()
                                })
                                .collect(),
                            ..Default::default()
                        }
                    };
                Ok(Box::new(resp) as Box<dyn Any>)
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            wide_region_budget().read_timeout(Some(Duration::from_millis(100))),
            Keyspace::Disable,
        );
        let got: Vec<_> = txn
            .batch_get(vec![vec![5u8], vec![20u8]])
            .await
            .unwrap()
            .collect();
        assert_eq!(got.len(), 2);
        let mut deadlines = deadlines.lock().unwrap().clone();
        deadlines.sort();
        assert_eq!(
            deadlines,
            [
                (vec![vec![5u8]], 100),
                (vec![vec![5u8]], 100),
                (vec![vec![20u8]], 100)
            ]
        );
        txn.rollback().await.unwrap();
    }

    fn deadline_busy() -> crate::proto::errorpb::Error {
        crate::proto::errorpb::Error {
            server_is_busy: Some(crate::proto::errorpb::ServerIsBusy {
                reason: "deadline is exceeded".to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    /// #14 review: TiKV answers an attempt whose `tikv_client_read_timeout` deadline expired
    /// with ServerIsBusy "deadline is exceeded". client-go retries at once with the default
    /// timeout (`onReadReqConfigurableTimeout`, region_request.go:1941-1946), not after a
    /// 2-10 s serverBusy backoff; without a read timeout the backoff stays.
    #[rstest::rstest]
    #[case::with_read_timeout(Some(Duration::from_millis(100)), vec![100, 0], false)]
    #[case::without(None, vec![0, 0], true)]
    #[tokio::test(start_paused = true)]
    async fn test_deadline_exceeded_after_read_timeout_retries_at_once(
        #[case] read_timeout: Option<Duration>,
        #[case] expected: Vec<u64>,
        #[case] backs_off: bool,
    ) {
        let deadlines = Arc::new(Mutex::new(Vec::new()));
        let deadlines_cloned = deadlines.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                let req = req.downcast_ref::<kvrpcpb::GetRequest>().unwrap();
                let mut deadlines = deadlines_cloned.lock().unwrap();
                deadlines.push(deadline_ms(&req.context));
                let resp = if deadlines.len() == 1 {
                    kvrpcpb::GetResponse {
                        region_error: Some(Box::new(deadline_busy())),
                        ..Default::default()
                    }
                } else {
                    kvrpcpb::GetResponse {
                        value: b"v".to_vec(),
                        ..Default::default()
                    }
                };
                Ok(Box::new(resp) as Box<dyn Any>)
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::from_version(100),
            pd_client,
            go_budget().read_timeout(read_timeout),
            Keyspace::Disable,
        );
        let start = tokio::time::Instant::now();
        assert_eq!(txn.get(b"k".to_vec()).await.unwrap(), Some(b"v".to_vec()));
        assert_eq!(*deadlines.lock().unwrap(), expected);
        assert_eq!(
            start.elapsed() >= Duration::from_secs(1),
            backs_off,
            "{:?}",
            start.elapsed()
        );
        txn.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn test_transaction_wires_txn_start_ts_and_aligned_commit_logs() {
        // 1. Transaction::new propagates txn_start_ts so read retries log txnStartTS.
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_cloned = calls.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                let _ = req.downcast_ref::<kvrpcpb::GetRequest>().unwrap();
                let resp = if calls_cloned.fetch_add(1, Ordering::SeqCst) == 0 {
                    kvrpcpb::GetResponse {
                        region_error: Some(Box::new(region_not_initialized())),
                        ..Default::default()
                    }
                } else {
                    kvrpcpb::GetResponse {
                        value: b"v".to_vec(),
                        ..Default::default()
                    }
                };
                Ok(Box::new(resp) as Box<dyn Any>)
            },
        )));
        let start = crate::util::log::test_logger::checkpoint();
        let mut txn = Transaction::new(
            Timestamp::from_version(9001),
            pd_client,
            go_budget(),
            Keyspace::Disable,
        );
        assert_eq!(txn.get(b"k".to_vec()).await.unwrap(), Some(b"v".to_vec()));
        txn.rollback().await.unwrap();
        let records = crate::util::log::test_logger::since(start);
        assert!(records.iter().any(|r| {
            r.level == log::Level::Debug
                && r.message == "retry later"
                && r.kv("type") == Some("regionNotInitialized")
                && r.kv("txnStartTS") == Some("9001")
        }));

        // 2. CommitTsExpired on non-primary logs Go-aligned INFO + ERROR.
        let start = crate::util::log::test_logger::checkpoint();
        let reject_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::PrewriteRequest>() {
                    return Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::CommitRequest>() {
                    return Ok(Box::new(kvrpcpb::CommitResponse {
                        error: Some(kvrpcpb::KeyError {
                            commit_ts_expired: Some(kvrpcpb::CommitTsExpired {
                                start_ts: 9002,
                                attempted_commit_ts: 9005,
                                key: b"sec".to_vec(),
                                min_commit_ts: 9010,
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                Ok(Box::<kvrpcpb::BatchRollbackResponse>::default() as Box<dyn Any>)
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::from_version(9002),
            reject_client,
            TransactionOptions::new_optimistic().drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn.put(b"pk".to_vec(), b"v".to_vec()).await.unwrap();
        assert!(txn.commit().await.is_err());
        let records = crate::util::log::test_logger::since(start);
        assert!(records.iter().any(|r| {
            r.level == log::Level::Info
                && r.message == "2PC commitTS rejected by TiKV, retry with a newer commitTS"
                && r.kv("txnStartTS") == Some("9002")
                && r.kv("info")
                    == Some("{StartTs:9002 AttemptedCommitTs:9005 Key:736563 MinCommitTs:9010}")
        }));
        assert!(records.iter().any(|r| {
            r.level == log::Level::Error
                && r.message == "2PC commitTS rejected by TiKV, but the key is not the primary key"
                && r.kv("txnStartTS") == Some("9002")
                && r.kv("key") == Some("736563")
                && r.kv("primary") == Some("706B")
                && r.kv("batchIsPrimary") == Some("true")
        }));

        // 3. Secondary commit failure -> DEBUG "2PC async doActionOnBatches"
        let start = crate::util::log::test_logger::checkpoint();
        let sec_err_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::PrewriteRequest>() {
                    return Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>);
                }
                if let Some(commit_req) = req.downcast_ref::<kvrpcpb::CommitRequest>() {
                    if commit_req.keys.iter().any(|k| k == b"sec") {
                        return Ok(Box::new(kvrpcpb::CommitResponse {
                            error: Some(kvrpcpb::KeyError {
                                abort: "secondary-commit-fail".to_owned(),
                                ..Default::default()
                            }),
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    return Ok(Box::<kvrpcpb::CommitResponse>::default() as Box<dyn Any>);
                }
                Ok(Box::<kvrpcpb::BatchRollbackResponse>::default() as Box<dyn Any>)
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::from_version(9003),
            sec_err_client,
            TransactionOptions::new_optimistic().no_resolve_locks(),
            Keyspace::Disable,
        );
        txn.put(b"pk".to_vec(), b"v1".to_vec()).await.unwrap();
        txn.put(b"sec".to_vec(), b"v2".to_vec()).await.unwrap();
        txn.commit().await.unwrap();
        for _ in 0..50 {
            if crate::util::log::test_logger::since(start).iter().any(|r| {
                r.level == log::Level::Debug
                    && r.message == "2PC async doActionOnBatches"
                    && r.kv("action type") == Some("commit")
                    && r.kv("error").is_some()
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let records = crate::util::log::test_logger::since(start);
        assert!(
            records.iter().any(|r| {
                r.level == log::Level::Debug
                    && r.message == "2PC async doActionOnBatches"
                    && r.kv("action type") == Some("commit")
                    && r.kv("error").is_some()
            }),
            "expected '2PC async doActionOnBatches' debug log on secondary failure"
        );
    }

    #[tokio::test]
    async fn test_read_priority_and_request_source_propagate_to_kv_context() {
        type CapturedRead = (&'static str, i32, String);
        let seen: Arc<std::sync::Mutex<Vec<CapturedRead>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_hook = Arc::clone(&seen);
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(g) = req.downcast_ref::<kvrpcpb::GetRequest>() {
                    let ctx = g.context.as_ref().expect("get context");
                    seen_hook.lock().unwrap().push((
                        "get",
                        ctx.priority,
                        ctx.request_source.clone(),
                    ));
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        value: b"v".to_vec(),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(bg) = req.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                    let ctx = bg.context.as_ref().expect("batch_get context");
                    seen_hook.lock().unwrap().push((
                        "batch_get",
                        ctx.priority,
                        ctx.request_source.clone(),
                    ));
                    return Ok(Box::<kvrpcpb::BatchGetResponse>::default() as Box<dyn Any>);
                }
                if let Some(sc) = req.downcast_ref::<kvrpcpb::ScanRequest>() {
                    let ctx = sc.context.as_ref().expect("scan context");
                    seen_hook.lock().unwrap().push((
                        "scan",
                        ctx.priority,
                        ctx.request_source.clone(),
                    ));
                    return Ok(Box::<kvrpcpb::ScanResponse>::default() as Box<dyn Any>);
                }
                unreachable!("unexpected request type")
            },
        )));

        // 1. Control-plane read options propagate High priority and internal request source to
        //    get, get(u64::MAX), batch_get, scan, and paginated scanner.
        let opts = TransactionOptions::new_optimistic()
            .read_only()
            .drop_check(super::CheckLevel::None)
            .priority(Some(kvrpcpb::CommandPri::High))
            .request_source(Some("internal_meta".to_owned()));

        let mut txn = Transaction::new(
            Timestamp::from_version(42),
            Arc::clone(&client),
            opts.clone(),
            Keyspace::Disable,
        );
        let _ = txn.get(b"k1".to_vec()).await.unwrap();
        let _: Vec<_> = txn
            .batch_get(vec![b"k2".to_vec(), b"k3".to_vec()])
            .await
            .unwrap()
            .collect();
        let _: Vec<_> = txn
            .scan(b"a".to_vec()..b"z".to_vec(), 10)
            .await
            .unwrap()
            .collect();
        {
            let mut scanner = txn.scanner(b"a".to_vec()..b"z".to_vec()).await.unwrap();
            assert!(scanner.next().await.unwrap().is_none());
        }

        let mut max_ts_txn = Transaction::new(
            Timestamp::from_version(u64::MAX),
            Arc::clone(&client),
            opts,
            Keyspace::Disable,
        );
        let _ = max_ts_txn.get(b"k_max".to_vec()).await.unwrap();

        let captured = std::mem::take(&mut *seen.lock().unwrap());
        assert_eq!(
            captured,
            vec![
                (
                    "get",
                    kvrpcpb::CommandPri::High as i32,
                    "leader_internal_meta".to_owned()
                ),
                (
                    "batch_get",
                    kvrpcpb::CommandPri::High as i32,
                    "leader_internal_meta".to_owned()
                ),
                (
                    "scan",
                    kvrpcpb::CommandPri::High as i32,
                    "leader_internal_meta".to_owned()
                ),
                (
                    "scan",
                    kvrpcpb::CommandPri::High as i32,
                    "leader_internal_meta".to_owned()
                ),
                (
                    "get",
                    kvrpcpb::CommandPri::High as i32,
                    "leader_internal_meta".to_owned()
                ),
            ]
        );

        // 2. Default options keep Normal priority and empty request_source on regular reads,
        //    and High priority + empty request_source on u64::MAX gets.
        let default_opts = TransactionOptions::new_optimistic()
            .read_only()
            .drop_check(super::CheckLevel::None);
        let mut plain = Transaction::new(
            Timestamp::from_version(42),
            Arc::clone(&client),
            default_opts.clone(),
            Keyspace::Disable,
        );
        let _ = plain.get(b"p1".to_vec()).await.unwrap();
        let _: Vec<_> = plain
            .scan(b"a".to_vec()..b"z".to_vec(), 10)
            .await
            .unwrap()
            .collect();
        let mut plain_max = Transaction::new(
            Timestamp::from_version(u64::MAX),
            client,
            default_opts,
            Keyspace::Disable,
        );
        let _ = plain_max.get(b"p_max".to_vec()).await.unwrap();

        let captured = std::mem::take(&mut *seen.lock().unwrap());
        assert_eq!(
            captured,
            vec![
                ("get", kvrpcpb::CommandPri::Normal as i32, String::new()),
                ("scan", kvrpcpb::CommandPri::Normal as i32, String::new()),
                ("get", kvrpcpb::CommandPri::High as i32, String::new()),
            ]
        );
    }

    #[tokio::test]
    async fn test_read_context_fields_propagate_to_get_batch_get_scan_and_kv_scanner() {
        #[derive(Debug, PartialEq, Eq)]
        struct SeenContext {
            kind: &'static str,
            priority: i32,
            isolation_level: i32,
            request_source: String,
            not_fill_cache: bool,
            task_id: u64,
            resource_group_tag: Vec<u8>,
            resource_group_name: String,
            max_execution_duration_ms: u64,
            key_only: bool,
            reverse: bool,
            sample_step: u32,
        }

        let seen: Arc<std::sync::Mutex<Vec<SeenContext>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_hook = Arc::clone(&seen);
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                let record = |kind: &'static str,
                              ctx: &kvrpcpb::Context,
                              key_only: bool,
                              reverse: bool,
                              sample_step: u32| {
                    SeenContext {
                        kind,
                        priority: ctx.priority,
                        isolation_level: ctx.isolation_level,
                        request_source: ctx.request_source.clone(),
                        not_fill_cache: ctx.not_fill_cache,
                        task_id: ctx.task_id,
                        resource_group_tag: ctx.resource_group_tag.clone(),
                        resource_group_name: ctx
                            .resource_control_context
                            .as_ref()
                            .map(|r| r.resource_group_name.clone())
                            .unwrap_or_default(),
                        max_execution_duration_ms: ctx.max_execution_duration_ms,
                        key_only,
                        reverse,
                        sample_step,
                    }
                };

                if let Some(g) = req.downcast_ref::<kvrpcpb::GetRequest>() {
                    let ctx = g.context.as_ref().expect("get context");
                    seen_hook
                        .lock()
                        .unwrap()
                        .push(record("get", ctx, false, false, 0));
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        value: b"v".to_vec(),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(bg) = req.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                    let ctx = bg.context.as_ref().expect("batch_get context");
                    seen_hook
                        .lock()
                        .unwrap()
                        .push(record("batch_get", ctx, false, false, 0));
                    return Ok(Box::<kvrpcpb::BatchGetResponse>::default() as Box<dyn Any>);
                }
                if let Some(sc) = req.downcast_ref::<kvrpcpb::ScanRequest>() {
                    let ctx = sc.context.as_ref().expect("scan context");
                    seen_hook.lock().unwrap().push(record(
                        "scan",
                        ctx,
                        sc.key_only,
                        sc.reverse,
                        sc.sample_step,
                    ));
                    return Ok(Box::<kvrpcpb::ScanResponse>::default() as Box<dyn Any>);
                }
                unreachable!("unexpected request type")
            },
        )));

        let opts = TransactionOptions::new_optimistic()
            .read_only()
            .drop_check(super::CheckLevel::None)
            .priority(Some(kvrpcpb::CommandPri::High))
            .isolation_level(Some(kvrpcpb::IsolationLevel::RcCheckTs))
            .request_source(Some("external_oltp".to_owned()))
            .not_fill_cache(true)
            .task_id(9001)
            .resource_group_tag(b"rg-tag".to_vec())
            .resource_group_name("rg_default")
            .read_timeout(Some(Duration::from_millis(750)));

        let mut txn = Transaction::new(
            Timestamp::from_version(42),
            Arc::clone(&client),
            opts.clone(),
            Keyspace::Disable,
        );
        let _ = txn.get(b"k1".to_vec()).await.unwrap();
        let _: Vec<_> = txn
            .batch_get(vec![b"k2".to_vec(), b"k3".to_vec()])
            .await
            .unwrap()
            .collect();
        let _: Vec<_> = txn
            .scan(b"a".to_vec()..b"b".to_vec(), 10)
            .await
            .unwrap()
            .collect();

        // Owned KVScanner inherits non-timeout Context fields from TransactionOptions, while
        // scan read_timeout stays 0 unless explicitly set on ScanOptions (client-go scan.go:265).
        let scan_opts = super::ScanOptions::default()
            .reverse(true)
            .key_only(true)
            .sample_step(3)
            .batch_size(32);
        let mut kv_scanner =
            txn.owned_scanner((b"a".to_vec()..b"b".to_vec()).into(), scan_opts.clone());
        assert!(kv_scanner.next().await.unwrap().is_none());

        let mut kv_scanner_timed = txn.owned_scanner(
            (b"a".to_vec()..b"b".to_vec()).into(),
            scan_opts.read_timeout(Some(Duration::from_millis(250))),
        );
        assert!(kv_scanner_timed.next().await.unwrap().is_none());

        // MaxTS point get also carries all Context fields and read_timeout.
        let mut max_ts_txn = Transaction::new(
            Timestamp::from_version(u64::MAX),
            client,
            opts,
            Keyspace::Disable,
        );
        let _ = max_ts_txn.get(b"k_max".to_vec()).await.unwrap();

        let captured = std::mem::take(&mut *seen.lock().unwrap());
        let expected_base =
            |kind, key_only, reverse, sample_step, max_execution_duration_ms| SeenContext {
                kind,
                priority: kvrpcpb::CommandPri::High as i32,
                isolation_level: kvrpcpb::IsolationLevel::RcCheckTs as i32,
                // Sent to the leader: client-go `patchRequestSource` prefixes `leader_`.
                request_source: "leader_external_oltp".to_owned(),
                not_fill_cache: true,
                task_id: 9001,
                resource_group_tag: b"rg-tag".to_vec(),
                resource_group_name: "rg_default".to_owned(),
                max_execution_duration_ms,
                key_only,
                reverse,
                sample_step,
            };
        assert_eq!(
            captured,
            vec![
                expected_base("get", false, false, 0, 750),
                expected_base("batch_get", false, false, 0, 750),
                expected_base("scan", false, false, 0, 0),
                expected_base("scan", true, true, 3, 0),
                expected_base("scan", true, true, 3, 250),
                expected_base("get", false, false, 0, 750),
            ]
        );
    }

    #[tokio::test]
    async fn isolation_level_variants_forwarded_on_get_batch_get_and_scan() {
        let seen: Arc<std::sync::Mutex<Vec<(&'static str, i32)>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen_hook = Arc::clone(&seen);
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(g) = req.downcast_ref::<kvrpcpb::GetRequest>() {
                    seen_hook
                        .lock()
                        .unwrap()
                        .push(("get", g.context.as_ref().map_or(0, |c| c.isolation_level)));
                    return Ok(Box::new(kvrpcpb::GetResponse::default()) as Box<dyn Any>);
                }
                if let Some(bg) = req.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                    seen_hook.lock().unwrap().push((
                        "batch_get",
                        bg.context.as_ref().map_or(0, |c| c.isolation_level),
                    ));
                    return Ok(Box::<kvrpcpb::BatchGetResponse>::default() as Box<dyn Any>);
                }
                if let Some(sc) = req.downcast_ref::<kvrpcpb::ScanRequest>() {
                    seen_hook
                        .lock()
                        .unwrap()
                        .push(("scan", sc.context.as_ref().map_or(0, |c| c.isolation_level)));
                    return Ok(Box::<kvrpcpb::ScanResponse>::default() as Box<dyn Any>);
                }
                unreachable!("unexpected request type")
            },
        )));

        for level in [
            kvrpcpb::IsolationLevel::Si,
            kvrpcpb::IsolationLevel::Rc,
            kvrpcpb::IsolationLevel::RcCheckTs,
        ] {
            let opts = TransactionOptions::new_optimistic()
                .read_only()
                .drop_check(super::CheckLevel::None)
                .isolation_level(Some(level));
            let mut txn = Transaction::new(
                Timestamp::from_version(50),
                Arc::clone(&client),
                opts,
                Keyspace::Disable,
            );
            let _ = txn.get(b"k1".to_vec()).await.unwrap();
            let _: Vec<_> = txn.batch_get(vec![b"k2".to_vec()]).await.unwrap().collect();
            let _: Vec<_> = txn
                .scan(b"a".to_vec()..b"b".to_vec(), 10)
                .await
                .unwrap()
                .collect();
            let mut borrowed = txn.scanner(b"a".to_vec()..b"b".to_vec()).await.unwrap();
            assert!(borrowed.next().await.unwrap().is_none());
            drop(borrowed);
            let mut owned = txn.owned_scanner(
                (b"a".to_vec()..b"b".to_vec()).into(),
                super::ScanOptions::default(),
            );
            assert!(owned.next().await.unwrap().is_none());

            // ScanOptions::isolation_level can override TransactionOptions cleanly.
            let mut overridden = txn.owned_scanner(
                (b"a".to_vec()..b"b".to_vec()).into(),
                super::ScanOptions::default()
                    .isolation_level(Some(kvrpcpb::IsolationLevel::RcCheckTs)),
            );
            assert!(overridden.next().await.unwrap().is_none());

            let expected = level as i32;
            let got = std::mem::take(&mut *seen.lock().unwrap());
            assert_eq!(
                got,
                vec![
                    ("get", expected),
                    ("batch_get", expected),
                    ("scan", expected),
                    ("scan", expected),
                    ("scan", expected),
                    ("scan", kvrpcpb::IsolationLevel::RcCheckTs as i32),
                ]
            );
        }
    }

    fn rr4_multi_peer_region() -> crate::region::RegionWithLeader {
        let p41 = crate::proto::metapb::Peer {
            id: 11,
            store_id: 41,
            ..Default::default()
        };
        let p44 = crate::proto::metapb::Peer {
            id: 12,
            store_id: 44,
            ..Default::default()
        };
        let p45 = crate::proto::metapb::Peer {
            id: 13,
            store_id: 45,
            ..Default::default()
        };
        crate::region::RegionWithLeader::new(
            crate::proto::metapb::Region {
                id: 1,
                region_epoch: Some(crate::proto::metapb::RegionEpoch {
                    conf_ver: 1,
                    version: 1,
                }),
                peers: vec![p41.clone(), p44, p45],
                ..Default::default()
            },
            Some(p41),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn rr4_transaction_reads_set_replica_read_and_writes_stay_leader() {
        #[derive(Clone, Debug, PartialEq, Eq)]
        struct RpcLog {
            cmd: &'static str,
            store_id: u64,
            replica_read: bool,
            stale_read: bool,
        }

        let logs = Arc::new(Mutex::new(Vec::<RpcLog>::new()));
        let logs_hook = Arc::clone(&logs);
        let region = rr4_multi_peer_region();
        let region_for_key = region.clone();
        let region_for_end = region.clone();

        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let record = |cmd: &'static str, ctx: Option<&kvrpcpb::Context>| {
                let ctx = ctx.expect("context");
                logs_hook.lock().unwrap().push(RpcLog {
                    cmd,
                    store_id: ctx.peer.as_ref().expect("peer").store_id,
                    replica_read: ctx.replica_read,
                    stale_read: ctx.stale_read,
                });
            };
            if let Some(r) = req.downcast_ref::<kvrpcpb::GetRequest>() {
                record("get", r.context.as_ref());
                return Ok(Box::new(kvrpcpb::GetResponse {
                    value: b"v".to_vec(),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                record("batch_get", r.context.as_ref());
                return Ok(Box::new(kvrpcpb::BatchGetResponse {
                    pairs: r
                        .keys
                        .iter()
                        .map(|k| kvrpcpb::KvPair {
                            key: k.clone(),
                            value: b"v".to_vec(),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::ScanRequest>() {
                record("scan", r.context.as_ref());
                return Ok(Box::<kvrpcpb::ScanResponse>::default() as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::PrewriteRequest>() {
                record("prewrite", r.context.as_ref());
                return Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::CommitRequest>() {
                record("commit", r.context.as_ref());
                return Ok(Box::<kvrpcpb::CommitResponse>::default() as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::PessimisticLockRequest>() {
                record("pessimistic_lock", r.context.as_ref());
                return Ok(Box::new(kvrpcpb::PessimisticLockResponse::default()) as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::BatchRollbackRequest>() {
                record("rollback", r.context.as_ref());
                return Ok(Box::new(kvrpcpb::BatchRollbackResponse::default()) as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::PessimisticRollbackRequest>() {
                record("pessimistic_rollback", r.context.as_ref());
                return Ok(
                    Box::new(kvrpcpb::PessimisticRollbackResponse::default()) as Box<dyn Any>
                );
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::TxnHeartBeatRequest>() {
                record("heartbeat", r.context.as_ref());
                return Ok(Box::new(kvrpcpb::TxnHeartBeatResponse::default()) as Box<dyn Any>);
            }
            unreachable!("unexpected request type")
        });

        let pd_client = Arc::new(
            MockPdClient::new(kv)
                .with_region_for_key_hook(move |_| Ok(region_for_key.clone()))
                .with_region_for_end_key_hook(move |_| Ok(region_for_end.clone()))
                .with_store_labels_hook(|store_id| {
                    let zone = if store_id == 44 { "z1" } else { "z2" };
                    Ok(vec![crate::proto::metapb::StoreLabel {
                        key: "zone".to_owned(),
                        value: zone.to_owned(),
                    }])
                }),
        );

        let mut txn = Transaction::new(
            Timestamp::from_version(100),
            Arc::clone(&pd_client),
            TransactionOptions::new_optimistic()
                .drop_check(super::CheckLevel::None)
                .replica_read(crate::ReplicaRead::follower()),
            Keyspace::Disable,
        );
        assert_eq!(txn.replica_read(), &crate::ReplicaRead::follower());

        assert_eq!(txn.get(b"k1".to_vec()).await.unwrap(), Some(b"v".to_vec()));
        assert!(txn.key_exists(b"k2".to_vec()).await.unwrap());
        let _: Vec<_> = txn.batch_get(vec![b"k3".to_vec()]).await.unwrap().collect();
        let _: Vec<_> = txn
            .scan(b"a".to_vec()..b"z".to_vec(), 4)
            .await
            .unwrap()
            .collect();
        let _: Vec<_> = txn
            .scan_keys(b"a".to_vec()..b"z".to_vec(), 4)
            .await
            .unwrap()
            .collect();
        let _: Vec<_> = txn
            .scan_reverse(b"a".to_vec()..b"z".to_vec(), 4)
            .await
            .unwrap()
            .collect();
        let _: Vec<_> = txn
            .scan_keys_reverse(b"a".to_vec()..b"z".to_vec(), 4)
            .await
            .unwrap()
            .collect();

        // Set Mixed with zone=z1 via set_replica_read: must route to store 44 with replica_read = true.
        let closest =
            crate::ReplicaRead::mixed().with_match_labels(vec![crate::proto::metapb::StoreLabel {
                key: "zone".to_owned(),
                value: "z1".to_owned(),
            }]);
        txn.set_replica_read(closest.clone());
        assert_eq!(txn.replica_read(), &closest);
        let _ = txn.get(b"k_closest".to_vec()).await.unwrap();

        // Switch dynamically back to Leader -> must target 41 with replica_read = false.
        txn.set_replica_read(crate::ReplicaRead::leader());
        let _ = txn.get(b"k_leader".to_vec()).await.unwrap();

        // Switch back to Follower, then mutate and commit -> Prewrite, Commit, and HeartBeat MUST
        // all go to leader (41) with replica_read = false!
        txn.set_replica_read(crate::ReplicaRead::follower());
        txn.put(b"w1".to_vec(), b"val".to_vec()).await.unwrap();
        let _ = txn.send_heart_beat().await.unwrap();
        let _ = txn.commit().await.unwrap();

        // Pessimistic lock & rollback + optimistic rollback with Follower configured stay Leader.
        let mut ptxn = Transaction::new(
            Timestamp::from_version(200),
            Arc::clone(&pd_client),
            TransactionOptions::new_pessimistic()
                .drop_check(super::CheckLevel::None)
                .replica_read(crate::ReplicaRead::follower()),
            Keyspace::Disable,
        );
        ptxn.put(b"p1".to_vec(), b"pv".to_vec()).await.unwrap();
        ptxn.rollback().await.unwrap();

        // Max-TS point get honors Follower mode.
        let mut max_txn = Transaction::new(
            Timestamp::from_version(u64::MAX),
            pd_client,
            TransactionOptions::new_optimistic()
                .read_only()
                .drop_check(super::CheckLevel::None)
                .replica_read(crate::ReplicaRead::follower()),
            Keyspace::Disable,
        );
        assert_eq!(
            max_txn.get(b"k_max".to_vec()).await.unwrap(),
            Some(b"v".to_vec())
        );

        let recorded = logs.lock().unwrap();
        // First 7 calls: get, key_exists, batch_get, scan, scan_keys, scan_reverse, scan_keys_reverse
        for log in &recorded[..7] {
            assert!(matches!(log.store_id, 44 | 45) && log.replica_read && !log.stale_read);
        }
        assert_eq!(
            recorded[7],
            RpcLog {
                cmd: "get",
                store_id: 44,
                replica_read: true,
                stale_read: false,
            }
        );
        assert_eq!(
            recorded[8],
            RpcLog {
                cmd: "get",
                store_id: 41,
                replica_read: false,
                stale_read: false,
            }
        );
        for log in &recorded[9..recorded.len() - 1] {
            assert!(
                matches!(
                    log.cmd,
                    "heartbeat"
                        | "prewrite"
                        | "commit"
                        | "pessimistic_lock"
                        | "rollback"
                        | "pessimistic_rollback"
                ),
                "unexpected cmd {log:?}"
            );
            assert_eq!(log.store_id, 41);
            assert!(!log.replica_read);
            assert!(!log.stale_read);
        }
        let max_ts_log = recorded.last().unwrap();
        assert_eq!(max_ts_log.cmd, "get");
        assert!(matches!(max_ts_log.store_id, 44 | 45));
        assert!(max_ts_log.replica_read);
        assert!(!max_ts_log.stale_read);
    }

    /// SR0: `TransactionOptions::stale_read` makes `get` / `batch_get` stale reads with
    /// client-go's selector rules; `scan` and a transaction without the option are unchanged.
    #[tokio::test(start_paused = true)]
    async fn stale_read_get_and_batch_get_fall_back_to_leader_like_client_go() {
        #[derive(Clone, Debug, PartialEq, Eq)]
        struct Rpc {
            cmd: &'static str,
            key: Vec<u8>,
            store_id: u64,
            replica_read: bool,
            stale_read: bool,
        }
        let rpcs = Arc::new(Mutex::new(Vec::<Rpc>::new()));
        let rpcs_hook = Arc::clone(&rpcs);
        let locked = Arc::new(Mutex::new(std::collections::HashSet::from([
            b"locked".to_vec(),
            b"bg-locked".to_vec(),
        ])));
        // Leader 41 (z2), follower 44 (z1), learner 45 (z3).
        let p41 = crate::proto::metapb::Peer {
            id: 11,
            store_id: 41,
            ..Default::default()
        };
        let region = crate::region::RegionWithLeader::new(
            crate::proto::metapb::Region {
                id: 1,
                region_epoch: Some(crate::proto::metapb::RegionEpoch {
                    conf_ver: 1,
                    version: 1,
                }),
                peers: vec![
                    p41.clone(),
                    crate::proto::metapb::Peer {
                        id: 12,
                        store_id: 44,
                        ..Default::default()
                    },
                    crate::proto::metapb::Peer {
                        id: 13,
                        store_id: 45,
                        role: crate::proto::metapb::PeerRole::Learner as i32,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
            Some(p41),
        );
        let region_for_end = region.clone();
        let lock_err = |key: &[u8]| kvrpcpb::KeyError {
            locked: Some(kvrpcpb::LockInfo {
                primary_lock: key.to_vec(),
                lock_version: 55,
                key: key.to_vec(),
                lock_ttl: 5000,
                ..Default::default()
            }),
            ..Default::default()
        };
        let not_ready = || crate::proto::errorpb::Error {
            data_is_not_ready: Some(crate::proto::errorpb::DataIsNotReady {
                region_id: 1,
                peer_id: 12,
                safe_ts: 90,
            }),
            ..Default::default()
        };

        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let record = |cmd, key: &[u8], ctx: Option<&kvrpcpb::Context>| {
                let ctx = ctx.expect("context");
                rpcs_hook.lock().unwrap().push(Rpc {
                    cmd,
                    key: key.to_vec(),
                    store_id: ctx.peer.as_ref().expect("peer").store_id,
                    replica_read: ctx.replica_read,
                    stale_read: ctx.stale_read,
                });
                ctx.stale_read
            };
            if let Some(r) = req.downcast_ref::<kvrpcpb::GetRequest>() {
                let stale = record("get", &r.key, r.context.as_ref());
                if r.key == b"not-ready" && stale {
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        region_error: Some(Box::new(not_ready())),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if locked.lock().unwrap().remove(&r.key) {
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        error: Some(Box::new(lock_err(&r.key))),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                return Ok(Box::new(kvrpcpb::GetResponse {
                    value: b"v".to_vec(),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                record("batch_get", &r.keys[0], r.context.as_ref());
                let key = r.keys[0].clone();
                if locked.lock().unwrap().remove(&key) {
                    return Ok(Box::new(kvrpcpb::BatchGetResponse {
                        pairs: vec![kvrpcpb::KvPair {
                            error: Some(Box::new(lock_err(&key))),
                            key,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                return Ok(Box::new(kvrpcpb::BatchGetResponse {
                    pairs: vec![kvrpcpb::KvPair {
                        key,
                        value: b"v".to_vec(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::ScanRequest>() {
                record("scan", &r.start_key, r.context.as_ref());
                return Ok(Box::<kvrpcpb::ScanResponse>::default() as Box<dyn Any>);
            }
            if req
                .downcast_ref::<kvrpcpb::CheckTxnStatusRequest>()
                .is_some()
            {
                return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                    commit_version: 90,
                    action: kvrpcpb::Action::NoAction as i32,
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if req.downcast_ref::<kvrpcpb::ResolveLockRequest>().is_some() {
                return Ok(Box::new(kvrpcpb::ResolveLockResponse::default()) as Box<dyn Any>);
            }
            unreachable!("unexpected request type")
        });
        let pd_client = Arc::new(
            MockPdClient::new(kv)
                .with_region_for_key_hook(move |_| Ok(region.clone()))
                .with_region_for_end_key_hook(move |_| Ok(region_for_end.clone()))
                .with_store_labels_hook(|store_id| {
                    let zone = match store_id {
                        44 => "z1",
                        45 => "z3",
                        _ => "z2",
                    };
                    Ok(vec![crate::proto::metapb::StoreLabel {
                        key: "zone".to_owned(),
                        value: zone.to_owned(),
                    }])
                }),
        );
        // The labels make the first stale target deterministic: follower 44.
        let closest = crate::ReplicaRead::leader().with_match_labels(vec![
            crate::proto::metapb::StoreLabel {
                key: "zone".to_owned(),
                value: "z1".to_owned(),
            },
        ]);
        let mut snapshot = Transaction::new(
            Timestamp::from_version(100),
            Arc::clone(&pd_client),
            TransactionOptions::new_optimistic()
                .read_only()
                .drop_check(super::CheckLevel::None)
                .replica_read(closest.clone())
                .stale_read(true),
            Keyspace::Disable,
        );
        assert!(snapshot.is_stale_read());

        let rpc = |cmd, key: &[u8], store_id, replica_read, stale_read| Rpc {
            cmd,
            key: key.to_vec(),
            store_id,
            replica_read,
            stale_read,
        };
        let take = || std::mem::take(&mut *rpcs.lock().unwrap());

        // Plain stale read: one RPC to the matching follower with `stale_read`.
        assert_eq!(
            snapshot.get(b"k".to_vec()).await.unwrap(),
            Some(b"v".to_vec())
        );
        assert_eq!(take(), vec![rpc("get", b"k", 44, false, true)]);

        // `DataIsNotReady`: retried at once on the leader without `stale_read`.
        assert_eq!(
            snapshot.get(b"not-ready".to_vec()).await.unwrap(),
            Some(b"v".to_vec())
        );
        assert_eq!(
            take(),
            vec![
                rpc("get", b"not-ready", 44, false, true),
                rpc("get", b"not-ready", 41, false, false),
            ]
        );

        // A lock: resolved, then the Get goes to the leader without `stale_read`
        // (`DisableStaleReadMeetLock`).
        assert_eq!(
            snapshot.get(b"locked".to_vec()).await.unwrap(),
            Some(b"v".to_vec())
        );
        assert_eq!(
            take(),
            vec![
                rpc("get", b"locked", 44, false, true),
                rpc("get", b"locked", 41, false, false),
            ]
        );

        // A BatchGet that meets a lock rebuilds its request with the snapshot's replica read
        // policy (here `Leader`): a leader read.
        let pairs: Vec<_> = snapshot
            .batch_get(vec![b"bg-locked".to_vec()])
            .await
            .unwrap()
            .collect();
        assert_eq!(pairs.len(), 1);
        assert_eq!(
            take(),
            vec![
                rpc("batch_get", b"bg-locked", 44, false, true),
                rpc("batch_get", b"bg-locked", 41, false, false),
            ]
        );
        let pairs: Vec<_> = snapshot
            .batch_get(vec![b"bg".to_vec()])
            .await
            .unwrap()
            .collect();
        assert_eq!(pairs.len(), 1);
        assert_eq!(take(), vec![rpc("batch_get", b"bg", 44, false, true)]);

        // Scans never go out as stale reads (client-go's Scanner does not either).
        let _: Vec<_> = snapshot
            .scan(b"a".to_vec()..b"z".to_vec(), 4)
            .await
            .unwrap()
            .collect();
        let scans = take();
        assert!(
            !scans.is_empty() && scans.iter().all(|r| !r.stale_read),
            "{scans:?}"
        );

        // Turning the option off: plain leader reads again.
        snapshot.set_stale_read(false);
        snapshot.set_replica_read(crate::ReplicaRead::leader());
        assert!(!snapshot.is_stale_read());
        assert_eq!(
            snapshot.get(b"k2".to_vec()).await.unwrap(),
            Some(b"v".to_vec())
        );
        assert_eq!(take(), vec![rpc("get", b"k2", 41, false, false)]);
    }

    /// SR0 review: the two edge cases where client-go starts a new `SendReqCtx` for the same
    /// read. After a lock the read is no stale read any more, so a re-split after the leader
    /// retry is a plain leader read; a `Get` whose stale selector cleared `req.StaleRead`
    /// (after `DataIsNotReady`) is re-sent as a non-stale `Mixed` read; a `BatchGet` region is
    /// rebuilt with `EnableStaleWithMixedReplicaRead` and is a stale read again. A writing
    /// transaction ignores the option.
    #[tokio::test(start_paused = true)]
    async fn stale_read_re_split_after_lock_or_data_is_not_ready_like_client_go() {
        #[derive(Clone, Debug, PartialEq, Eq)]
        struct Rpc {
            cmd: &'static str,
            store_id: u64,
            replica_read: bool,
            stale_read: bool,
        }
        let rpcs = Arc::new(Mutex::new(Vec::<Rpc>::new()));
        let rpcs_hook = Arc::clone(&rpcs);
        // Keys that answer with a lock once, and keys whose leader answers `EpochNotMatch` once.
        let locked = Arc::new(Mutex::new(std::collections::HashSet::from([
            b"lock-epoch".to_vec()
        ])));
        let epoch = Arc::new(Mutex::new(std::collections::HashSet::from([
            b"lock-epoch".to_vec(),
            b"nr-epoch".to_vec(),
            b"bg-nr-epoch".to_vec(),
        ])));
        // Leader 41 (z2), follower 44 (z1), learner 45 (z3).
        let p41 = crate::proto::metapb::Peer {
            id: 11,
            store_id: 41,
            ..Default::default()
        };
        let region = crate::region::RegionWithLeader::new(
            crate::proto::metapb::Region {
                id: 1,
                region_epoch: Some(crate::proto::metapb::RegionEpoch {
                    conf_ver: 1,
                    version: 1,
                }),
                peers: vec![
                    p41.clone(),
                    crate::proto::metapb::Peer {
                        id: 12,
                        store_id: 44,
                        ..Default::default()
                    },
                    crate::proto::metapb::Peer {
                        id: 13,
                        store_id: 45,
                        role: crate::proto::metapb::PeerRole::Learner as i32,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
            Some(p41),
        );
        let region_for_end = region.clone();
        let lock_err = |key: &[u8]| kvrpcpb::KeyError {
            locked: Some(kvrpcpb::LockInfo {
                primary_lock: key.to_vec(),
                lock_version: 55,
                key: key.to_vec(),
                lock_ttl: 5000,
                ..Default::default()
            }),
            ..Default::default()
        };
        // `None`: answer with a value.
        let region_error = move |key: &[u8], ctx: &kvrpcpb::Context| {
            let store_id = ctx.peer.as_ref().expect("peer").store_id;
            if ctx.stale_read && key.ends_with(b"nr-epoch") {
                return Some(crate::proto::errorpb::Error {
                    data_is_not_ready: Some(crate::proto::errorpb::DataIsNotReady {
                        region_id: 1,
                        peer_id: 12,
                        safe_ts: 90,
                    }),
                    ..Default::default()
                });
            }
            if store_id == 41 && epoch.lock().unwrap().remove(key) {
                return Some(crate::proto::errorpb::Error {
                    epoch_not_match: Some(crate::proto::errorpb::EpochNotMatch::default()),
                    ..Default::default()
                });
            }
            None
        };

        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let record = |cmd, ctx: Option<&kvrpcpb::Context>| {
                let ctx = ctx.expect("context");
                rpcs_hook.lock().unwrap().push(Rpc {
                    cmd,
                    store_id: ctx.peer.as_ref().expect("peer").store_id,
                    replica_read: ctx.replica_read,
                    stale_read: ctx.stale_read,
                });
                ctx.clone()
            };
            if let Some(r) = req.downcast_ref::<kvrpcpb::GetRequest>() {
                let ctx = record("get", r.context.as_ref());
                if let Some(err) = region_error(&r.key, &ctx) {
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        region_error: Some(Box::new(err)),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if locked.lock().unwrap().remove(&r.key) {
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        error: Some(Box::new(lock_err(&r.key))),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                return Ok(Box::new(kvrpcpb::GetResponse {
                    value: b"v".to_vec(),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                let ctx = record("batch_get", r.context.as_ref());
                let key = r.keys[0].clone();
                if let Some(err) = region_error(&key, &ctx) {
                    return Ok(Box::new(kvrpcpb::BatchGetResponse {
                        region_error: Some(Box::new(err)),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                return Ok(Box::new(kvrpcpb::BatchGetResponse {
                    pairs: vec![kvrpcpb::KvPair {
                        key,
                        value: b"v".to_vec(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if req
                .downcast_ref::<kvrpcpb::CheckTxnStatusRequest>()
                .is_some()
            {
                return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                    commit_version: 90,
                    action: kvrpcpb::Action::NoAction as i32,
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if req.downcast_ref::<kvrpcpb::ResolveLockRequest>().is_some() {
                return Ok(Box::new(kvrpcpb::ResolveLockResponse::default()) as Box<dyn Any>);
            }
            unreachable!("unexpected request type")
        });
        let pd_client = Arc::new(
            MockPdClient::new(kv)
                .with_region_for_key_hook(move |_| Ok(region.clone()))
                .with_region_for_end_key_hook(move |_| Ok(region_for_end.clone()))
                .with_store_labels_hook(|store_id| {
                    let zone = match store_id {
                        44 => "z1",
                        45 => "z3",
                        _ => "z2",
                    };
                    Ok(vec![crate::proto::metapb::StoreLabel {
                        key: "zone".to_owned(),
                        value: zone.to_owned(),
                    }])
                }),
        );
        // A `Mixed` policy preferring follower 44: only the stale-read state can send a read
        // to the leader.
        let closest =
            crate::ReplicaRead::mixed().with_match_labels(vec![crate::proto::metapb::StoreLabel {
                key: "zone".to_owned(),
                value: "z1".to_owned(),
            }]);
        let options = TransactionOptions::new_optimistic()
            .drop_check(super::CheckLevel::None)
            .replica_read(closest)
            .stale_read(true);
        let mut snapshot = Transaction::new(
            Timestamp::from_version(100),
            Arc::clone(&pd_client),
            options.clone().read_only(),
            Keyspace::Disable,
        );
        let rpc = |cmd, store_id, replica_read, stale_read| Rpc {
            cmd,
            store_id,
            replica_read,
            stale_read,
        };
        let take = || std::mem::take(&mut *rpcs.lock().unwrap());

        // Get -> lock -> resolve -> leader retry gets `EpochNotMatch` -> the next attempt is a
        // leader read without replica read (client-go: `DisableStaleReadMeetLock` left the
        // reused request at `StaleRead = false`, `ReplicaReadType = Leader`).
        assert_eq!(
            snapshot.get(b"lock-epoch".to_vec()).await.unwrap(),
            Some(b"v".to_vec())
        );
        assert_eq!(
            take(),
            vec![
                rpc("get", 44, false, true),
                rpc("get", 41, false, false),
                rpc("get", 41, false, false),
            ]
        );

        // Get -> `DataIsNotReady` -> leader read gets `EpochNotMatch` -> re-split: the reused
        // request has `StaleRead = false` and `ReplicaReadType = Mixed`, so a replica read to
        // the matching follower without `stale_read`.
        assert_eq!(
            snapshot.get(b"nr-epoch".to_vec()).await.unwrap(),
            Some(b"v".to_vec())
        );
        assert_eq!(
            take(),
            vec![
                rpc("get", 44, false, true),
                rpc("get", 41, false, false),
                rpc("get", 44, true, false),
            ]
        );

        // The same for a BatchGet: the re-split region request is rebuilt with
        // `EnableStaleWithMixedReplicaRead` (snapshot.go:610-627), a stale read again (here
        // `DataIsNotReady` again, then the leader).
        let pairs: Vec<_> = snapshot
            .batch_get(vec![b"bg-nr-epoch".to_vec()])
            .await
            .unwrap()
            .collect();
        assert_eq!(pairs.len(), 1);
        assert_eq!(
            take(),
            vec![
                rpc("batch_get", 44, false, true),
                rpc("batch_get", 41, false, false),
                rpc("batch_get", 44, false, true),
                rpc("batch_get", 41, false, false),
            ]
        );

        // A writing transaction ignores the option.
        let mut txn = Transaction::new(
            Timestamp::from_version(100),
            Arc::clone(&pd_client),
            options,
            Keyspace::Disable,
        );
        assert_eq!(
            txn.get(b"plain".to_vec()).await.unwrap(),
            Some(b"v".to_vec())
        );
        assert_eq!(take(), vec![rpc("get", 44, true, false)]);
    }

    #[rstest::rstest]
    #[case(100)]
    #[case(u64::MAX)]
    #[tokio::test(start_paused = true)]
    async fn rr4_follower_key_is_locked_resolves_on_leader_and_retries_as_follower(
        #[case] start_ts: u64,
    ) {
        #[derive(Clone, Debug, PartialEq, Eq)]
        struct SeenRpc {
            cmd: &'static str,
            store_id: u64,
            replica_read: bool,
            resolved_locks: Vec<u64>,
            committed_locks: Vec<u64>,
        }

        let rpcs = Arc::new(Mutex::new(Vec::<SeenRpc>::new()));
        let rpcs_hook = Arc::clone(&rpcs);
        let locked_once = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let locked_flag = Arc::clone(&locked_once);
        let bg_locked_once = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let bg_locked_flag = Arc::clone(&bg_locked_once);
        let region = rr4_multi_peer_region();

        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            let push = |cmd: &'static str, ctx: Option<&kvrpcpb::Context>| {
                let ctx = ctx.expect("context");
                rpcs_hook.lock().unwrap().push(SeenRpc {
                    cmd,
                    store_id: ctx.peer.as_ref().expect("peer").store_id,
                    replica_read: ctx.replica_read,
                    resolved_locks: ctx.resolved_locks.clone(),
                    committed_locks: ctx.committed_locks.clone(),
                });
            };
            if let Some(get) = req.downcast_ref::<kvrpcpb::GetRequest>() {
                push("get", get.context.as_ref());
                if locked_flag.swap(false, Ordering::SeqCst) {
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        error: Some(Box::new(kvrpcpb::KeyError {
                            locked: Some(kvrpcpb::LockInfo {
                                primary_lock: b"primary".to_vec(),
                                lock_version: 55,
                                key: b"k1".to_vec(),
                                lock_ttl: 5000,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                return Ok(Box::new(kvrpcpb::GetResponse {
                    value: b"unlocked".to_vec(),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if let Some(bg) = req.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                push("batch_get", bg.context.as_ref());
                if bg_locked_flag.swap(false, Ordering::SeqCst) {
                    return Ok(Box::new(kvrpcpb::BatchGetResponse {
                        pairs: vec![kvrpcpb::KvPair {
                            error: Some(Box::new(kvrpcpb::KeyError {
                                locked: Some(kvrpcpb::LockInfo {
                                    primary_lock: b"k2".to_vec(),
                                    lock_version: 55,
                                    key: b"k2".to_vec(),
                                    lock_ttl: 5000,
                                    ..Default::default()
                                }),
                                ..Default::default()
                            })),
                            key: b"k2".to_vec(),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                return Ok(Box::new(kvrpcpb::BatchGetResponse {
                    pairs: vec![kvrpcpb::KvPair {
                        key: b"k2".to_vec(),
                        value: b"bg-unlocked".to_vec(),
                        ..Default::default()
                    }],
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

        let pd_client =
            Arc::new(MockPdClient::new(kv).with_region_for_key_hook(move |_| Ok(region.clone())));
        let mut txn = Transaction::new(
            Timestamp::from_version(start_ts),
            pd_client,
            TransactionOptions::new_optimistic()
                .read_only()
                .drop_check(super::CheckLevel::None)
                .replica_read(crate::ReplicaRead::follower()),
            Keyspace::Disable,
        );

        assert_eq!(
            txn.get(b"k1".to_vec()).await.unwrap(),
            Some(b"unlocked".to_vec())
        );
        if start_ts != u64::MAX {
            let pairs: Vec<_> = txn.batch_get(vec![b"k2".to_vec()]).await.unwrap().collect();
            assert_eq!(
                pairs,
                vec![crate::KvPair::new(b"k2".to_vec(), b"bg-unlocked".to_vec())]
            );
        }

        // Allow spawned background `ResolveLock` cleanup tasks to finish.
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }

        let log = rpcs.lock().unwrap();
        let get_rpcs: Vec<_> = log.iter().filter(|r| r.cmd == "get").collect();
        assert_eq!(get_rpcs.len(), 2);
        assert!(matches!(get_rpcs[0].store_id, 44 | 45) && get_rpcs[0].replica_read);
        assert!(matches!(get_rpcs[1].store_id, 44 | 45) && get_rpcs[1].replica_read);
        assert_eq!(get_rpcs[1].committed_locks, vec![55]);

        if start_ts != u64::MAX {
            let bg_rpcs: Vec<_> = log.iter().filter(|r| r.cmd == "batch_get").collect();
            assert_eq!(bg_rpcs.len(), 2);
            assert!(matches!(bg_rpcs[0].store_id, 44 | 45) && bg_rpcs[0].replica_read);
            assert!(matches!(bg_rpcs[1].store_id, 44 | 45) && bg_rpcs[1].replica_read);
            assert!(bg_rpcs[1].committed_locks.contains(&55));
        }

        let resolver_rpcs: Vec<_> = log
            .iter()
            .filter(|r| matches!(r.cmd, "check_txn_status" | "resolve_lock"))
            .collect();
        assert!(
            resolver_rpcs.iter().any(|r| r.cmd == "check_txn_status")
                && resolver_rpcs.iter().any(|r| r.cmd == "resolve_lock"),
            "expected both CheckTxnStatus and ResolveLock RPCs: {resolver_rpcs:?}"
        );
        assert!(
            resolver_rpcs
                .iter()
                .all(|r| r.store_id == 41 && !r.replica_read),
            "lock resolution RPCs must always target leader with replica_read = false: {resolver_rpcs:?}"
        );
    }

    // go: client-go transaction.actionPrewrite.handleSingleBatch L2
    //
    // Verifies that:
    // 1. Single-region 1PC returning `one_pc_commit_ts == 0` (and `min_commit_ts == 0`) falls
    //    back cleanly to 2PC `Commit` instead of returning `OnePcFailure` and leaking locks.
    // 2. Single-region 1PC returning `one_pc_commit_ts == 0` with non-zero `min_commit_ts`
    //    returns `Error::ProtocolViolation`.
    // 3. Async commit returning `min_commit_ts == 0` falls back cleanly to 2PC `Commit` instead
    //    of committing at timestamp 0.
    #[tokio::test]
    async fn one_pc_and_async_commit_zero_ts_fall_back_to_2pc() {
        // Case 1: 1PC fallback (`one_pc_commit_ts = 0, min_commit_ts = 0`) -> 2PC Commit.
        let commit_primary_calls = Arc::new(AtomicUsize::new(0));
        let commit_hook = commit_primary_calls.clone();
        let pd1 = Arc::new(
            MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::PrewriteRequest>() {
                    assert!(req.try_one_pc);
                    return Ok(Box::new(kvrpcpb::PrewriteResponse {
                        one_pc_commit_ts: 0,
                        min_commit_ts: 0,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::CommitRequest>() {
                    assert_eq!(req.commit_version, 25);
                    commit_hook.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::CommitResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected RPC in 1PC fallback test");
            }))
            .with_timestamp_hook(|| Timestamp::from_version(25)),
        );
        let mut txn1 = Transaction::new(
            Timestamp::from_version(10),
            pd1,
            TransactionOptions::new_optimistic()
                .try_one_pc()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn1.put(vec![1u8], b"v1".to_vec()).await.unwrap();
        let commit_ts = txn1
            .commit()
            .await
            .unwrap()
            .expect("expected 2PC commit_ts");
        assert_eq!(commit_ts.version(), 25);
        assert_eq!(commit_primary_calls.load(Ordering::SeqCst), 1);

        // Case 2: 1PC protocol violation (`one_pc_commit_ts = 0, min_commit_ts != 0`).
        let pd2 = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::PrewriteRequest>() {
                    return Ok(Box::new(kvrpcpb::PrewriteResponse {
                        one_pc_commit_ts: 0,
                        min_commit_ts: 42,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::BatchRollbackRequest>() {
                    return Ok(Box::<kvrpcpb::BatchRollbackResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected RPC in 1PC protocol violation test");
            },
        )));
        let mut txn2 = Transaction::new(
            Timestamp::from_version(10),
            pd2,
            TransactionOptions::new_optimistic()
                .try_one_pc()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn2.put(vec![1u8], b"v1".to_vec()).await.unwrap();
        let err = txn2.commit().await.unwrap_err();
        assert!(
            matches!(err, crate::Error::ProtocolViolation { .. }),
            "expected ProtocolViolation, got {err:?}"
        );

        // Case 3: Async commit fallback (`min_commit_ts = 0`) -> 2PC Commit (not commit_ts = 0).
        let ac_commit_calls = Arc::new(AtomicUsize::new(0));
        let ac_commit_hook = ac_commit_calls.clone();
        let pd3 = Arc::new(
            MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::PrewriteRequest>() {
                    assert!(req.use_async_commit);
                    return Ok(Box::new(kvrpcpb::PrewriteResponse {
                        min_commit_ts: 0,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::CommitRequest>() {
                    assert_eq!(req.commit_version, 35);
                    ac_commit_hook.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::CommitResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected RPC in async-commit fallback test");
            }))
            .with_timestamp_hook(|| Timestamp::from_version(35)),
        );
        let mut txn3 = Transaction::new(
            Timestamp::from_version(10),
            pd3,
            TransactionOptions::new_optimistic()
                .use_async_commit()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn3.put(vec![1u8], b"v1".to_vec()).await.unwrap();
        let ac_commit_ts = txn3
            .commit()
            .await
            .unwrap()
            .expect("expected 2PC fallback commit_ts");
        assert_eq!(ac_commit_ts.version(), 35);
        assert_eq!(ac_commit_calls.load(Ordering::SeqCst), 1);
    }

    // go: client-go transaction.twoPhaseCommitter.execute L2
    #[tokio::test]
    async fn one_pc_and_async_commit_prewrite_sets_min_and_max_commit_ts() {
        use super::{TransactionKind, ASYNC_COMMIT_SAFE_WINDOW_MS, TS_LOGICAL_BITS};
        let start_ts = 100u64 << TS_LOGICAL_BITS;
        let latest_ts = (150u64 << TS_LOGICAL_BITS) + 7;

        // Case 1: 1PC optimistic prewrite fetches fresh PD TSO (`latest_ts + 1`) for
        // `min_commit_ts`, sets `max_commit_ts >= start_ts + safe_window`, and keeps
        // `secondaries` empty when `use_async_commit == false`.
        let seen_1pc = Arc::new(Mutex::new(None::<(u64, u64, bool, Vec<Vec<u8>>)>));
        let seen_1pc_hook = seen_1pc.clone();
        let pd1 = Arc::new(
            MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::PrewriteRequest>() {
                    *seen_1pc_hook.lock().unwrap() = Some((
                        req.min_commit_ts,
                        req.max_commit_ts,
                        req.try_one_pc,
                        req.secondaries.clone(),
                    ));
                    return Ok(Box::new(kvrpcpb::PrewriteResponse {
                        one_pc_commit_ts: req.min_commit_ts,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                panic!("unexpected RPC in 1PC commit_ts bounds test");
            }))
            .with_timestamp_hook(move || Timestamp::from_version(latest_ts)),
        );
        let mut txn1 = Transaction::new(
            Timestamp::from_version(start_ts),
            pd1,
            TransactionOptions::new_optimistic()
                .try_one_pc()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn1.put(vec![1u8], b"v1".to_vec()).await.unwrap();
        txn1.put(vec![2u8], b"v2".to_vec()).await.unwrap();
        let ts1 = txn1.commit().await.unwrap().expect("expected 1PC ts");
        assert_eq!(ts1.version(), latest_ts + 1);
        let (min_ts, max_ts, try_one_pc, secondaries) = seen_1pc.lock().unwrap().take().unwrap();
        assert_eq!(min_ts, latest_ts + 1);
        assert!(
            max_ts >= start_ts + (ASYNC_COMMIT_SAFE_WINDOW_MS << TS_LOGICAL_BITS),
            "expected max_commit_ts ({max_ts}) >= start_ts + 2s"
        );
        assert!(try_one_pc);
        assert!(secondaries.is_empty());

        // Case 2: Async-commit pessimistic prewrite clamps `min_commit_ts` to at least
        // `for_update_ts + 1` (`prewrite.go:121-125`), sets `max_commit_ts`, populates
        // `secondaries`, and keeps `lock_ttl > safe_window`.
        let for_update_ts = 200u64 << TS_LOGICAL_BITS;
        let seen_ac = Arc::new(Mutex::new(None::<(u64, u64, u64, bool, Vec<Vec<u8>>)>));
        let seen_ac_hook = seen_ac.clone();
        let ac_tso_step = Arc::new(AtomicUsize::new(0));
        let ac_tso_hook = ac_tso_step.clone();
        let pd2 = Arc::new(
            MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                if req.is::<kvrpcpb::PessimisticLockRequest>() {
                    return Ok(Box::<kvrpcpb::PessimisticLockResponse>::default() as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::PrewriteRequest>() {
                    *seen_ac_hook.lock().unwrap() = Some((
                        req.min_commit_ts,
                        req.max_commit_ts,
                        req.lock_ttl,
                        req.use_async_commit,
                        req.secondaries.clone(),
                    ));
                    return Ok(Box::new(kvrpcpb::PrewriteResponse {
                        min_commit_ts: req.min_commit_ts,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::CommitRequest>() {
                    return Ok(Box::<kvrpcpb::CommitResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected RPC in async-commit bounds test");
            }))
            .with_timestamp_hook(move || {
                // First two calls are for the two `put` pessimistic locks (`for_update_ts`);
                // the pre-prewrite TSO returns a smaller `latest_ts` to verify the clamp.
                let ts = if ac_tso_hook.fetch_add(1, Ordering::SeqCst) < 2 {
                    for_update_ts
                } else {
                    latest_ts
                };
                Timestamp::from_version(ts)
            }),
        );
        let mut txn2 = Transaction::new(
            Timestamp::from_version(start_ts),
            pd2,
            TransactionOptions {
                kind: TransactionKind::Pessimistic(Timestamp::from_version(for_update_ts)),
                ..TransactionOptions::new_optimistic()
            }
            .use_async_commit()
            .heartbeat_option(HeartbeatOption::NoHeartbeat)
            .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn2.put(vec![1u8], b"v1".to_vec()).await.unwrap();
        txn2.put(vec![2u8], b"v2".to_vec()).await.unwrap();
        let ts2 = txn2
            .commit()
            .await
            .unwrap()
            .expect("expected async commit ts");
        assert_eq!(ts2.version(), for_update_ts + 1);
        let (min_ts, max_ts, lock_ttl, use_ac, secondaries) =
            seen_ac.lock().unwrap().take().unwrap();
        assert_eq!(min_ts, for_update_ts + 1);
        assert!(max_ts >= start_ts + (ASYNC_COMMIT_SAFE_WINDOW_MS << TS_LOGICAL_BITS));
        assert!(lock_ttl > ASYNC_COMMIT_SAFE_WINDOW_MS);
        assert!(use_ac);
        assert_eq!(secondaries, vec![vec![2u8]]);

        // Case 3: Plain 2PC optimistic sets `min_commit_ts == start_ts + 1` (`prewrite.go:121-125`),
        // leaves `max_commit_ts == 0` and `secondaries` empty, and does NOT issue an extra
        // pre-prewrite TSO call.
        let tso_calls = Arc::new(AtomicUsize::new(0));
        let tso_calls_hook = tso_calls.clone();
        let seen_2pc = Arc::new(Mutex::new(None::<(u64, u64, Vec<Vec<u8>>)>));
        let seen_2pc_hook = seen_2pc.clone();
        let pd3 = Arc::new(
            MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::PrewriteRequest>() {
                    *seen_2pc_hook.lock().unwrap() = Some((
                        req.min_commit_ts,
                        req.max_commit_ts,
                        req.secondaries.clone(),
                    ));
                    return Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::CommitRequest>() {
                    return Ok(Box::<kvrpcpb::CommitResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected RPC in plain 2PC test");
            }))
            .with_timestamp_hook(move || {
                tso_calls_hook.fetch_add(1, Ordering::SeqCst);
                Timestamp::from_version(500u64 << TS_LOGICAL_BITS)
            }),
        );
        let mut txn3 = Transaction::new(
            Timestamp::from_version(start_ts),
            pd3,
            TransactionOptions::new_optimistic()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn3.put(vec![1u8], b"v1".to_vec()).await.unwrap();
        txn3.put(vec![2u8], b"v2".to_vec()).await.unwrap();
        let ts3 = txn3.commit().await.unwrap().expect("expected 2PC ts");
        assert_eq!(ts3.version(), 500u64 << TS_LOGICAL_BITS);
        assert_eq!(tso_calls.load(Ordering::SeqCst), 1);
        let (min_ts, max_ts, secondaries) = seen_2pc.lock().unwrap().take().unwrap();
        assert_eq!(min_ts, start_ts + 1);
        assert_eq!(max_ts, 0);
        assert!(secondaries.is_empty());

        // Case 4: Plain 2PC pessimistic sets `min_commit_ts == for_update_ts + 1`
        // (`prewrite.go:121-125`), leaves `max_commit_ts == 0` and `secondaries` empty,
        // and issues no extra pre-prewrite TSO call.
        let pess_tso_calls = Arc::new(AtomicUsize::new(0));
        let pess_tso_hook = pess_tso_calls.clone();
        let seen_pess_2pc = Arc::new(Mutex::new(None::<(u64, u64, Vec<Vec<u8>>)>));
        let seen_pess_2pc_hook = seen_pess_2pc.clone();
        let pd4 = Arc::new(
            MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                if req.is::<kvrpcpb::PessimisticLockRequest>() {
                    return Ok(Box::<kvrpcpb::PessimisticLockResponse>::default() as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::PrewriteRequest>() {
                    *seen_pess_2pc_hook.lock().unwrap() = Some((
                        req.min_commit_ts,
                        req.max_commit_ts,
                        req.secondaries.clone(),
                    ));
                    return Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::CommitRequest>() {
                    return Ok(Box::<kvrpcpb::CommitResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected RPC in plain pessimistic 2PC test");
            }))
            .with_timestamp_hook(move || {
                // Call 0: pessimistic lock `for_update_ts`; Call 1: 2PC `commit_ts`.
                let n = pess_tso_hook.fetch_add(1, Ordering::SeqCst);
                Timestamp::from_version(if n == 0 {
                    for_update_ts
                } else {
                    500u64 << TS_LOGICAL_BITS
                })
            }),
        );
        let mut txn4 = Transaction::new(
            Timestamp::from_version(start_ts),
            pd4,
            TransactionOptions::new_pessimistic()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn4.put(vec![1u8], b"v1".to_vec()).await.unwrap();
        let ts4 = txn4.commit().await.unwrap().expect("expected 2PC ts");
        assert_eq!(ts4.version(), 500u64 << TS_LOGICAL_BITS);
        assert_eq!(pess_tso_calls.load(Ordering::SeqCst), 2);
        let (min_ts, max_ts, secondaries) = seen_pess_2pc.lock().unwrap().take().unwrap();
        assert_eq!(min_ts, for_update_ts + 1);
        assert_eq!(max_ts, 0);
        assert!(secondaries.is_empty());
    }

    #[tokio::test]
    async fn schema_validator_checks_async_commit_1pc_and_2pc_commit_points() {
        use super::TS_LOGICAL_BITS;
        use crate::Error;
        let start_ts: u64 = 100 << TS_LOGICAL_BITS;
        let commit_ts: u64 = 250 << TS_LOGICAL_BITS;

        // 1. Async commit & 1PC reject BEFORE prewrite: 0 prewrite RPCs, not UndeterminedError.
        for (use_async, use_1pc) in [(true, false), (false, true)] {
            let prewrite_calls = Arc::new(AtomicUsize::new(0));
            let prewrite_calls_hook = prewrite_calls.clone();
            let seen_ts = Arc::new(Mutex::new(Vec::<u64>::new()));
            let seen_ts_hook = seen_ts.clone();
            let pd = Arc::new(
                MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                    if req.is::<kvrpcpb::PrewriteRequest>() {
                        prewrite_calls_hook.fetch_add(1, Ordering::SeqCst);
                        return Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>);
                    }
                    panic!("unexpected RPC before prewrite rejection");
                }))
                .with_timestamp_hook(move || Timestamp::from_version(commit_ts)),
            );
            let mut opts = TransactionOptions::new_optimistic()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None);
            if use_async {
                opts = opts.use_async_commit();
            }
            if use_1pc {
                opts = opts.try_one_pc();
            }
            let mut txn = Transaction::new(
                Timestamp::from_version(start_ts),
                pd,
                opts,
                Keyspace::Disable,
            );
            txn.set_schema_validator(move |ts| {
                seen_ts_hook.lock().unwrap().push(ts);
                Err(Error::StringError(
                    "information schema is changed".to_owned(),
                ))
            });
            txn.put(vec![1u8], b"v1".to_vec()).await.unwrap();
            let err = txn.commit().await.unwrap_err();
            assert!(
                !matches!(err, Error::UndeterminedError(_)),
                "pre-prewrite schema failure must not be UndeterminedError: {err:?}"
            );
            assert!(err.to_string().contains("information schema is changed"));
            assert_eq!(prewrite_calls.load(Ordering::SeqCst), 0);
            let checked = seen_ts.lock().unwrap();
            assert_eq!(checked.len(), 1);
            assert!(checked[0] >= start_ts);
        }

        // 2. Normal 2PC rejects AFTER prewrite and BEFORE CommitRequest; rollback cleans locks.
        let prewrite_calls = Arc::new(AtomicUsize::new(0));
        let commit_calls = Arc::new(AtomicUsize::new(0));
        let rollback_calls = Arc::new(AtomicUsize::new(0));
        let (pw_c, cm_c, rb_c) = (
            prewrite_calls.clone(),
            commit_calls.clone(),
            rollback_calls.clone(),
        );
        let seen_ts = Arc::new(Mutex::new(Vec::<u64>::new()));
        let seen_ts_hook = seen_ts.clone();
        let pd2 = Arc::new(
            MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                if req.is::<kvrpcpb::PrewriteRequest>() {
                    pw_c.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::CommitRequest>() {
                    cm_c.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::CommitResponse>::default() as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::BatchRollbackRequest>() {
                    rb_c.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::BatchRollbackResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected RPC in 2PC schema validator test");
            }))
            .with_timestamp_hook(move || Timestamp::from_version(commit_ts)),
        );
        let mut txn2 = Transaction::new(
            Timestamp::from_version(start_ts),
            pd2,
            TransactionOptions::new_optimistic()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn2.set_schema_validator(move |ts| {
            seen_ts_hook.lock().unwrap().push(ts);
            Err(Error::StringError("schema changed at commit_ts".to_owned()))
        });
        txn2.put(vec![1u8], b"v1".to_vec()).await.unwrap();
        let err = txn2.commit().await.unwrap_err();
        assert!(!matches!(err, Error::UndeterminedError(_)));
        assert!(err.to_string().contains("schema changed at commit_ts"));
        assert_eq!(prewrite_calls.load(Ordering::SeqCst), 1);
        assert_eq!(commit_calls.load(Ordering::SeqCst), 0);
        assert_eq!(*seen_ts.lock().unwrap(), vec![commit_ts]);
        txn2.rollback().await.unwrap();
        assert!(rollback_calls.load(Ordering::SeqCst) >= 1);

        // 3. Async-commit fallback to 2PC (min_commit_ts == 0) checks schema BEFORE prewrite
        //    with `current_ts` AND again BEFORE 2PC CommitRequest with `commit_ts`.
        let seen_ts3 = Arc::new(Mutex::new(Vec::<u64>::new()));
        let seen_ts3_hook = seen_ts3.clone();
        let tso_seq = Arc::new(AtomicUsize::new(0));
        let tso_seq_hook = tso_seq.clone();
        let commit_calls3 = Arc::new(AtomicUsize::new(0));
        let commit_calls3_hook = commit_calls3.clone();
        let pd3 = Arc::new(
            MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                if req.is::<kvrpcpb::PrewriteRequest>() {
                    // min_commit_ts == 0 forces fallback to 2PC.
                    return Ok(Box::new(kvrpcpb::PrewriteResponse {
                        min_commit_ts: 0,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::CommitRequest>() {
                    commit_calls3_hook.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::CommitResponse>::default() as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::BatchRollbackRequest>() {
                    return Ok(Box::<kvrpcpb::BatchRollbackResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected RPC in fallback schema validator test");
            }))
            .with_timestamp_hook(move || {
                let n = tso_seq_hook.fetch_add(1, Ordering::SeqCst);
                Timestamp::from_version(if n == 0 {
                    200u64 << TS_LOGICAL_BITS
                } else {
                    commit_ts
                })
            }),
        );
        let mut txn3 = Transaction::new(
            Timestamp::from_version(start_ts),
            pd3,
            TransactionOptions::new_optimistic()
                .use_async_commit()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn3.set_schema_validator(move |ts| {
            let mut guard = seen_ts3_hook.lock().unwrap();
            guard.push(ts);
            if guard.len() == 2 {
                return Err(Error::StringError(
                    "schema changed on 2pc fallback".to_owned(),
                ));
            }
            Ok(())
        });
        txn3.put(vec![1u8], b"v1".to_vec()).await.unwrap();
        let err3 = txn3.commit().await.unwrap_err();
        assert!(err3.to_string().contains("schema changed on 2pc fallback"));
        assert_eq!(commit_calls3.load(Ordering::SeqCst), 0);
        let checked3 = seen_ts3.lock().unwrap();
        assert_eq!(checked3.len(), 2);
        assert!(checked3[0] >= start_ts);
        assert_eq!(checked3[1], commit_ts);
    }

    #[tokio::test]
    async fn batch_get_partial_lock_retains_unlocked_pairs_and_retries_only_locked_keys() {
        use crate::KvPair;

        let seen_batches = Arc::new(Mutex::new(Vec::<Vec<Vec<u8>>>::new()));
        let batches_hook = seen_batches.clone();
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                    let mut batches = batches_hook.lock().unwrap();
                    let round = batches.len();
                    batches.push(req.keys.clone());
                    if round == 0 {
                        // k1 and k3 are unlocked; k2 is locked.
                        return Ok(Box::new(kvrpcpb::BatchGetResponse {
                            pairs: vec![
                                kvrpcpb::KvPair {
                                    key: vec![1],
                                    value: b"v1".to_vec(),
                                    ..Default::default()
                                },
                                kvrpcpb::KvPair {
                                    key: vec![2],
                                    error: Some(Box::new(kvrpcpb::KeyError {
                                        locked: Some(kvrpcpb::LockInfo {
                                            key: vec![2],
                                            primary_lock: vec![2],
                                            lock_version: 5,
                                            lock_ttl: 1,
                                            ..Default::default()
                                        }),
                                        ..Default::default()
                                    })),
                                    ..Default::default()
                                },
                                kvrpcpb::KvPair {
                                    key: vec![3],
                                    value: b"v3".to_vec(),
                                    ..Default::default()
                                },
                            ],
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    // Round 2 must only ask for the previously locked key [2].
                    return Ok(Box::new(kvrpcpb::BatchGetResponse {
                        pairs: vec![kvrpcpb::KvPair {
                            key: vec![2],
                            value: b"v2".to_vec(),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 6,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::ResolveLockRequest>() {
                    return Ok(Box::new(kvrpcpb::ResolveLockResponse::default()) as Box<dyn Any>);
                }
                panic!("unexpected RPC in batch_get partial lock test");
            },
        )));

        let mut txn = Transaction::new(
            Timestamp::from_version(100),
            pd,
            TransactionOptions::new_optimistic()
                .read_only()
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        let mut pairs: Vec<KvPair> = txn
            .batch_get(vec![vec![1], vec![2], vec![3]])
            .await
            .unwrap()
            .collect();
        pairs.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            pairs,
            vec![
                KvPair(vec![1].into(), b"v1".to_vec()),
                KvPair(vec![2].into(), b"v2".to_vec()),
                KvPair(vec![3].into(), b"v3".to_vec()),
            ]
        );
        let batches = seen_batches.lock().unwrap();
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0], vec![vec![1], vec![2], vec![3]]);
        assert_eq!(
            batches[1],
            vec![vec![2]],
            "retry after partial lock must request only the locked key"
        );
    }

    // go: client-go txnsnapshot.KVSnapshot.batchGetSingleRegion L2
    // go: client-go locate.patchRequestSource L2
    /// client-go keeps a BatchGet's `readType` across its loop (`snapshot.go:606-618, 654`):
    /// with a request source, the attempt after a lock retry or after a region error that
    /// leaves the keys in one region goes out as a retry, `retry_leader_leader_<src>`;
    /// without one, it is a fresh request.
    #[tokio::test]
    async fn batch_get_re_attempt_is_a_retry_only_with_a_request_source() {
        use crate::KvPair;

        for (lock, source) in [
            (true, Some("external_Select")),
            (true, None),
            (false, Some("external_Select")),
            (false, None),
        ] {
            let seen = Arc::new(Mutex::new(Vec::<(bool, String)>::new()));
            let seen_hook = seen.clone();
            let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
                move |req: &dyn Any| {
                    if let Some(req) = req.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                        let ctx = req.context.clone().unwrap_or_default();
                        let mut seen = seen_hook.lock().unwrap();
                        seen.push((ctx.is_retry_request, ctx.request_source));
                        if seen.len() == 1 && lock {
                            return Ok(Box::new(kvrpcpb::BatchGetResponse {
                                pairs: vec![kvrpcpb::KvPair {
                                    key: vec![2],
                                    error: Some(Box::new(kvrpcpb::KeyError {
                                        locked: Some(kvrpcpb::LockInfo {
                                            key: vec![2],
                                            primary_lock: vec![2],
                                            lock_version: 5,
                                            lock_ttl: 1,
                                            ..Default::default()
                                        }),
                                        ..Default::default()
                                    })),
                                    ..Default::default()
                                }],
                                ..Default::default()
                            }) as Box<dyn Any>);
                        }
                        if seen.len() == 1 {
                            return Ok(Box::new(kvrpcpb::BatchGetResponse {
                                region_error: Some(Box::new(crate::proto::errorpb::Error {
                                    epoch_not_match: Some(
                                        crate::proto::errorpb::EpochNotMatch::default(),
                                    ),
                                    ..Default::default()
                                })),
                                ..Default::default()
                            }) as Box<dyn Any>);
                        }
                        return Ok(Box::new(kvrpcpb::BatchGetResponse {
                            pairs: vec![kvrpcpb::KvPair {
                                key: vec![2],
                                value: b"v2".to_vec(),
                                ..Default::default()
                            }],
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                        return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                            commit_version: 6,
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    if req.is::<kvrpcpb::ResolveLockRequest>() {
                        return Ok(
                            Box::new(kvrpcpb::ResolveLockResponse::default()) as Box<dyn Any>
                        );
                    }
                    panic!("unexpected RPC in batch_get retry source test");
                },
            )));

            let mut txn = Transaction::new(
                Timestamp::from_version(100),
                pd,
                TransactionOptions::new_optimistic()
                    .read_only()
                    .drop_check(super::CheckLevel::None)
                    .request_source(source.map(str::to_owned)),
                Keyspace::Disable,
            );
            let pairs: Vec<KvPair> = txn.batch_get(vec![vec![2]]).await.unwrap().collect();
            assert_eq!(pairs, vec![KvPair(vec![2].into(), b"v2".to_vec())]);
            let expected = match source {
                Some(src) => vec![
                    (false, format!("leader_{src}")),
                    (true, format!("retry_leader_leader_{src}")),
                ],
                None => vec![(false, String::new()), (false, String::new())],
            };
            assert_eq!(
                *seen.lock().unwrap(),
                expected,
                "lock = {lock}, source = {source:?}"
            );
        }
    }

    #[tokio::test]
    async fn max_ts_transaction_does_not_cache_reads_between_calls() {
        let get_calls = Arc::new(AtomicUsize::new(0));
        let gc = get_calls.clone();
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::GetRequest>() {
                    let n = gc.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        value: format!("v{n}").into_bytes(),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                panic!("unexpected RPC in max_ts cache test");
            },
        )));

        let mut txn = Transaction::new(
            Timestamp::from_version(u64::MAX),
            pd,
            TransactionOptions::new_optimistic()
                .read_only()
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        assert_eq!(txn.get(vec![1]).await.unwrap(), Some(b"v0".to_vec()));
        assert_eq!(txn.get(vec![1]).await.unwrap(), Some(b"v1".to_vec()));
        assert_eq!(get_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn check_not_exists_stripped_before_commit_and_empty_commit_marks_committed() {
        use tokio::sync::Notify;

        // 1. Optimistic 2PC: insert(k1) + delete(k1) + put(k2, v2).
        //    k1 becomes Op::CheckNotExists; primary_lock must be k2, and CommitRequest must
        //    only commit k2 (never k1).
        let seen_prewrite = Arc::new(Mutex::new(None::<(Vec<u8>, Vec<(Vec<u8>, i32)>)>));
        let seen_commit_keys = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
        let (pw_hook, cm_hook) = (seen_prewrite.clone(), seen_commit_keys.clone());
        let pd1 = Arc::new(
            MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::PrewriteRequest>() {
                    *pw_hook.lock().unwrap() = Some((
                        req.primary_lock.clone(),
                        req.mutations
                            .iter()
                            .map(|m| (m.key.clone(), m.op))
                            .collect(),
                    ));
                    return Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::CommitRequest>() {
                    cm_hook.lock().unwrap().extend(req.keys.clone());
                    return Ok(Box::<kvrpcpb::CommitResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected RPC in 2PC CheckNotExists test");
            }))
            .with_timestamp_hook(|| Timestamp::from_version(50)),
        );
        let mut txn1 = Transaction::new(
            Timestamp::from_version(10),
            pd1,
            TransactionOptions::new_optimistic()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn1.insert(vec![1u8], b"v1".to_vec()).await.unwrap();
        txn1.delete(vec![1u8]).await.unwrap();
        txn1.put(vec![2u8], b"v2".to_vec()).await.unwrap();
        let ts1 = txn1.commit().await.unwrap().expect("expected 2PC ts");
        assert_eq!(ts1.version(), 50);
        let (primary_lock, muts) = seen_prewrite.lock().unwrap().take().unwrap();
        assert_eq!(primary_lock, vec![2u8]);
        assert!(muts.contains(&(vec![1u8], kvrpcpb::Op::CheckNotExists as i32)));
        assert!(muts.contains(&(vec![2u8], kvrpcpb::Op::Put as i32)));
        assert_eq!(*seen_commit_keys.lock().unwrap(), vec![vec![2u8]]);

        // 2. Optimistic async commit: insert(k1) + delete(k1) + put(k2, v2) + put(k3, v3).
        //    primary_lock must be k2, secondaries must be [k3] (excluding k1), and async
        //    CommitRequest must never include k1.
        let ac_prewrite = Arc::new(Mutex::new(None::<(Vec<u8>, Vec<Vec<u8>>)>));
        let ac_commit_keys = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
        let ac_commit_done = Arc::new(Notify::new());
        let (ac_pw_hook, ac_cm_hook, ac_done_hook) = (
            ac_prewrite.clone(),
            ac_commit_keys.clone(),
            ac_commit_done.clone(),
        );
        let pd2 = Arc::new(
            MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::PrewriteRequest>() {
                    *ac_pw_hook.lock().unwrap() =
                        Some((req.primary_lock.clone(), req.secondaries.clone()));
                    return Ok(Box::new(kvrpcpb::PrewriteResponse {
                        min_commit_ts: req.min_commit_ts,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::CommitRequest>() {
                    ac_cm_hook.lock().unwrap().extend(req.keys.clone());
                    ac_done_hook.notify_one();
                    return Ok(Box::<kvrpcpb::CommitResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected RPC in async-commit CheckNotExists test");
            }))
            .with_timestamp_hook(|| Timestamp::from_version(50)),
        );
        let mut txn2 = Transaction::new(
            Timestamp::from_version(10),
            pd2,
            TransactionOptions::new_optimistic()
                .use_async_commit()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn2.insert(vec![1u8], b"v1".to_vec()).await.unwrap();
        txn2.put(vec![2u8], b"v2".to_vec()).await.unwrap();
        txn2.put(vec![3u8], b"v3".to_vec()).await.unwrap();
        txn2.delete(vec![1u8]).await.unwrap();
        let ts2 = txn2.commit().await.unwrap().expect("expected async ts");
        assert_eq!(ts2.version(), 51);
        tokio::time::timeout(Duration::from_secs(2), ac_commit_done.notified())
            .await
            .expect("expected async commit secondary CommitRequest");
        let (ac_pri, ac_secs) = ac_prewrite.lock().unwrap().take().unwrap();
        assert_eq!(ac_pri, vec![2u8]);
        assert_eq!(ac_secs, vec![vec![3u8]]);
        let mut committed = ac_commit_keys.lock().unwrap().clone();
        committed.sort();
        assert_eq!(committed, vec![vec![2u8], vec![3u8]]);

        // 3. All-CheckNotExists optimistic txn (`insert(k1) + delete(k1)`): disables async commit,
        //    runs prewrite with fallback primary_lock = k1, sends zero CommitRequests, returns
        //    Ok(None), and marks status Committed.
        let all_cne_prewrites = Arc::new(AtomicUsize::new(0));
        let all_cne_commits = Arc::new(AtomicUsize::new(0));
        let (pw_c, cm_c) = (all_cne_prewrites.clone(), all_cne_commits.clone());
        let pd3 = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::PrewriteRequest>() {
                    assert!(!req.use_async_commit);
                    assert!(!req.try_one_pc);
                    assert_eq!(req.primary_lock, vec![1u8]);
                    pw_c.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::CommitRequest>() {
                    cm_c.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::CommitResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected RPC in all-CheckNotExists test");
            },
        )));
        let mut txn3 = Transaction::new(
            Timestamp::from_version(10),
            pd3,
            TransactionOptions::new_optimistic()
                .use_async_commit()
                .try_one_pc()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn3.insert(vec![1u8], b"v1".to_vec()).await.unwrap();
        txn3.delete(vec![1u8]).await.unwrap();
        assert_eq!(txn3.commit().await.unwrap(), None);
        assert_eq!(all_cne_prewrites.load(Ordering::SeqCst), 1);
        assert_eq!(all_cne_commits.load(Ordering::SeqCst), 0);
        assert!(matches!(
            txn3.commit().await,
            Err(crate::Error::OperationAfterCommitError)
        ));
        assert!(matches!(
            txn3.rollback().await,
            Err(crate::Error::OperationAfterCommitError)
        ));

        // 4. Empty-mutation commit transitions status from StartedCommit to Committed.
        let pd4 = Arc::new(MockPdClient::default());
        let mut txn4 = Transaction::new(
            Timestamp::from_version(10),
            pd4,
            TransactionOptions::new_optimistic()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        assert_eq!(txn4.commit().await.unwrap(), None);
        assert!(matches!(
            txn4.commit().await,
            Err(crate::Error::OperationAfterCommitError)
        ));
        assert!(matches!(
            txn4.rollback().await,
            Err(crate::Error::OperationAfterCommitError)
        ));
    }

    #[tokio::test]
    async fn batch_rollback_is_primary_first_without_resolve_lock_and_aborts_on_primary_error() {
        use super::MAX_WRITE_EXECUTION_TIME_MS;

        // Case A: Multi-region rollback cleans primary ([1], region 1) strictly before secondary
        // ([20], region 2), sets max_execution_duration_ms = 20s, and issues zero lock-resolution RPCs.
        let order = Arc::new(Mutex::new(Vec::<Vec<Vec<u8>>>::new()));
        let order_hook = order.clone();
        let pd_ok = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::BatchRollbackRequest>() {
                    assert_eq!(
                        req.context.as_ref().unwrap().max_execution_duration_ms,
                        MAX_WRITE_EXECUTION_TIME_MS
                    );
                    order_hook.lock().unwrap().push(req.keys.clone());
                    return Ok(Box::<kvrpcpb::BatchRollbackResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected RPC in primary-first BatchRollback test");
            },
        )));
        let mut txn_ok = Transaction::new(
            Timestamp::from_version(10),
            pd_ok,
            TransactionOptions::new_optimistic()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn_ok.put(vec![1u8], b"v1".to_vec()).await.unwrap();
        txn_ok.put(vec![20u8], b"v2".to_vec()).await.unwrap();
        txn_ok.rollback().await.unwrap();
        assert_eq!(
            *order.lock().unwrap(),
            vec![vec![vec![1u8]], vec![vec![20u8]]]
        );

        // Case B: Primary BatchRollback fails with KeyError (e.g. already committed) -> abort
        // immediately without rolling back secondary [20] and without calling CheckTxnStatus/ResolveLock.
        let seen_err_keys = Arc::new(Mutex::new(Vec::<Vec<Vec<u8>>>::new()));
        let seen_err_hook = seen_err_keys.clone();
        let pd_err = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::BatchRollbackRequest>() {
                    seen_err_hook.lock().unwrap().push(req.keys.clone());
                    return Ok(Box::new(kvrpcpb::BatchRollbackResponse {
                        error: Some(kvrpcpb::KeyError {
                            abort: "already committed".to_owned(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                panic!("unexpected RPC (e.g. CheckTxnStatus/ResolveLock) on BatchRollback failure");
            },
        )));
        let mut txn_err = Transaction::new(
            Timestamp::from_version(10),
            pd_err,
            TransactionOptions::new_optimistic()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn_err.put(vec![1u8], b"v1".to_vec()).await.unwrap();
        txn_err.put(vec![20u8], b"v2".to_vec()).await.unwrap();
        assert!(txn_err.rollback().await.is_err());
        assert_eq!(*seen_err_keys.lock().unwrap(), vec![vec![vec![1u8]]]);

        // Case C: PessimisticRollback ignores PessimisticRollbackResponse.errors and skips
        // ResolveLocks while setting max_execution_duration_ms = 20s.
        let pr_calls = Arc::new(AtomicUsize::new(0));
        let pr_hook = pr_calls.clone();
        let pd_pr = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::PessimisticLockRequest>() {
                    return Ok(Box::<kvrpcpb::PessimisticLockResponse>::default() as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::PessimisticRollbackRequest>() {
                    assert_eq!(
                        req.context.as_ref().unwrap().max_execution_duration_ms,
                        MAX_WRITE_EXECUTION_TIME_MS
                    );
                    pr_hook.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::new(kvrpcpb::PessimisticRollbackResponse {
                        errors: vec![kvrpcpb::KeyError {
                            locked: Some(kvrpcpb::LockInfo {
                                key: vec![1u8],
                                primary_lock: vec![1u8],
                                lock_version: 99,
                                ..Default::default()
                            }),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                panic!("unexpected RPC in PessimisticRollback test");
            },
        )));
        let mut ptxn = Transaction::new(
            Timestamp::from_version(10),
            pd_pr,
            TransactionOptions::new_pessimistic()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        ptxn.lock_keys(vec![vec![1u8]]).await.unwrap();
        ptxn.rollback().await.unwrap();
        assert_eq!(pr_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn commit_spawns_background_cleanup_on_determinate_failure_only() {
        use tokio::sync::Notify;

        // Case A: Determinate prewrite failure (WriteConflict on region 2) spawns background
        // primary-first BatchRollback cleanup automatically.
        let cleaned_keys = Arc::new(Mutex::new(Vec::<Vec<Vec<u8>>>::new()));
        let cleanup_done = Arc::new(Notify::new());
        let (ck_hook, done_hook) = (cleaned_keys.clone(), cleanup_done.clone());
        let pd_det = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::PrewriteRequest>() {
                    if req.mutations.iter().any(|m| m.key == vec![20u8]) {
                        return Ok(Box::new(kvrpcpb::PrewriteResponse {
                            errors: vec![kvrpcpb::KeyError {
                                conflict: Some(kvrpcpb::WriteConflict {
                                    key: vec![20u8],
                                    ..Default::default()
                                }),
                                ..Default::default()
                            }],
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    return Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::BatchRollbackRequest>() {
                    let mut guard = ck_hook.lock().unwrap();
                    guard.push(req.keys.clone());
                    if guard.len() == 2 {
                        done_hook.notify_one();
                    }
                    return Ok(Box::<kvrpcpb::BatchRollbackResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected RPC in determinate commit cleanup test");
            },
        )));
        let mut txn_det = Transaction::new(
            Timestamp::from_version(10),
            pd_det,
            TransactionOptions::new_optimistic()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn_det.put(vec![1u8], b"v1".to_vec()).await.unwrap();
        txn_det.put(vec![20u8], b"v2".to_vec()).await.unwrap();
        assert!(txn_det.commit().await.is_err());
        tokio::time::timeout(Duration::from_secs(2), cleanup_done.notified())
            .await
            .expect("expected automatic background cleanup on determinate prewrite failure");
        assert_eq!(
            *cleaned_keys.lock().unwrap(),
            vec![vec![vec![1u8]], vec![vec![20u8]]]
        );

        // Case B: Undetermined async-commit prewrite failure (gRPC error) returns UndeterminedError
        // and must NEVER spawn BatchRollback cleanup.
        let undet_rollbacks = Arc::new(AtomicUsize::new(0));
        let ur_hook = undet_rollbacks.clone();
        let pd_undet = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::PrewriteRequest>() {
                    return Err(crate::Error::GrpcAPI(tonic::Status::unavailable(
                        "connection reset",
                    )));
                }
                if req.is::<kvrpcpb::BatchRollbackRequest>() {
                    ur_hook.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::BatchRollbackResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected RPC in undetermined async-commit test");
            },
        )));
        let mut txn_undet = Transaction::new(
            Timestamp::from_version(10),
            pd_undet,
            TransactionOptions::new_optimistic()
                .use_async_commit()
                .retry_options(crate::RetryOptions::none())
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn_undet.put(vec![1u8], b"v1".to_vec()).await.unwrap();
        let err = txn_undet.commit().await.unwrap_err();
        assert!(matches!(err, crate::Error::UndeterminedError(_)));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(undet_rollbacks.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn pessimistic_lock_ttl_dedup_relock_primary_first_shared_lock_and_key_may_be_locked() {
        use std::time::Instant;

        use super::{TransactionKind, MAX_TTL};

        // Case A: Dynamic TTL (`elapsed + MAX_TTL`), input key deduplication, primary-first across
        // regions (`is_first_lock = false` for multi-key requests), and already-locked Buffer filtering.
        let lock_log = Arc::new(Mutex::new(Vec::<(Vec<Vec<u8>>, u64, bool)>::new()));
        let log_hook = lock_log.clone();
        let pd_a = Arc::new(
            MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::PessimisticLockRequest>() {
                    log_hook.lock().unwrap().push((
                        req.mutations.iter().map(|m| m.key.clone()).collect(),
                        req.lock_ttl,
                        req.is_first_lock,
                    ));
                    return Ok(Box::<kvrpcpb::PessimisticLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected RPC in pessimistic lock Case A");
            }))
            .with_timestamp_hook(|| Timestamp::from_version(30)),
        );
        let mut txn_a = Transaction::new(
            Timestamp::from_version(10),
            pd_a,
            TransactionOptions::new_pessimistic()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn_a.start_instant = Instant::now() - Duration::from_millis(500);
        // Duplicate [1] + cross-region [20]; no primary held yet.
        txn_a
            .lock_keys(vec![vec![1u8], vec![1u8], vec![20u8]])
            .await
            .unwrap();
        {
            let recorded = lock_log.lock().unwrap();
            assert_eq!(recorded.len(), 2);
            assert_eq!(recorded[0].0, vec![vec![1u8]]);
            assert!(recorded[0].1 >= MAX_TTL + 450);
            assert!(
                !recorded[0].2,
                "multi-key first lock must set is_first_lock=false to preserve deadlock detection"
            );
            assert_eq!(recorded[1].0, vec![vec![20u8]]);
            assert!(recorded[1].1 >= MAX_TTL + 450);
            assert!(
                !recorded[1].2,
                "secondary batch must set is_first_lock=false"
            );
        }
        // Re-locking already-locked keys with need_value=false sends zero RPCs.
        txn_a.lock_keys(vec![vec![1u8], vec![20u8]]).await.unwrap();
        assert_eq!(lock_log.lock().unwrap().len(), 2);

        // Case A2: Single-key first lock sets `is_first_lock = true`, and a `> 16 KiB`
        // single-region first lock sends ONLY the `<= 16 KiB` primary chunk synchronously first
        // with `is_first_lock = false` before sending overflow keys in wave 2.
        let single_log = Arc::new(Mutex::new(Vec::<(Vec<Vec<u8>>, bool)>::new()));
        let single_hook = single_log.clone();
        let pd_a2 = Arc::new(
            MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::PessimisticLockRequest>() {
                    single_hook.lock().unwrap().push((
                        req.mutations.iter().map(|m| m.key.clone()).collect(),
                        req.is_first_lock,
                    ));
                    return Ok(Box::<kvrpcpb::PessimisticLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected RPC in pessimistic lock Case A2");
            }))
            .with_timestamp_hook(|| Timestamp::from_version(30)),
        );
        let mut txn_single = Transaction::new(
            Timestamp::from_version(10),
            pd_a2.clone(),
            TransactionOptions::new_pessimistic()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn_single.lock_keys(vec![vec![1u8]]).await.unwrap();
        {
            let recorded = single_log.lock().unwrap();
            assert_eq!(recorded.len(), 1);
            assert_eq!(recorded[0].0, vec![vec![1u8]]);
            assert!(
                recorded[0].1,
                "single-key first lock must set is_first_lock=true"
            );
        }
        single_log.lock().unwrap().clear();

        let mut txn_chunked = Transaction::new(
            Timestamp::from_version(10),
            pd_a2,
            TransactionOptions::new_pessimistic()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        // Three ~9 KiB keys in region 1 ([0..10)): primary + 1 key exceeds 16 KiB, so only the
        // primary key fits in wave 1 and the remaining 2 keys run in wave 2 (each <= 16 KiB).
        let mut big_k1 = vec![1u8];
        big_k1.resize(9 * 1024, b'a');
        let mut big_k2 = vec![2u8];
        big_k2.resize(9 * 1024, b'b');
        let mut big_k3 = vec![3u8];
        big_k3.resize(9 * 1024, b'c');
        txn_chunked
            .lock_keys(vec![big_k1.clone(), big_k2.clone(), big_k3.clone()])
            .await
            .unwrap();
        {
            let recorded = single_log.lock().unwrap();
            assert!(
                recorded.len() >= 2,
                "expected primary chunk before overflow chunks, got {} RPCs",
                recorded.len()
            );
            assert_eq!(
                recorded[0].0,
                vec![big_k1],
                "wave 1 must lock ONLY the <= 16 KiB chunk containing primary_lock"
            );
            assert!(
                recorded.iter().all(|(_, is_first)| !*is_first),
                "multi-key chunked first lock must keep is_first_lock=false"
            );
        }

        // Case B: Partial multi-region failure on `[already_locked [1], new [20]]` with
        // `need_value = true` (`batch_get_for_update`) never rolls back `[1]`, does not advance
        // `for_update_ts`, and preserves original `WriteConflict` even if rollback RPC fails.
        let rolled_back_keys = Arc::new(Mutex::new(Vec::<Vec<u8>>::new()));
        let rb_hook = rolled_back_keys.clone();
        let tso_b = Arc::new(AtomicUsize::new(0));
        let tso_b_hook = tso_b.clone();
        let pd_b = Arc::new(
            MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::PessimisticLockRequest>() {
                    if req.mutations.iter().any(|m| m.key == vec![20u8]) {
                        return Ok(Box::new(kvrpcpb::PessimisticLockResponse {
                            errors: vec![kvrpcpb::KeyError {
                                conflict: Some(kvrpcpb::WriteConflict {
                                    key: vec![20u8],
                                    ..Default::default()
                                }),
                                ..Default::default()
                            }],
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    return Ok(Box::<kvrpcpb::PessimisticLockResponse>::default() as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::PessimisticRollbackRequest>() {
                    rb_hook.lock().unwrap().extend(req.keys.clone());
                    return Err(crate::Error::GrpcAPI(tonic::Status::unavailable(
                        "rollback rpc down",
                    )));
                }
                panic!("unexpected RPC in pessimistic lock Case B");
            }))
            .with_timestamp_hook(move || {
                let n = tso_b_hook.fetch_add(1, Ordering::SeqCst);
                Timestamp::from_version(if n == 0 { 30 } else { 99 })
            }),
        );
        let mut txn_b = Transaction::new(
            Timestamp::from_version(10),
            pd_b,
            TransactionOptions::new_pessimistic()
                .retry_options(crate::RetryOptions::none())
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn_b.lock_keys(vec![vec![1u8]]).await.unwrap();
        assert_eq!(
            txn_b.options.kind,
            TransactionKind::Pessimistic(Timestamp::from_version(30))
        );
        // [1] is already locked; [20] and [251] are new (multi-key newly_locking -> triggers
        // rollback of [20, 251] ONLY, never [1], and rollback error must not overwrite WriteConflict).
        let err_b = txn_b
            .batch_get_for_update(vec![vec![1u8], vec![20u8], vec![251u8]])
            .await
            .unwrap_err();
        assert!(
            super::is_definite_lock_rejection(&err_b),
            "expected original WriteConflict, got {err_b:?}"
        );
        assert_eq!(
            txn_b.options.kind,
            TransactionKind::Pessimistic(Timestamp::from_version(30)),
            "for_update_ts must not advance on failed lock"
        );
        assert!(txn_b.buffer.is_locked(&vec![1u8].into()));
        {
            let rb = rolled_back_keys.lock().unwrap();
            assert!(
                !rb.contains(&vec![1u8]),
                "must never roll back prior lock [1]"
            );
            assert!(rb.contains(&vec![20u8]) || rb.contains(&vec![251u8]));
        }

        // Case C: `keyMayBeLocked` — single-key uncertain RPC error triggers PessimisticRollback;
        // single-key definite WriteConflict skips PessimisticRollback.
        for (fail_with_timeout, expect_rollback) in [(true, true), (false, false)] {
            let rb_count = Arc::new(AtomicUsize::new(0));
            let rb_c = rb_count.clone();
            let pd_c = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
                move |req: &dyn Any| {
                    if req.is::<kvrpcpb::PessimisticLockRequest>() {
                        if fail_with_timeout {
                            return Err(crate::Error::GrpcAPI(tonic::Status::deadline_exceeded(
                                "timeout",
                            )));
                        }
                        return Ok(Box::new(kvrpcpb::PessimisticLockResponse {
                            errors: vec![kvrpcpb::KeyError {
                                conflict: Some(kvrpcpb::WriteConflict {
                                    key: vec![1u8],
                                    ..Default::default()
                                }),
                                ..Default::default()
                            }],
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    if req.is::<kvrpcpb::PessimisticRollbackRequest>() {
                        rb_c.fetch_add(1, Ordering::SeqCst);
                        return Ok(
                            Box::<kvrpcpb::PessimisticRollbackResponse>::default() as Box<dyn Any>
                        );
                    }
                    panic!("unexpected RPC in keyMayBeLocked test");
                },
            )));
            let mut txn_c = Transaction::new(
                Timestamp::from_version(10),
                pd_c,
                TransactionOptions::new_pessimistic()
                    .retry_options(crate::RetryOptions::none())
                    .heartbeat_option(HeartbeatOption::NoHeartbeat)
                    .drop_check(super::CheckLevel::None),
                Keyspace::Disable,
            );
            assert!(txn_c.lock_keys(vec![vec![1u8]]).await.is_err());
            assert_eq!(
                rb_count.load(Ordering::SeqCst) > 0,
                expect_rollback,
                "fail_with_timeout={fail_with_timeout}"
            );
        }

        // Case D: `SharedLock` wrapper expansion in `pessimistic_lock`.
        let lock_attempts = Arc::new(AtomicUsize::new(0));
        let check_status_calls = Arc::new(AtomicUsize::new(0));
        let resolve_lock_calls = Arc::new(AtomicUsize::new(0));
        let (la_c, cs_c, rl_c) = (
            lock_attempts.clone(),
            check_status_calls.clone(),
            resolve_lock_calls.clone(),
        );
        let pd_d = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::PessimisticLockRequest>() {
                    if la_c.fetch_add(1, Ordering::SeqCst) == 0 {
                        let member = kvrpcpb::LockInfo {
                            primary_lock: vec![2u8],
                            lock_version: 5,
                            key: vec![1u8],
                            lock_ttl: 0,
                            lock_type: kvrpcpb::Op::Lock as i32,
                            ..Default::default()
                        };
                        let wrapper = kvrpcpb::LockInfo {
                            key: vec![1u8],
                            lock_type: kvrpcpb::Op::SharedLock as i32,
                            shared_lock_infos: vec![member],
                            ..Default::default()
                        };
                        return Ok(Box::new(kvrpcpb::PessimisticLockResponse {
                            errors: vec![kvrpcpb::KeyError {
                                locked: Some(wrapper),
                                ..Default::default()
                            }],
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    return Ok(Box::<kvrpcpb::PessimisticLockResponse>::default() as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    assert_eq!(req.lock_ts, 5);
                    assert_eq!(req.primary_key, vec![2u8]);
                    cs_c.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        lock_ttl: 0,
                        commit_version: 0,
                        action: kvrpcpb::Action::TtlExpireRollback as i32,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::ResolveLockRequest>() {
                    rl_c.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected RPC in SharedLock expansion test");
            },
        )));
        let mut txn_d = Transaction::new(
            Timestamp::from_version(10),
            pd_d,
            TransactionOptions::new_pessimistic()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn_d.lock_keys(vec![vec![1u8]]).await.unwrap();
        assert_eq!(lock_attempts.load(Ordering::SeqCst), 2);
        assert_eq!(check_status_calls.load(Ordering::SeqCst), 1);
        assert_eq!(resolve_lock_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn committer_cleanup_pessimistic_pre_prewrite_and_one_pc_branches() {
        use std::sync::atomic::AtomicUsize;

        // 1. Pessimistic async-commit / 1PC pre-prewrite schema-validation failure spawns
        //    `PessimisticRollback` (not `BatchRollback`), cleaning held pessimistic locks.
        let pess_rb = Arc::new(AtomicUsize::new(0));
        let batch_rb = Arc::new(AtomicUsize::new(0));
        let (pr_c, br_c) = (pess_rb.clone(), batch_rb.clone());
        let pd1 = Arc::new(
            MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                if req.is::<kvrpcpb::PessimisticLockRequest>() {
                    return Ok(Box::<kvrpcpb::PessimisticLockResponse>::default() as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::PessimisticRollbackRequest>() {
                    pr_c.fetch_add(1, Ordering::SeqCst);
                    return Ok(
                        Box::<kvrpcpb::PessimisticRollbackResponse>::default() as Box<dyn Any>
                    );
                }
                if req.is::<kvrpcpb::BatchRollbackRequest>() {
                    br_c.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::BatchRollbackResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected RPC in pessimistic pre-prewrite schema failure test");
            }))
            .with_timestamp_hook(|| Timestamp::from_version(50)),
        );
        let mut txn1 = Transaction::new(
            Timestamp::from_version(10),
            pd1,
            TransactionOptions::new_pessimistic()
                .use_async_commit()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        txn1.set_schema_validator(|_| Err(crate::Error::StringError("stale schema".to_owned())));
        txn1.put(vec![1u8], b"v1".to_vec()).await.unwrap();
        assert!(txn1.commit().await.is_err());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(pess_rb.load(Ordering::SeqCst), 1);
        assert_eq!(batch_rb.load(Ordering::SeqCst), 0);

        // 2. Determinate single-region 1PC prewrite `WriteConflict`:
        //    - Optimistic 1PC: ZERO rollback RPCs
        //    - Pessimistic 1PC: `PessimisticRollback` (not `BatchRollback`)
        //    - Multi-region `try_one_pc` (falls back to non-1PC): `BatchRollback`
        for (is_pess, keys, expect_pess_rb, expect_batch_rb) in [
            (false, vec![vec![1u8]], 0usize, 0usize),
            (true, vec![vec![1u8]], 1usize, 0usize),
            (false, vec![vec![1u8], vec![20u8]], 0usize, 2usize),
        ] {
            let pess_rb = Arc::new(AtomicUsize::new(0));
            let batch_rb = Arc::new(AtomicUsize::new(0));
            let (pr_c, br_c) = (pess_rb.clone(), batch_rb.clone());
            let pd = Arc::new(
                MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                    if req.is::<kvrpcpb::PessimisticLockRequest>() {
                        return Ok(
                            Box::<kvrpcpb::PessimisticLockResponse>::default() as Box<dyn Any>
                        );
                    }
                    if req.is::<kvrpcpb::PrewriteRequest>() {
                        return Ok(Box::new(kvrpcpb::PrewriteResponse {
                            errors: vec![kvrpcpb::KeyError {
                                conflict: Some(kvrpcpb::WriteConflict {
                                    key: vec![1u8],
                                    ..Default::default()
                                }),
                                ..Default::default()
                            }],
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    if req.is::<kvrpcpb::PessimisticRollbackRequest>() {
                        pr_c.fetch_add(1, Ordering::SeqCst);
                        return Ok(
                            Box::<kvrpcpb::PessimisticRollbackResponse>::default() as Box<dyn Any>
                        );
                    }
                    if req.is::<kvrpcpb::BatchRollbackRequest>() {
                        br_c.fetch_add(1, Ordering::SeqCst);
                        return Ok(Box::<kvrpcpb::BatchRollbackResponse>::default() as Box<dyn Any>);
                    }
                    panic!("unexpected RPC in 1PC determinate failure cleanup test");
                }))
                .with_timestamp_hook(|| Timestamp::from_version(50)),
            );
            let opts = if is_pess {
                TransactionOptions::new_pessimistic()
            } else {
                TransactionOptions::new_optimistic()
            }
            .try_one_pc()
            .retry_options(crate::RetryOptions::none())
            .heartbeat_option(HeartbeatOption::NoHeartbeat)
            .drop_check(super::CheckLevel::None);
            let mut txn =
                Transaction::new(Timestamp::from_version(10), pd, opts, Keyspace::Disable);
            for k in keys {
                txn.put(k, b"v".to_vec()).await.unwrap();
            }
            assert!(txn.commit().await.is_err());
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(
                pess_rb.load(Ordering::SeqCst),
                expect_pess_rb,
                "is_pess={is_pess} expected {expect_pess_rb} PessimisticRollback RPCs"
            );
            assert_eq!(
                batch_rb.load(Ordering::SeqCst),
                expect_batch_rb,
                "is_pess={is_pess} expected {expect_batch_rb} BatchRollback RPCs"
            );
        }
    }

    #[tokio::test]
    async fn test_snapshot_runtime_stats_opt_in_and_isolation() {
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(get) = req.downcast_ref::<kvrpcpb::GetRequest>() {
                    let process_ns = if get.version == u64::MAX { 700 } else { 300 };
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        value: b"val".to_vec(),
                        exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                            time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                                process_wall_time_ns: process_ns,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(bg) = req.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                    return Ok(Box::new(kvrpcpb::BatchGetResponse {
                        pairs: bg
                            .keys
                            .iter()
                            .map(|k| kvrpcpb::KvPair {
                                key: k.clone(),
                                value: b"ok".to_vec(),
                                ..Default::default()
                            })
                            .collect(),
                        exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                            time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                                process_wall_time_ns: 1_100,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                panic!("unexpected RPC in test_snapshot_runtime_stats_opt_in_and_isolation");
            },
        )));

        let ro_opts = TransactionOptions::new_optimistic()
            .read_only()
            .retry_options(crate::RetryOptions::none())
            .drop_check(super::CheckLevel::None);

        let stats_a = Arc::new(crate::SnapshotRuntimeStats::new());
        let stats_b = Arc::new(crate::SnapshotRuntimeStats::new());

        let mut txn_a = Transaction::new(
            Timestamp::from_version(10),
            pd.clone(),
            ro_opts.clone(),
            Keyspace::Disable,
        );
        txn_a.set_runtime_stats(Some(Arc::clone(&stats_a)));

        let mut txn_max = Transaction::new(
            Timestamp::from_version(u64::MAX),
            pd.clone(),
            ro_opts.clone(),
            Keyspace::Disable,
        );
        txn_max.set_runtime_stats(Some(Arc::clone(&stats_b)));

        let mut txn_off =
            Transaction::new(Timestamp::from_version(10), pd, ro_opts, Keyspace::Disable);
        assert!(txn_off.runtime_stats().is_none());

        // Run all three inside the same task-local ExecDetails scope: stats stay strictly per-txn.
        let exec_details = Arc::new(crate::ExecDetails::default());
        crate::with_exec_details(Arc::clone(&exec_details), async {
            assert_eq!(
                txn_a.get(b"k1".to_vec()).await.unwrap(),
                Some(b"val".to_vec())
            );
            let pairs: Vec<_> = txn_a
                .batch_get(vec![b"k2".to_vec(), b"k3".to_vec()])
                .await
                .unwrap()
                .collect();
            assert_eq!(pairs.len(), 2);

            assert_eq!(
                txn_max.get(b"k1".to_vec()).await.unwrap(),
                Some(b"val".to_vec())
            );
            assert_eq!(
                txn_off.get(b"k1".to_vec()).await.unwrap(),
                Some(b"val".to_vec())
            );

            // Clearing runtime_stats stops further recording into `stats_a`.
            txn_a.set_runtime_stats(None);
            assert_eq!(
                txn_a.get(b"k4".to_vec()).await.unwrap(),
                Some(b"val".to_vec())
            );
        })
        .await;

        assert_eq!(stats_a.time_detail().process_time, 300 + 1_100);
        assert_eq!(stats_b.time_detail().process_time, 700);
        let snap_a = stats_a.snapshot();
        assert_eq!(snap_a.rpc_stats.rpc_stats.len(), 2);
        assert_eq!(snap_a.rpc_stats.rpc_stats[0].cmd, "Get");
        assert_eq!(snap_a.rpc_stats.rpc_stats[0].count, 1);
        assert_eq!(snap_a.rpc_stats.rpc_stats[1].cmd, "BatchGet");
        assert_eq!(snap_a.rpc_stats.rpc_stats[1].count, 1);
        let snap_b = stats_b.snapshot();
        assert_eq!(snap_b.rpc_stats.rpc_stats.len(), 1);
        assert_eq!(snap_b.rpc_stats.rpc_stats[0].cmd, "Get");
        assert_eq!(snap_b.rpc_stats.rpc_stats[0].count, 1);
    }

    #[tokio::test]
    async fn test_snapshot_runtime_stats_records_backoff_and_resolve_lock() {
        use crate::proto::errorpb;

        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_hook = Arc::clone(&attempts);
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::GetRequest>() {
                    let n = attempts_hook.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        return Ok(Box::new(kvrpcpb::GetResponse {
                            region_error: Some(Box::new(errorpb::Error {
                                region_not_found: Some(errorpb::RegionNotFound { region_id: 1 }),
                                ..Default::default()
                            })),
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    if n == 1 {
                        return Ok(Box::new(kvrpcpb::GetResponse {
                            error: Some(Box::new(kvrpcpb::KeyError {
                                locked: Some(kvrpcpb::LockInfo {
                                    primary_lock: b"k1".to_vec(),
                                    lock_version: 5,
                                    key: b"k1".to_vec(),
                                    lock_ttl: 1,
                                    ..Default::default()
                                }),
                                ..Default::default()
                            })),
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        value: b"ok".to_vec(),
                        exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                            scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                                total_versions: 1,
                                processed_versions: 1,
                                processed_versions_size: 42,
                                rocksdb_block_cache_hit_count: 2,
                                get_snapshot_nanos: 12_300,
                                ..Default::default()
                            }),
                            time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                                process_wall_time_ns: 9_000,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 8,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::ResolveLockRequest>() {
                    return Ok(Box::new(kvrpcpb::ResolveLockResponse::default()) as Box<dyn Any>);
                }
                panic!("unexpected RPC in test_snapshot_runtime_stats_records_backoff_and_resolve_lock");
            },
        )));

        let ro_opts = TransactionOptions::new_optimistic()
            .read_only()
            .retry_options(crate::RetryOptions::new(
                crate::Backoff::time_budget(2_000),
                crate::Backoff::time_budget(2_000),
            ))
            .drop_check(super::CheckLevel::None);
        let stats = Arc::new(crate::SnapshotRuntimeStats::new());
        let mut txn = Transaction::new(Timestamp::from_version(10), pd, ro_opts, Keyspace::Disable);
        txn.set_runtime_stats(Some(Arc::clone(&stats)));

        assert_eq!(txn.get(b"k1".to_vec()).await.unwrap(), Some(b"ok".to_vec()));
        let snap = stats.snapshot();
        assert_eq!(snap.time_detail.process_time, 9_000);
        assert_eq!(snap.scan_detail.processed_keys, 1);
        assert_eq!(snap.scan_detail.processed_keys_size, 42);
        assert_eq!(snap.scan_detail.total_keys, 1);
        assert_eq!(snap.scan_detail.rocksdb_block_cache_hit_count, 2);
        assert_eq!(snap.scan_detail.get_snapshot_duration, 12_300);
        assert_eq!(snap.rpc_stats.err_stats.get("region_not_found"), Some(&1));
        assert!(snap.backoff_times.get("regionMiss").copied().unwrap_or(0) >= 1);
        assert!(snap.resolve_lock_time > 0);
        let get_stat = snap
            .rpc_stats
            .rpc_stats
            .iter()
            .find(|s| s.cmd == "Get")
            .expect("Get RPC stat");
        assert_eq!(get_stat.count, 3);
        let rl_stat = snap
            .rpc_stats
            .rpc_stats
            .iter()
            .find(|s| s.cmd == "ResolveLock")
            .expect("ResolveLock RPC stat");
        assert_eq!(rl_stat.count, 1);
    }

    #[tokio::test]
    async fn test_rpc_target_observer_kv_paths_retry_and_isolation() {
        use crate::proto::{errorpb, metapb};

        let get_attempts = Arc::new(AtomicUsize::new(0));
        let get_attempts_hook = Arc::clone(&get_attempts);
        let client = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            if req.is::<kvrpcpb::GetRequest>() {
                let n = get_attempts_hook.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    // First attempt fails with NotLeader to force retry on a different store.
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        region_error: Some(Box::new(errorpb::Error {
                            not_leader: Some(errorpb::NotLeader {
                                region_id: 1,
                                leader: Some(metapb::Peer {
                                    id: 2,
                                    store_id: 2,
                                    ..Default::default()
                                }),
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                return Ok(Box::new(kvrpcpb::GetResponse {
                    value: b"val".to_vec(),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if let Some(bg) = req.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                return Ok(Box::new(kvrpcpb::BatchGetResponse {
                    pairs: bg
                        .keys
                        .iter()
                        .map(|k| kvrpcpb::KvPair {
                            key: k.clone(),
                            value: b"ok".to_vec(),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::ScanRequest>() {
                return Ok(Box::new(kvrpcpb::ScanResponse {
                    pairs: vec![kvrpcpb::KvPair {
                        key: vec![1],
                        value: b"v1".to_vec(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::PrewriteRequest>() {
                return Ok(Box::new(kvrpcpb::PrewriteResponse {
                    one_pc_commit_ts: 42,
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            panic!("unexpected RPC in test_rpc_target_observer_kv_paths_retry_and_isolation");
        });

        let client_for_store = client.clone();
        let store_seq = Arc::new(AtomicUsize::new(0));
        let store_seq_hook = Arc::clone(&store_seq);
        let pd = Arc::new(
            MockPdClient::new(client)
                .with_update_leader_hook(|_, _| Ok(()))
                .with_map_region_to_store_hook(move |region| {
                    let id = region.id();
                    let addr = if id == 1 {
                        // Alternate store on region 1 so NotLeader retry hits a second store address.
                        let n = store_seq_hook.fetch_add(1, Ordering::SeqCst);
                        if n == 0 {
                            "10.0.0.1:20160".to_owned()
                        } else {
                            "10.0.0.2:20160".to_owned()
                        }
                    } else {
                        format!("10.0.0.{}:20160", id + 1)
                    };
                    Ok(
                        crate::store::RegionStore::new(region, Arc::new(client_for_store.clone()))
                            .with_store(Arc::new(metapb::Store {
                                id,
                                address: addr,
                                ..Default::default()
                            })),
                    )
                }),
        );

        let observed = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let observed_hook = Arc::clone(&observed);
        let observer = crate::RpcTargetObserver::new(move |addr: &str| {
            observed_hook.lock().unwrap().push(addr.to_owned());
        });

        let opts = TransactionOptions::new_optimistic()
            .try_one_pc()
            .retry_options(crate::RetryOptions::default_optimistic())
            .heartbeat_option(HeartbeatOption::NoHeartbeat)
            .drop_check(super::CheckLevel::None);

        // 1. Get with NotLeader retry observes BOTH store attempts before dispatch.
        let mut txn = Transaction::new(
            Timestamp::from_version(10),
            Arc::clone(&pd),
            opts.clone(),
            Keyspace::Disable,
        );
        assert!(txn.rpc_target_observer().is_none());
        txn.set_rpc_target_observer(Some(observer.clone()));
        assert_eq!(txn.rpc_target_observer(), Some(&observer));
        assert_eq!(txn.get(vec![1]).await.unwrap(), Some(b"val".to_vec()));
        assert_eq!(
            *observed.lock().unwrap(),
            vec!["10.0.0.1:20160".to_owned(), "10.0.0.2:20160".to_owned()]
        );

        // 2. Multi-region BatchGet observes both regions' store addresses.
        observed.lock().unwrap().clear();
        let pairs: Vec<_> = txn
            .batch_get(vec![vec![2], vec![20]])
            .await
            .unwrap()
            .collect();
        assert_eq!(pairs.len(), 2);
        let mut bg_addrs = observed.lock().unwrap().clone();
        bg_addrs.sort();
        assert_eq!(
            bg_addrs,
            vec!["10.0.0.2:20160".to_owned(), "10.0.0.3:20160".to_owned()]
        );

        // 3. KVScanner observes store address before ScanRequest dispatch.
        observed.lock().unwrap().clear();
        let mut scanner =
            txn.owned_scanner((vec![1]..vec![5]).into(), crate::ScanOptions::default());
        scanner.next().await.unwrap();
        assert!(scanner.is_valid());
        assert_eq!(*observed.lock().unwrap(), vec!["10.0.0.2:20160".to_owned()]);

        // 4. Write commit (1PC prewrite) observes target store address.
        observed.lock().unwrap().clear();
        txn.put(vec![1], b"new".to_vec()).await.unwrap();
        assert!(txn.commit().await.unwrap().is_some());
        assert_eq!(*observed.lock().unwrap(), vec!["10.0.0.2:20160".to_owned()]);

        // 5. Clearing observer stops further notifications.
        observed.lock().unwrap().clear();
        let mut txn_off = Transaction::new(
            Timestamp::from_version(10),
            pd,
            opts.read_only(),
            Keyspace::Disable,
        );
        txn_off.set_rpc_target_observer(Some(observer));
        txn_off.set_rpc_target_observer(None);
        assert!(txn_off.rpc_target_observer().is_none());
        assert_eq!(txn_off.get(vec![2]).await.unwrap(), Some(b"val".to_vec()));
        assert!(observed.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_rpc_target_observer_lock_resolution_observes_primary_store_not_background_cleanup(
    ) {
        use crate::proto::{errorpb, metapb};

        let get_attempts = Arc::new(AtomicUsize::new(0));
        let get_attempts_hook = Arc::clone(&get_attempts);
        let bg_resolve_calls = Arc::new(AtomicUsize::new(0));
        let bg_resolve_hook = Arc::clone(&bg_resolve_calls);

        let client = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            if req.is::<kvrpcpb::GetRequest>() {
                let n = get_attempts_hook.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    // Key [1] (region 1, store 1) is locked by a txn whose primary is [20]
                    // (region 2, store 3).
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        error: Some(Box::new(kvrpcpb::KeyError {
                            locked: Some(kvrpcpb::LockInfo {
                                primary_lock: vec![20],
                                lock_version: 5,
                                key: vec![1],
                                lock_ttl: 0,
                                txn_size: 2,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                return Ok(Box::new(kvrpcpb::GetResponse {
                    value: b"resolved-val".to_vec(),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                // Report rolled back so the read can ignore the lock immediately while
                // `resolve_in_background` spawns async `ResolveLock` cleanup.
                return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                    action: kvrpcpb::Action::TtlExpireRollback as i32,
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::ResolveLockRequest>() {
                bg_resolve_hook.fetch_add(1, Ordering::SeqCst);
                return Ok(Box::new(kvrpcpb::ResolveLockResponse::default()) as Box<dyn Any>);
            }
            let _ = errorpb::Error::default();
            panic!(
                "unexpected RPC in test_rpc_target_observer_lock_resolution_observes_primary_store_not_background_cleanup"
            );
        });

        let client_for_store = client.clone();
        let pd = Arc::new(
            MockPdClient::new(client)
                .with_timestamp_hook(|| Timestamp::from_version(100))
                .with_map_region_to_store_hook(move |region| {
                    let id = region.id();
                    let addr = if id == 1 {
                        "10.0.0.1:20160".to_owned()
                    } else {
                        "10.0.0.3:20160".to_owned()
                    };
                    Ok(
                        crate::store::RegionStore::new(region, Arc::new(client_for_store.clone()))
                            .with_store(Arc::new(metapb::Store {
                                id,
                                address: addr,
                                ..Default::default()
                            })),
                    )
                }),
        );

        let observed = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let observed_hook = Arc::clone(&observed);
        let observer = crate::RpcTargetObserver::new(move |addr: &str| {
            observed_hook.lock().unwrap().push(addr.to_owned());
        });

        let opts = TransactionOptions::new_optimistic()
            .read_only()
            .retry_options(crate::RetryOptions::default_optimistic())
            .drop_check(super::CheckLevel::None);
        let mut txn = Transaction::new(Timestamp::from_version(10), pd, opts, Keyspace::Disable);
        txn.set_rpc_target_observer(Some(observer));

        assert_eq!(
            txn.get(vec![1]).await.unwrap(),
            Some(b"resolved-val".to_vec())
        );

        // Wait for `resolve_in_background` to actually dispatch `ResolveLockRequest`.
        for _ in 0..100 {
            if bg_resolve_calls.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(bg_resolve_calls.load(Ordering::SeqCst), 1);

        // Synchronous Get -> CheckTxnStatus (primary on store 3) -> Get retry are observed,
        // while background ResolveLock cleanup is NOT observed.
        assert_eq!(
            *observed.lock().unwrap(),
            vec![
                "10.0.0.1:20160".to_owned(),
                "10.0.0.3:20160".to_owned(),
                "10.0.0.1:20160".to_owned(),
            ]
        );
    }

    #[tokio::test]
    async fn test_rpc_target_observer_excludes_background_secondary_commit_and_cleanup() {
        use crate::proto::metapb;

        let commit_secondary_calls = Arc::new(AtomicUsize::new(0));
        let commit_secondary_hook = Arc::clone(&commit_secondary_calls);
        let batch_rollback_calls = Arc::new(AtomicUsize::new(0));
        let batch_rollback_hook = Arc::clone(&batch_rollback_calls);
        let pessimistic_rollback_calls = Arc::new(AtomicUsize::new(0));
        let pessimistic_rollback_hook = Arc::clone(&pessimistic_rollback_calls);
        let fail_prewrite = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fail_prewrite_hook = Arc::clone(&fail_prewrite);

        let client = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            if let Some(pw) = req.downcast_ref::<kvrpcpb::PrewriteRequest>() {
                if fail_prewrite_hook.load(Ordering::SeqCst) {
                    return Ok(Box::new(kvrpcpb::PrewriteResponse {
                        errors: vec![kvrpcpb::KeyError {
                            conflict: Some(kvrpcpb::WriteConflict::default()),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                let _ = pw;
                return Ok(Box::new(kvrpcpb::PrewriteResponse::default()) as Box<dyn Any>);
            }
            if let Some(c) = req.downcast_ref::<kvrpcpb::CommitRequest>() {
                if c.keys.iter().any(|k| k == &vec![20]) {
                    commit_secondary_hook.fetch_add(1, Ordering::SeqCst);
                }
                return Ok(Box::new(kvrpcpb::CommitResponse::default()) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::BatchRollbackRequest>() {
                batch_rollback_hook.fetch_add(1, Ordering::SeqCst);
                return Ok(Box::new(kvrpcpb::BatchRollbackResponse::default()) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::PessimisticLockRequest>() {
                return Ok(Box::new(kvrpcpb::PessimisticLockResponse::default()) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::PessimisticRollbackRequest>() {
                pessimistic_rollback_hook.fetch_add(1, Ordering::SeqCst);
                return Ok(
                    Box::new(kvrpcpb::PessimisticRollbackResponse::default()) as Box<dyn Any>
                );
            }
            panic!(
                "unexpected RPC in test_rpc_target_observer_excludes_background_secondary_commit_and_cleanup"
            );
        });

        let client_for_store = client.clone();
        let pd = Arc::new(
            MockPdClient::new(client)
                .with_timestamp_hook(|| Timestamp::from_version(50))
                .with_map_region_to_store_hook(move |region| {
                    let id = region.id();
                    let addr = if id == 1 {
                        "10.0.0.1:20160".to_owned()
                    } else {
                        "10.0.0.3:20160".to_owned()
                    };
                    Ok(
                        crate::store::RegionStore::new(region, Arc::new(client_for_store.clone()))
                            .with_store(Arc::new(metapb::Store {
                                id,
                                address: addr,
                                ..Default::default()
                            })),
                    )
                }),
        );

        let observed = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let observed_hook = Arc::clone(&observed);
        let observer = crate::RpcTargetObserver::new(move |addr: &str| {
            observed_hook.lock().unwrap().push(addr.to_owned());
        });

        let opts = TransactionOptions::new_optimistic()
            .retry_options(crate::RetryOptions::none())
            .heartbeat_option(HeartbeatOption::NoHeartbeat)
            .drop_check(super::CheckLevel::None);

        // 1. 2PC commit: prewrite (stores 1 & 3) + commit primary (store 1) are observed,
        //    while spawned secondary commit (store 3) is NOT observed.
        let mut txn = Transaction::new(
            Timestamp::from_version(10),
            Arc::clone(&pd),
            opts.clone(),
            Keyspace::Disable,
        );
        txn.set_rpc_target_observer(Some(observer.clone()));
        txn.put(vec![1], b"p".to_vec()).await.unwrap();
        txn.put(vec![20], b"s".to_vec()).await.unwrap();
        assert!(txn.commit().await.unwrap().is_some());
        // Clear right after `commit()` returns; background `commit_secondary` must not record.
        let sync_addrs = std::mem::take(&mut *observed.lock().unwrap());
        assert_eq!(sync_addrs.len(), 3);
        for _ in 0..100 {
            if commit_secondary_calls.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(commit_secondary_calls.load(Ordering::SeqCst), 1);
        assert!(observed.lock().unwrap().is_empty());

        // 2. Failed prewrite spawns background BatchRollback cleanup — must NOT observe cleanup.
        fail_prewrite.store(true, Ordering::SeqCst);
        let mut txn_fail = Transaction::new(
            Timestamp::from_version(20),
            Arc::clone(&pd),
            opts,
            Keyspace::Disable,
        );
        txn_fail.set_rpc_target_observer(Some(observer.clone()));
        txn_fail.put(vec![1], b"p".to_vec()).await.unwrap();
        assert!(txn_fail.commit().await.is_err());
        observed.lock().unwrap().clear();
        for _ in 0..100 {
            if batch_rollback_calls.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(batch_rollback_calls.load(Ordering::SeqCst) >= 1);
        assert!(observed.lock().unwrap().is_empty());

        // 3. Synchronous pessimistic-lock rollback (`txn.rollback()` before prewrite) IS observed.
        let pess_opts = TransactionOptions::new_pessimistic()
            .retry_options(crate::RetryOptions::none())
            .heartbeat_option(HeartbeatOption::NoHeartbeat)
            .drop_check(super::CheckLevel::None);
        let mut pess = Transaction::new(
            Timestamp::from_version(30),
            Arc::clone(&pd),
            pess_opts.clone(),
            Keyspace::Disable,
        );
        pess.set_rpc_target_observer(Some(observer.clone()));
        pess.lock_keys(vec![vec![1]]).await.unwrap();
        observed.lock().unwrap().clear();
        pess.rollback().await.unwrap();
        assert_eq!(*observed.lock().unwrap(), vec!["10.0.0.1:20160".to_owned()]);

        // 4. Pessimistic commit failing schema check spawns background PessimisticRollback via
        //    `spawn_cleanup(false)` — must NOT observe background pessimistic cleanup.
        let before_pess_rb = pessimistic_rollback_calls.load(Ordering::SeqCst);
        let mut pess_fail = Transaction::new(
            Timestamp::from_version(40),
            pd,
            pess_opts.try_one_pc(),
            Keyspace::Disable,
        );
        pess_fail.set_rpc_target_observer(Some(observer));
        pess_fail.lock_keys(vec![vec![1]]).await.unwrap();
        pess_fail.put(vec![1], b"v".to_vec()).await.unwrap();
        pess_fail.set_schema_validator(|_| {
            Err(crate::Error::StringError(
                "information schema is changed".to_owned(),
            ))
        });
        observed.lock().unwrap().clear();
        assert!(pess_fail.commit().await.is_err());
        for _ in 0..100 {
            if pessimistic_rollback_calls.load(Ordering::SeqCst) > before_pess_rb {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(pessimistic_rollback_calls.load(Ordering::SeqCst) > before_pess_rb);
        assert!(observed.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_rpc_trace_observer_kv_multi_region_scan_error_and_isolation() {
        use crate::proto::{errorpb, metapb};
        use crate::Error;
        use std::sync::atomic::AtomicBool;

        let get_attempts = Arc::new(AtomicUsize::new(0));
        let get_attempts_hook = Arc::clone(&get_attempts);
        let epoch_not_match_once = Arc::new(AtomicBool::new(false));
        let epoch_not_match_hook = Arc::clone(&epoch_not_match_once);
        let fail_get = Arc::new(AtomicBool::new(false));
        let fail_get_hook = Arc::clone(&fail_get);
        let client = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            if req.is::<kvrpcpb::GetRequest>() {
                if fail_get_hook.load(Ordering::SeqCst) {
                    return Err(Error::StringError("get-transport-fail".to_owned()));
                }
                if epoch_not_match_hook.swap(false, Ordering::SeqCst) {
                    // Simulate EpochNotMatch re-split where the reloaded region keeps the same
                    // region_id = 1: must allocate a NEW send_seq with attempt = 0.
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        region_error: Some(Box::new(errorpb::Error {
                            epoch_not_match: Some(errorpb::EpochNotMatch {
                                current_regions: vec![metapb::Region {
                                    id: 1,
                                    start_key: vec![],
                                    end_key: vec![10],
                                    region_epoch: Some(metapb::RegionEpoch {
                                        conf_ver: 1,
                                        version: 2,
                                    }),
                                    peers: vec![metapb::Peer {
                                        id: 2,
                                        store_id: 2,
                                        ..Default::default()
                                    }],
                                    ..Default::default()
                                }],
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                let n = get_attempts_hook.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    // RegionError response still exposes ExecDetailsV2 to RpcTraceObserver.
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        region_error: Some(Box::new(errorpb::Error {
                            not_leader: Some(errorpb::NotLeader {
                                region_id: 1,
                                leader: Some(metapb::Peer {
                                    id: 2,
                                    store_id: 2,
                                    ..Default::default()
                                }),
                            }),
                            ..Default::default()
                        })),
                        exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                            time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                                process_wall_time_ns: 111,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                return Ok(Box::new(kvrpcpb::GetResponse {
                    value: b"val".to_vec(),
                    exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                        time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                            process_wall_time_ns: 222,
                            wait_wall_time_ns: 33,
                            ..Default::default()
                        }),
                        scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                            processed_versions: 1,
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if let Some(bg) = req.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                let region_id = bg.context.as_ref().map_or(0, |c| c.region_id);
                return Ok(Box::new(kvrpcpb::BatchGetResponse {
                    pairs: bg
                        .keys
                        .iter()
                        .map(|k| kvrpcpb::KvPair {
                            key: k.clone(),
                            value: b"ok".to_vec(),
                            ..Default::default()
                        })
                        .collect(),
                    exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                        time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                            process_wall_time_ns: region_id * 1000,
                            ..Default::default()
                        }),
                        scan_detail_v2: Some(kvrpcpb::ScanDetailV2 {
                            processed_versions: region_id,
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::ScanRequest>() {
                return Ok(Box::new(kvrpcpb::ScanResponse {
                    pairs: vec![kvrpcpb::KvPair {
                        key: vec![1],
                        value: b"v1".to_vec(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            panic!("unexpected RPC in test_rpc_trace_observer_kv_multi_region_scan_error_and_isolation");
        });

        let client_for_store = client.clone();
        let store_seq = Arc::new(AtomicUsize::new(0));
        let store_seq_hook = Arc::clone(&store_seq);
        let pd = Arc::new(
            MockPdClient::new(client)
                .with_update_leader_hook(|_, _| Ok(()))
                .with_map_region_to_store_hook(move |region| {
                    let id = region.id();
                    let addr = if id == 1 {
                        let n = store_seq_hook.fetch_add(1, Ordering::SeqCst);
                        if n == 0 {
                            "10.0.0.1:20160".to_owned()
                        } else {
                            "10.0.0.2:20160".to_owned()
                        }
                    } else {
                        format!("10.0.0.{}:20160", id + 1)
                    };
                    Ok(
                        crate::store::RegionStore::new(region, Arc::new(client_for_store.clone()))
                            .with_store(Arc::new(metapb::Store {
                                id,
                                address: addr,
                                ..Default::default()
                            })),
                    )
                }),
        );

        let events = Arc::new(std::sync::Mutex::new(Vec::<crate::RpcTraceEvent>::new()));
        let events_hook = Arc::clone(&events);
        let observer = crate::RpcTraceObserver::new(move |ev: &crate::RpcTraceEvent| {
            events_hook.lock().unwrap().push(ev.clone());
        });

        let opts = TransactionOptions::new_optimistic()
            .retry_options(crate::RetryOptions::default_optimistic())
            .heartbeat_option(HeartbeatOption::NoHeartbeat)
            .drop_check(super::CheckLevel::None);

        // 1. Single-region Get with NotLeader retry emits two Get events with distinct stores
        //    and ExecDetailsV2 payloads (including on the RegionError attempt).
        let mut txn = Transaction::new(
            Timestamp::from_version(10),
            Arc::clone(&pd),
            opts.clone(),
            Keyspace::Disable,
        );
        assert!(txn.rpc_trace_observer().is_none());
        txn.set_rpc_trace_observer(Some(observer.clone()));
        assert_eq!(txn.rpc_trace_observer(), Some(&observer));
        assert_eq!(
            txn.cop_sender().unwrap().rpc_trace_observer(),
            Some(&observer)
        );

        assert_eq!(txn.get(vec![1]).await.unwrap(), Some(b"val".to_vec()));
        let get_evs = events.lock().unwrap().clone();
        assert_eq!(get_evs.len(), 2);
        // NotLeader(Some(leader)) retry stays in the same SendReqCtx (same send_seq, attempt 0 -> 1).
        assert_ne!(get_evs[0].send_seq, 0);
        assert_eq!(get_evs[0].send_seq, get_evs[1].send_seq);
        assert_eq!(get_evs[0].attempt, 0);
        assert_eq!(get_evs[1].attempt, 1);
        assert_eq!(get_evs[0].region_id, 1);
        assert_eq!(get_evs[0].store_addr, "10.0.0.1:20160");
        assert_eq!(get_evs[0].cmd_type, "Get");
        assert_eq!(get_evs[0].batch_receive, None);
        assert_eq!(
            get_evs[0]
                .exec_details_v2
                .as_ref()
                .and_then(|d| d.time_detail_v2.as_ref())
                .map(|t| t.process_wall_time_ns),
            Some(111)
        );
        assert_eq!(get_evs[1].region_id, 1);
        assert_eq!(get_evs[1].store_addr, "10.0.0.2:20160");
        assert_eq!(get_evs[1].cmd_type, "Get");
        assert_eq!(
            get_evs[1]
                .exec_details_v2
                .as_ref()
                .and_then(|d| d.time_detail_v2.as_ref())
                .map(|t| t.process_wall_time_ns),
            Some(222)
        );
        assert_eq!(
            get_evs[1]
                .exec_details_v2
                .as_ref()
                .and_then(|d| d.scan_detail_v2.as_ref())
                .map(|s| s.processed_versions),
            Some(1)
        );

        // 2. Multi-region BatchGet emits one independent event per region shard.
        events.lock().unwrap().clear();
        let pairs: Vec<_> = txn
            .batch_get(vec![vec![2], vec![20]])
            .await
            .unwrap()
            .collect();
        assert_eq!(pairs.len(), 2);
        let mut bg_evs = events.lock().unwrap().clone();
        bg_evs.sort_by_key(|e| e.region_id);
        assert_eq!(bg_evs.len(), 2);
        assert_ne!(bg_evs[0].send_seq, 0);
        assert_ne!(bg_evs[1].send_seq, 0);
        assert_ne!(bg_evs[0].send_seq, bg_evs[1].send_seq);
        assert_eq!(bg_evs[0].attempt, 0);
        assert_eq!(bg_evs[1].attempt, 0);
        assert_eq!(bg_evs[0].region_id, 1);
        assert_eq!(bg_evs[0].store_addr, "10.0.0.2:20160");
        assert_eq!(bg_evs[0].cmd_type, "BatchGet");
        assert_eq!(
            bg_evs[0]
                .exec_details_v2
                .as_ref()
                .and_then(|d| d.time_detail_v2.as_ref())
                .map(|t| t.process_wall_time_ns),
            Some(1000)
        );
        assert_eq!(bg_evs[1].region_id, 2);
        assert_eq!(bg_evs[1].store_addr, "10.0.0.3:20160");
        assert_eq!(bg_evs[1].cmd_type, "BatchGet");
        assert_eq!(
            bg_evs[1]
                .exec_details_v2
                .as_ref()
                .and_then(|d| d.time_detail_v2.as_ref())
                .map(|t| t.process_wall_time_ns),
            Some(2000)
        );

        // 3. KVScanner emits Scan event.
        events.lock().unwrap().clear();
        let mut scanner =
            txn.owned_scanner((vec![1]..vec![5]).into(), crate::ScanOptions::default());
        scanner.next().await.unwrap();
        assert!(scanner.is_valid());
        let scan_evs = events.lock().unwrap().clone();
        assert_eq!(scan_evs.len(), 1);
        assert_eq!(scan_evs[0].region_id, 1);
        assert_eq!(scan_evs[0].cmd_type, "Scan");
        assert_eq!(scan_evs[0].exec_details_v2, None);

        // 4. EpochNotMatch re-split keeping the SAME region_id = 1 starts a NEW send_seq
        //    with attempt = 0 (distinguishable from in-loop NotLeader retries).
        events.lock().unwrap().clear();
        epoch_not_match_once.store(true, Ordering::SeqCst);
        assert_eq!(txn.get(vec![5]).await.unwrap(), Some(b"val".to_vec()));
        let resplit_evs = events.lock().unwrap().clone();
        assert_eq!(resplit_evs.len(), 2);
        assert_eq!(resplit_evs[0].region_id, 1);
        assert_eq!(resplit_evs[1].region_id, 1);
        assert_ne!(resplit_evs[0].send_seq, resplit_evs[1].send_seq);
        assert_eq!(resplit_evs[0].attempt, 0);
        assert_eq!(resplit_evs[1].attempt, 0);

        // 5. Transport error still fires an event with exec_details_v2 == None.
        events.lock().unwrap().clear();
        fail_get.store(true, Ordering::SeqCst);
        let err = txn.get(vec![3]).await.unwrap_err();
        assert!(format!("{err:?}").contains("get-transport-fail"));
        let err_evs = events.lock().unwrap().clone();
        assert_eq!(err_evs.len(), 1);
        assert_eq!(err_evs[0].region_id, 1);
        assert_eq!(err_evs[0].cmd_type, "Get");
        assert_eq!(err_evs[0].exec_details_v2, None);

        // 6. Clearing observer isolates subsequent reads.
        fail_get.store(false, Ordering::SeqCst);
        events.lock().unwrap().clear();
        txn.set_rpc_trace_observer(None);
        assert!(txn.rpc_trace_observer().is_none());
        assert_eq!(txn.get(vec![4]).await.unwrap(), Some(b"val".to_vec()));
        assert!(events.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_rpc_trace_observer_lock_resolution_and_excludes_background_cleanup() {
        use crate::proto::metapb;
        use std::sync::atomic::AtomicBool;

        let fail_prewrite = Arc::new(AtomicBool::new(false));
        let fail_prewrite_hook = Arc::clone(&fail_prewrite);
        let commit_secondary_calls = Arc::new(AtomicUsize::new(0));
        let commit_secondary_hook = Arc::clone(&commit_secondary_calls);
        let batch_rollback_calls = Arc::new(AtomicUsize::new(0));
        let batch_rollback_hook = Arc::clone(&batch_rollback_calls);
        let pessimistic_rollback_calls = Arc::new(AtomicUsize::new(0));
        let pessimistic_rollback_hook = Arc::clone(&pessimistic_rollback_calls);
        let resolve_lock_calls = Arc::new(AtomicUsize::new(0));
        let resolve_lock_hook = Arc::clone(&resolve_lock_calls);
        let get_calls = Arc::new(AtomicUsize::new(0));
        let get_calls_hook = Arc::clone(&get_calls);

        let client = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            if req.is::<kvrpcpb::GetRequest>() {
                if get_calls_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        error: Some(Box::new(kvrpcpb::KeyError {
                            locked: Some(kvrpcpb::LockInfo {
                                primary_lock: vec![20],
                                lock_version: 5,
                                key: vec![1],
                                lock_ttl: 0,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                return Ok(Box::new(kvrpcpb::GetResponse {
                    value: b"unlocked".to_vec(),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                    commit_version: 8,
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::ResolveLockRequest>() {
                resolve_lock_hook.fetch_add(1, Ordering::SeqCst);
                return Ok(Box::new(kvrpcpb::ResolveLockResponse::default()) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::PrewriteRequest>() {
                if fail_prewrite_hook.load(Ordering::SeqCst) {
                    return Ok(Box::new(kvrpcpb::PrewriteResponse {
                        errors: vec![kvrpcpb::KeyError {
                            conflict: Some(kvrpcpb::WriteConflict::default()),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                return Ok(Box::new(kvrpcpb::PrewriteResponse::default()) as Box<dyn Any>);
            }
            if let Some(commit) = req.downcast_ref::<kvrpcpb::CommitRequest>() {
                if commit.keys.iter().any(|k| k == &vec![20]) {
                    commit_secondary_hook.fetch_add(1, Ordering::SeqCst);
                }
                return Ok(Box::new(kvrpcpb::CommitResponse::default()) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::BatchRollbackRequest>() {
                batch_rollback_hook.fetch_add(1, Ordering::SeqCst);
                return Ok(Box::new(kvrpcpb::BatchRollbackResponse::default()) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::PessimisticLockRequest>() {
                return Ok(Box::new(kvrpcpb::PessimisticLockResponse::default()) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::PessimisticRollbackRequest>() {
                pessimistic_rollback_hook.fetch_add(1, Ordering::SeqCst);
                return Ok(
                    Box::new(kvrpcpb::PessimisticRollbackResponse::default()) as Box<dyn Any>
                );
            }
            panic!("unexpected RPC in test_rpc_trace_observer_lock_resolution_and_excludes_background_cleanup");
        });

        let client_for_store = client.clone();
        let pd = Arc::new(
            MockPdClient::new(client).with_map_region_to_store_hook(move |region| {
                let id = region.id();
                Ok(
                    crate::store::RegionStore::new(region, Arc::new(client_for_store.clone()))
                        .with_store(Arc::new(metapb::Store {
                            id,
                            address: format!("10.0.0.{id}:20160"),
                            ..Default::default()
                        })),
                )
            }),
        );

        let events = Arc::new(std::sync::Mutex::new(Vec::<crate::RpcTraceEvent>::new()));
        let events_hook = Arc::clone(&events);
        let observer = crate::RpcTraceObserver::new(move |ev: &crate::RpcTraceEvent| {
            events_hook.lock().unwrap().push(ev.clone());
        });

        let opts = TransactionOptions::new_optimistic()
            .retry_options(crate::RetryOptions::default_optimistic())
            .heartbeat_option(HeartbeatOption::NoHeartbeat)
            .drop_check(super::CheckLevel::None);

        // 1. Read encountering a lock traces synchronous Get -> CheckTxnStatus -> Get while
        //    detached background ResolveLock cleanup is NOT traced.
        let mut read_txn = Transaction::new(
            Timestamp::from_version(10),
            Arc::clone(&pd),
            opts.clone(),
            Keyspace::Disable,
        );
        read_txn.set_rpc_trace_observer(Some(observer.clone()));
        assert_eq!(
            read_txn.get(vec![1]).await.unwrap(),
            Some(b"unlocked".to_vec())
        );
        for _ in 0..100 {
            if resolve_lock_calls.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(resolve_lock_calls.load(Ordering::SeqCst) >= 1);
        let lock_evs = events.lock().unwrap().clone();
        let cmds: Vec<(&'static str, u64, String)> = lock_evs
            .iter()
            .map(|e| (e.cmd_type, e.region_id, e.store_addr.clone()))
            .collect();
        assert_eq!(
            cmds,
            vec![
                ("Get", 1, "10.0.0.1:20160".to_owned()),
                ("CheckTxnStatus", 2, "10.0.0.2:20160".to_owned()),
                ("Get", 1, "10.0.0.1:20160".to_owned()),
            ]
        );
        // Post-lock retry starts a new SendReqCtx (distinct send_seq, attempt == 0).
        assert_ne!(lock_evs[0].send_seq, lock_evs[2].send_seq);
        assert_eq!(lock_evs[0].attempt, 0);
        assert_eq!(lock_evs[2].attempt, 0);

        // 2. Background secondary commit and background cleanup after failed prewrite are NOT traced.
        events.lock().unwrap().clear();
        let mut write_txn = Transaction::new(
            Timestamp::from_version(20),
            Arc::clone(&pd),
            opts.clone(),
            Keyspace::Disable,
        );
        write_txn.set_rpc_trace_observer(Some(observer.clone()));
        write_txn.put(vec![1], b"p".to_vec()).await.unwrap();
        write_txn.put(vec![20], b"s".to_vec()).await.unwrap();
        write_txn.commit().await.unwrap();
        events.lock().unwrap().clear();
        for _ in 0..100 {
            if commit_secondary_calls.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(commit_secondary_calls.load(Ordering::SeqCst), 1);
        assert!(events.lock().unwrap().is_empty());

        fail_prewrite.store(true, Ordering::SeqCst);
        let mut fail_txn = Transaction::new(
            Timestamp::from_version(30),
            Arc::clone(&pd),
            opts,
            Keyspace::Disable,
        );
        fail_txn.set_rpc_trace_observer(Some(observer.clone()));
        fail_txn.put(vec![1], b"p".to_vec()).await.unwrap();
        assert!(fail_txn.commit().await.is_err());
        events.lock().unwrap().clear();
        for _ in 0..100 {
            if batch_rollback_calls.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(batch_rollback_calls.load(Ordering::SeqCst) >= 1);
        assert!(events.lock().unwrap().is_empty());

        // 3. Pessimistic commit failing schema check spawns background PessimisticRollback via
        //    `spawn_cleanup(false)` — must NOT emit any trace events.
        let pess_opts = TransactionOptions::new_pessimistic()
            .try_one_pc()
            .retry_options(crate::RetryOptions::none())
            .heartbeat_option(HeartbeatOption::NoHeartbeat)
            .drop_check(super::CheckLevel::None);
        let mut pess_fail = Transaction::new(
            Timestamp::from_version(40),
            pd,
            pess_opts,
            Keyspace::Disable,
        );
        pess_fail.set_rpc_trace_observer(Some(observer));
        pess_fail.lock_keys(vec![vec![1]]).await.unwrap();
        pess_fail.put(vec![1], b"v".to_vec()).await.unwrap();
        pess_fail.set_schema_validator(|_| {
            Err(crate::Error::StringError(
                "information schema is changed".to_owned(),
            ))
        });
        events.lock().unwrap().clear();
        assert!(pess_fail.commit().await.is_err());
        for _ in 0..100 {
            if pessimistic_rollback_calls.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(pessimistic_rollback_calls.load(Ordering::SeqCst) >= 1);
        assert!(events.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn snapshot_get_at_max_ts_and_kv_scanner_record_resolving_locks_and_clean_up_on_cancel() {
        use crate::backoff::Backoff;
        use crate::transaction::lock::ResolvingLock;
        use crate::transaction::ScanOptions;
        use crate::Key;

        // 1. Autocommit PointGet at u64::MAX (`get_at_max_ts`) keeps resolving lock visible during
        //    backoff sleep for a live lock, and cancelling the future clears it via RAII Drop.
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
        let entered_tx = Arc::new(std::sync::Mutex::new(Some(entered_tx)));
        let entered_tx_c = entered_tx.clone();
        // Use current physical timestamp so `until_expired` sees a live unexpired lock.
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let live_lock_ts = now_ms << 18;
        let kv_live = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            if req.is::<kvrpcpb::GetRequest>() {
                return Ok(Box::new(kvrpcpb::GetResponse {
                    error: Some(Box::new(kvrpcpb::KeyError {
                        locked: Some(kvrpcpb::LockInfo {
                            key: b"k_live".to_vec(),
                            primary_lock: b"p_live".to_vec(),
                            lock_version: live_lock_ts,
                            lock_ttl: 60_000,
                            lock_type: kvrpcpb::Op::Put as i32,
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                if let Some(tx) = entered_tx_c.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                    lock_ttl: 60_000,
                    commit_version: 0,
                    action: kvrpcpb::Action::NoAction as i32,
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            panic!("unexpected RPC in get_at_max_ts resolving lock test");
        });
        let pd_live = Arc::new(MockPdClient::new(kv_live));
        let opts = TransactionOptions::new_optimistic()
            .read_only()
            .retry_options(crate::RetryOptions::new(
                Backoff::no_backoff(),
                Backoff::no_jitter_backoff(200, 200, 50),
            ))
            .drop_check(super::CheckLevel::None);
        let mut txn = Transaction::new(
            Timestamp::from_version(u64::MAX),
            pd_live.clone(),
            opts,
            Keyspace::Disable,
        );
        let task = tokio::spawn(async move {
            let _ = txn.get(b"k_live".to_vec()).await;
        });
        entered_rx.await.unwrap();
        // Give the task a moment to enter lock_backoff sleep after CheckTxnStatus returns.
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(
            pd_live.lock_resolver_state().unwrap().resolving(),
            vec![ResolvingLock {
                txn_id: u64::MAX,
                lock_txn_id: live_lock_ts,
                key: b"k_live".to_vec(),
                primary: b"p_live".to_vec(),
            }],
            "get_at_max_ts must keep resolving lock recorded across backoff sleep"
        );
        task.abort();
        let _ = task.await;
        assert!(
            pd_live
                .lock_resolver_state()
                .unwrap()
                .resolving()
                .is_empty(),
            "aborting get_at_max_ts must drop ResolvingLocksGuard and clear resolving state"
        );

        // 2. KVScanner::fetch_remote_page records response-level lock during resolution and clears
        //    on completion.
        let scan_calls = Arc::new(AtomicUsize::new(0));
        let scan_calls_c = scan_calls.clone();
        let observed_scan = Arc::new(std::sync::Mutex::new(Vec::<ResolvingLock>::new()));
        let observed_scan_c = observed_scan.clone();
        let pd_scan_cell: Arc<std::sync::OnceLock<Arc<MockPdClient>>> =
            Arc::new(std::sync::OnceLock::new());
        let pd_scan_cell_c = pd_scan_cell.clone();
        let kv_scan = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            if req.is::<kvrpcpb::ScanRequest>() {
                if scan_calls_c.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Ok(Box::new(kvrpcpb::ScanResponse {
                        error: Some(Box::new(kvrpcpb::KeyError {
                            locked: Some(kvrpcpb::LockInfo {
                                key: b"sk1".to_vec(),
                                primary_lock: b"sp1".to_vec(),
                                lock_version: 100,
                                lock_ttl: 1,
                                lock_type: kvrpcpb::Op::Put as i32,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                return Ok(Box::new(kvrpcpb::ScanResponse {
                    pairs: vec![kvrpcpb::KvPair {
                        key: b"sk1".to_vec(),
                        value: b"sv1".to_vec(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                if let Some(pd_ref) = pd_scan_cell_c.get() {
                    *observed_scan_c.lock().unwrap() =
                        pd_ref.lock_resolver_state().unwrap().resolving();
                }
                return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                    lock_ttl: 0,
                    commit_version: 0,
                    action: kvrpcpb::Action::LockNotExistRollback as i32,
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if req.is::<kvrpcpb::ResolveLockRequest>() {
                return Ok(Box::new(kvrpcpb::ResolveLockResponse::default()) as Box<dyn Any>);
            }
            panic!("unexpected RPC in kv_scanner resolving lock test");
        });
        let pd_scan = Arc::new(MockPdClient::new(kv_scan));
        pd_scan_cell.set(pd_scan.clone()).ok().unwrap();
        let scan_txn = Transaction::new(
            Timestamp::from_version(777),
            pd_scan.clone(),
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(crate::RetryOptions::new(
                    Backoff::no_backoff(),
                    Backoff::no_jitter_backoff(1, 1, 3),
                ))
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        let mut scanner = scan_txn.owned_scanner(
            (b"s".to_vec()..b"t".to_vec()).into(),
            ScanOptions::default(),
        );
        let first = scanner.next().await.unwrap().unwrap();
        assert_eq!(first.0, Key::from(b"sk1".to_vec()));
        assert_eq!(first.1, b"sv1".to_vec());
        assert_eq!(
            *observed_scan.lock().unwrap(),
            vec![ResolvingLock {
                txn_id: 777,
                lock_txn_id: 100,
                key: b"sk1".to_vec(),
                primary: b"sp1".to_vec(),
            }],
            "KVScanner::fetch_remote_page must record response-level lock while resolving"
        );
        assert!(
            pd_scan
                .lock_resolver_state()
                .unwrap()
                .resolving()
                .is_empty(),
            "KVScanner must clear resolving lock once page fetch completes"
        );
    }

    #[tokio::test]
    async fn test_source_stmt_propagates_across_kv_ops_and_lock_resolution() {
        use crate::Backoff;
        use crate::ScanOptions;
        use std::sync::atomic::AtomicBool;

        type SeenSourceStmts = Arc<Mutex<Vec<(&'static str, Option<kvrpcpb::SourceStmt>)>>>;
        let seen: SeenSourceStmts = Arc::new(Mutex::new(Vec::new()));
        let seen_c = Arc::clone(&seen);
        let return_lock = Arc::new(AtomicBool::new(true));
        let return_lock_c = Arc::clone(&return_lock);

        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            if let Some(r) = req.downcast_ref::<kvrpcpb::GetRequest>() {
                seen_c.lock().unwrap().push((
                    "get",
                    r.context.as_ref().and_then(|c| c.source_stmt.clone()),
                ));
                if r.key == b"locked" && return_lock_c.swap(false, Ordering::SeqCst) {
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        error: Some(Box::new(kvrpcpb::KeyError {
                            locked: Some(kvrpcpb::LockInfo {
                                primary_lock: b"locked".to_vec(),
                                lock_version: 50,
                                key: b"locked".to_vec(),
                                lock_ttl: 0,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                return Ok(Box::new(kvrpcpb::GetResponse {
                    value: b"v".to_vec(),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                seen_c.lock().unwrap().push((
                    "batch_get",
                    r.context.as_ref().and_then(|c| c.source_stmt.clone()),
                ));
                return Ok(Box::new(kvrpcpb::BatchGetResponse::default()) as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::ScanRequest>() {
                seen_c.lock().unwrap().push((
                    "scan",
                    r.context.as_ref().and_then(|c| c.source_stmt.clone()),
                ));
                return Ok(Box::new(kvrpcpb::ScanResponse::default()) as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                seen_c.lock().unwrap().push((
                    "check_txn_status",
                    r.context.as_ref().and_then(|c| c.source_stmt.clone()),
                ));
                return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                    lock_ttl: 0,
                    commit_version: 0,
                    action: kvrpcpb::Action::LockNotExistRollback as i32,
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::ResolveLockRequest>() {
                seen_c.lock().unwrap().push((
                    "resolve_lock",
                    r.context.as_ref().and_then(|c| c.source_stmt.clone()),
                ));
                return Ok(Box::new(kvrpcpb::ResolveLockResponse::default()) as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::PrewriteRequest>() {
                seen_c.lock().unwrap().push((
                    "prewrite",
                    r.context.as_ref().and_then(|c| c.source_stmt.clone()),
                ));
                return Ok(Box::new(kvrpcpb::PrewriteResponse::default()) as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::CommitRequest>() {
                seen_c.lock().unwrap().push((
                    "commit",
                    r.context.as_ref().and_then(|c| c.source_stmt.clone()),
                ));
                return Ok(Box::new(kvrpcpb::CommitResponse::default()) as Box<dyn Any>);
            }
            panic!(
                "unexpected RPC in test_source_stmt_propagates_across_kv_ops_and_lock_resolution"
            );
        });

        let pd = Arc::new(MockPdClient::new(kv));
        let info = crate::SourceStmtInfo::new(42, "alias_a");
        let expected = kvrpcpb::SourceStmt {
            start_ts: 0,
            connection_id: 42,
            stmt_id: 0,
            session_alias: "alias_a".to_owned(),
        };

        let mut txn = Transaction::new(
            Timestamp::from_version(100),
            Arc::clone(&pd),
            TransactionOptions::new_optimistic()
                .source_stmt(Some(info.clone()))
                .retry_options(crate::RetryOptions::new(
                    Backoff::no_backoff(),
                    Backoff::no_jitter_backoff(1, 1, 3),
                ))
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        assert_eq!(txn.source_stmt(), Some(&info));
        assert_eq!(txn.cop_sender().unwrap().source_stmt(), Some(&info));

        // Get + lock resolution (`CheckTxnStatus` + `ResolveLock`), BatchGet, Scan, Scanner.
        assert_eq!(
            txn.get(b"locked".to_vec()).await.unwrap(),
            Some(b"v".to_vec())
        );
        let _: Vec<_> = txn.batch_get(vec![b"k1".to_vec()]).await.unwrap().collect();
        let _: Vec<_> = txn
            .scan(b"a".to_vec()..b"z".to_vec(), 10)
            .await
            .unwrap()
            .collect();
        let mut scanner = txn.owned_scanner(
            (b"a".to_vec()..b"z".to_vec()).into(),
            ScanOptions::default(),
        );
        assert!(scanner.next().await.unwrap().is_none());

        // Write path (`Prewrite` + `Commit`).
        txn.put(b"w1".to_vec(), b"val".to_vec()).await.unwrap();
        txn.commit().await.unwrap();

        let recorded = seen.lock().unwrap().clone();
        for op in [
            "get",
            "check_txn_status",
            "batch_get",
            "scan",
            "prewrite",
            "commit",
        ] {
            assert!(
                recorded.iter().any(|(kind, _)| *kind == op),
                "expected {op} RPC to be captured, saw {recorded:?}"
            );
        }
        for (kind, src) in &recorded {
            assert_eq!(
                src.as_ref(),
                Some(&expected),
                "{kind} RPC should carry Context.source_stmt"
            );
        }

        // Clearing source_stmt leaves Context.source_stmt as None.
        seen.lock().unwrap().clear();
        let mut snap_txn = Transaction::new(
            Timestamp::from_version(u64::MAX),
            Arc::clone(&pd),
            TransactionOptions::new_optimistic()
                .read_only()
                .source_stmt(Some(info))
                .drop_check(super::CheckLevel::None),
            Keyspace::Disable,
        );
        // u64::MAX point get with source_stmt set.
        assert_eq!(
            snap_txn.get(b"k2".to_vec()).await.unwrap(),
            Some(b"v".to_vec())
        );
        assert_eq!(seen.lock().unwrap()[0].1.as_ref(), Some(&expected));

        seen.lock().unwrap().clear();
        snap_txn.set_source_stmt(None);
        assert!(snap_txn.source_stmt().is_none());
        assert_eq!(
            snap_txn.get(b"k3".to_vec()).await.unwrap(),
            Some(b"v".to_vec())
        );
        assert_eq!(seen.lock().unwrap()[0].1, None);
    }

    #[tokio::test]
    async fn test_source_stmt_omitted_on_background_rpcs_rollback_and_heartbeat() {
        use std::sync::atomic::AtomicBool;

        let fail_prewrite = Arc::new(AtomicBool::new(false));
        let fail_prewrite_c = Arc::clone(&fail_prewrite);
        let return_committed_lock = Arc::new(AtomicBool::new(true));
        let return_committed_lock_c = Arc::clone(&return_committed_lock);

        let bg_resolve_calls = Arc::new(AtomicUsize::new(0));
        let bg_resolve_c = Arc::clone(&bg_resolve_calls);
        let secondary_commit_calls = Arc::new(AtomicUsize::new(0));
        let secondary_commit_c = Arc::clone(&secondary_commit_calls);
        let batch_rollback_calls = Arc::new(AtomicUsize::new(0));
        let batch_rollback_c = Arc::clone(&batch_rollback_calls);
        let pess_rollback_calls = Arc::new(AtomicUsize::new(0));
        let pess_rollback_c = Arc::clone(&pess_rollback_calls);
        let heartbeat_calls = Arc::new(AtomicUsize::new(0));
        let heartbeat_c = Arc::clone(&heartbeat_calls);

        type SeenSourceStmts = Arc<Mutex<Vec<(&'static str, Option<kvrpcpb::SourceStmt>)>>>;
        let seen: SeenSourceStmts = Arc::new(Mutex::new(Vec::new()));
        let seen_c = Arc::clone(&seen);

        let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
            if let Some(r) = req.downcast_ref::<kvrpcpb::GetRequest>() {
                seen_c.lock().unwrap().push((
                    "get",
                    r.context.as_ref().and_then(|c| c.source_stmt.clone()),
                ));
                if return_committed_lock_c.swap(false, Ordering::SeqCst) {
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        error: Some(Box::new(kvrpcpb::KeyError {
                            locked: Some(kvrpcpb::LockInfo {
                                primary_lock: vec![20],
                                lock_version: 5,
                                key: vec![1],
                                lock_ttl: 100,
                                ..Default::default()
                            }),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                return Ok(Box::new(kvrpcpb::GetResponse {
                    value: b"ok".to_vec(),
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                seen_c.lock().unwrap().push((
                    "check_txn_status",
                    r.context.as_ref().and_then(|c| c.source_stmt.clone()),
                ));
                return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                    lock_ttl: 0,
                    commit_version: 8,
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::ResolveLockRequest>() {
                seen_c.lock().unwrap().push((
                    "resolve_lock_bg",
                    r.context.as_ref().and_then(|c| c.source_stmt.clone()),
                ));
                bg_resolve_c.fetch_add(1, Ordering::SeqCst);
                return Ok(Box::new(kvrpcpb::ResolveLockResponse::default()) as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::PrewriteRequest>() {
                seen_c.lock().unwrap().push((
                    "prewrite",
                    r.context.as_ref().and_then(|c| c.source_stmt.clone()),
                ));
                if fail_prewrite_c.load(Ordering::SeqCst) {
                    return Ok(Box::new(kvrpcpb::PrewriteResponse {
                        errors: vec![kvrpcpb::KeyError {
                            conflict: Some(kvrpcpb::WriteConflict {
                                start_ts: r.start_version,
                                conflict_ts: r.start_version + 1,
                                key: vec![1],
                                primary: vec![1],
                                ..Default::default()
                            }),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                return Ok(Box::new(kvrpcpb::PrewriteResponse::default()) as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::CommitRequest>() {
                let is_secondary = r.keys.iter().any(|k| k == &vec![20]);
                let label = if is_secondary {
                    secondary_commit_c.fetch_add(1, Ordering::SeqCst);
                    "commit_secondary"
                } else {
                    "commit_primary"
                };
                seen_c.lock().unwrap().push((
                    label,
                    r.context.as_ref().and_then(|c| c.source_stmt.clone()),
                ));
                return Ok(Box::new(kvrpcpb::CommitResponse::default()) as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::BatchRollbackRequest>() {
                seen_c.lock().unwrap().push((
                    "batch_rollback",
                    r.context.as_ref().and_then(|c| c.source_stmt.clone()),
                ));
                batch_rollback_c.fetch_add(1, Ordering::SeqCst);
                return Ok(Box::new(kvrpcpb::BatchRollbackResponse::default()) as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::PessimisticLockRequest>() {
                seen_c.lock().unwrap().push((
                    "pessimistic_lock",
                    r.context.as_ref().and_then(|c| c.source_stmt.clone()),
                ));
                return Ok(Box::new(kvrpcpb::PessimisticLockResponse::default()) as Box<dyn Any>);
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::PessimisticRollbackRequest>() {
                seen_c.lock().unwrap().push((
                    "pessimistic_rollback",
                    r.context.as_ref().and_then(|c| c.source_stmt.clone()),
                ));
                pess_rollback_c.fetch_add(1, Ordering::SeqCst);
                return Ok(
                    Box::new(kvrpcpb::PessimisticRollbackResponse::default()) as Box<dyn Any>
                );
            }
            if let Some(r) = req.downcast_ref::<kvrpcpb::TxnHeartBeatRequest>() {
                seen_c.lock().unwrap().push((
                    "txn_heartbeat",
                    r.context.as_ref().and_then(|c| c.source_stmt.clone()),
                ));
                heartbeat_c.fetch_add(1, Ordering::SeqCst);
                return Ok(Box::new(kvrpcpb::TxnHeartBeatResponse {
                    lock_ttl: 1000,
                    ..Default::default()
                }) as Box<dyn Any>);
            }
            panic!(
                "unexpected RPC in test_source_stmt_omitted_on_background_rpcs_rollback_and_heartbeat"
            );
        });

        let pd = Arc::new(MockPdClient::new(kv));
        let info = crate::SourceStmtInfo::new(99, "stmt_alias");
        let expected = kvrpcpb::SourceStmt {
            start_ts: 0,
            connection_id: 99,
            stmt_id: 0,
            session_alias: "stmt_alias".to_owned(),
        };

        let opt_opts = TransactionOptions::new_optimistic()
            .source_stmt(Some(info.clone()))
            .heartbeat_option(HeartbeatOption::NoHeartbeat)
            .drop_check(super::CheckLevel::None);

        // 1. Background resolve_in_background after a committed lock omits SourceStmt,
        //    while foreground Get + CheckTxnStatus carry it.
        let mut read_txn = Transaction::new(
            Timestamp::from_version(10),
            Arc::clone(&pd),
            opt_opts.clone(),
            Keyspace::Disable,
        );
        assert_eq!(read_txn.get(vec![1]).await.unwrap(), Some(b"ok".to_vec()));
        for _ in 0..100 {
            if bg_resolve_calls.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(bg_resolve_calls.load(Ordering::SeqCst) >= 1);
        for (op, src) in seen.lock().unwrap().iter() {
            match *op {
                "get" | "check_txn_status" => assert_eq!(src.as_ref(), Some(&expected), "{op}"),
                "resolve_lock_bg" => assert_eq!(*src, None, "{op}"),
                other => panic!("unexpected op {other}"),
            }
        }

        // 2. Multi-region commit: primary Commit carries SourceStmt, background secondary Commit omits it.
        seen.lock().unwrap().clear();
        let mut commit_txn = Transaction::new(
            Timestamp::from_version(20),
            Arc::clone(&pd),
            opt_opts.clone(),
            Keyspace::Disable,
        );
        commit_txn.put(vec![1], b"p".to_vec()).await.unwrap();
        commit_txn.put(vec![20], b"s".to_vec()).await.unwrap();
        commit_txn.commit().await.unwrap();
        for _ in 0..100 {
            if secondary_commit_calls.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(secondary_commit_calls.load(Ordering::SeqCst), 1);
        let commit_ops = seen.lock().unwrap().clone();
        assert!(commit_ops
            .iter()
            .any(|(op, src)| *op == "commit_primary" && src.as_ref() == Some(&expected)));
        assert!(commit_ops
            .iter()
            .any(|(op, src)| *op == "commit_secondary" && src.is_none()));

        // 3. Optimistic failed prewrite cleanup (`spawn_cleanup(true)`) omits SourceStmt.
        seen.lock().unwrap().clear();
        fail_prewrite.store(true, Ordering::SeqCst);
        let mut fail_opt = Transaction::new(
            Timestamp::from_version(30),
            Arc::clone(&pd),
            opt_opts,
            Keyspace::Disable,
        );
        fail_opt.put(vec![1], b"p".to_vec()).await.unwrap();
        assert!(fail_opt.commit().await.is_err());
        for _ in 0..100 {
            if batch_rollback_calls.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(batch_rollback_calls.load(Ordering::SeqCst) >= 1);
        for (op, src) in seen.lock().unwrap().iter() {
            if *op == "batch_rollback" {
                assert_eq!(
                    *src, None,
                    "background BatchRollback cleanup must omit SourceStmt"
                );
            }
        }
        fail_prewrite.store(false, Ordering::SeqCst);

        // 4. Pessimistic failed commit cleanup (`spawn_cleanup(false)`) omits SourceStmt.
        seen.lock().unwrap().clear();
        let pess_opts = TransactionOptions::new_pessimistic()
            .try_one_pc()
            .source_stmt(Some(info.clone()))
            .heartbeat_option(HeartbeatOption::NoHeartbeat)
            .drop_check(super::CheckLevel::None);
        let mut fail_pess = Transaction::new(
            Timestamp::from_version(40),
            Arc::clone(&pd),
            pess_opts.clone(),
            Keyspace::Disable,
        );
        fail_pess.lock_keys(vec![vec![1]]).await.unwrap();
        fail_pess.put(vec![1], b"v".to_vec()).await.unwrap();
        fail_pess
            .set_schema_validator(|_| Err(crate::Error::StringError("schema changed".to_owned())));
        assert!(fail_pess.commit().await.is_err());
        for _ in 0..100 {
            if pess_rollback_calls.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(pess_rollback_calls.load(Ordering::SeqCst), 1);
        let pess_ops = seen.lock().unwrap().clone();
        assert!(pess_ops
            .iter()
            .any(|(op, src)| *op == "pessimistic_lock" && src.as_ref() == Some(&expected)));
        assert!(pess_ops
            .iter()
            .any(|(op, src)| *op == "pessimistic_rollback" && src.is_none()));

        // 5. Explicit `Transaction::rollback()` omits SourceStmt (Go `KVTxn.Rollback` uses
        //    `context.Background()`, `txn.go:957`).
        seen.lock().unwrap().clear();
        let before_rb = pess_rollback_calls.load(Ordering::SeqCst);
        let mut rb_txn = Transaction::new(
            Timestamp::from_version(50),
            Arc::clone(&pd),
            pess_opts,
            Keyspace::Disable,
        );
        rb_txn.lock_keys(vec![vec![1]]).await.unwrap();
        rb_txn.rollback().await.unwrap();
        assert_eq!(pess_rollback_calls.load(Ordering::SeqCst), before_rb + 1);
        for (op, src) in seen.lock().unwrap().iter() {
            if *op == "pessimistic_rollback" {
                assert_eq!(
                    *src, None,
                    "explicit Transaction::rollback must omit SourceStmt"
                );
            }
        }

        // 6. Background heartbeat (`TxnHeartBeatRequest`) omits SourceStmt.
        seen.lock().unwrap().clear();
        let hb_opts = TransactionOptions::new_pessimistic()
            .source_stmt(Some(info))
            .heartbeat_option(HeartbeatOption::FixedTime(Duration::from_millis(20)))
            .drop_check(super::CheckLevel::None);
        let mut hb_txn = Transaction::new(
            Timestamp::from_version(60),
            Arc::clone(&pd),
            hb_opts,
            Keyspace::Disable,
        );
        hb_txn.lock_keys(vec![vec![1]]).await.unwrap();
        for _ in 0..100 {
            if heartbeat_calls.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(heartbeat_calls.load(Ordering::SeqCst) >= 1);
        hb_txn.rollback().await.unwrap();
        let hb_ops = seen.lock().unwrap().clone();
        assert!(hb_ops
            .iter()
            .any(|(op, src)| *op == "txn_heartbeat" && src.is_none()));
    }
}
