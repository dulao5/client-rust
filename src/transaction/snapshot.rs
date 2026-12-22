// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use derive_new::new;
use log::{debug, trace};

use crate::BoundRange;
use crate::KVScanner;
use crate::Key;
use crate::KvPair;
use crate::ReplicaRead;
use crate::Result;
use crate::ScanOptions;
use crate::Scanner;
use crate::Transaction;
use crate::Value;

/// A read-only transaction which reads at the given timestamp.
///
/// It behaves as if the snapshot was taken at the given timestamp,
/// i.e. it can read operations happened before the timestamp,
/// but ignores operations after the timestamp.
///
/// See the [Transaction](struct@crate::Transaction) docs for more information on the methods.
#[derive(new)]
pub struct Snapshot {
    transaction: Transaction,
}

impl Snapshot {
    // go: client-go txnsnapshot.KVSnapshot.Get L2
    /// Get the value associated with the given key.
    pub async fn get(&mut self, key: impl Into<Key>) -> Result<Option<Value>> {
        trace!("invoking get request on snapshot");
        self.transaction.get(key).await
    }

    /// Check whether the key exists.
    pub async fn key_exists(&mut self, key: impl Into<Key>) -> Result<bool> {
        debug!("invoking key_exists request on snapshot");
        self.transaction.key_exists(key).await
    }

    // go: client-go txnsnapshot.KVSnapshot.BatchGet L2
    /// Get the values associated with the given keys.
    pub async fn batch_get(
        &mut self,
        keys: impl IntoIterator<Item = impl Into<Key>>,
    ) -> Result<impl Iterator<Item = KvPair>> {
        debug!("invoking batch_get request on snapshot");
        self.transaction.batch_get(keys).await
    }

    /// Scan a range, return at most `limit` key-value pairs that lying in the range.
    pub async fn scan(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = KvPair>> {
        debug!("invoking scan request on snapshot");
        self.transaction.scan(range, limit).await
    }

    // go: client-go txnsnapshot.KVSnapshot.Iter L2
    /// Scan a range incrementally, buffering at most one batch of pairs in memory.
    ///
    /// Equivalent of client-go's `KVSnapshot.Iter(start, end)`; see
    /// [`Transaction::scanner`].
    pub async fn scanner(&mut self, range: impl Into<BoundRange>) -> Result<Scanner<'_>> {
        debug!("creating scanner on snapshot");
        self.transaction.scanner(range).await
    }

    // go: client-go txnsnapshot.KVSnapshot.IterReverse L2
    /// Create an owned streaming forward/reverse scanner over `range` with `options`.
    ///
    /// Consumes this [`Snapshot`] and shares its lock hints without holding any borrow lifetime.
    /// Construction performs no network RPCs; the first page is fetched when stepping the scanner.
    ///
    /// Owned scanners snapshot the underlying transaction's status at creation and are intended for
    /// read-only snapshots (an owned scanner created from an active writable transaction would not
    /// automatically reject reads after the parent commits or rolls back).
    pub fn into_scanner(self, range: impl Into<BoundRange>, options: ScanOptions) -> KVScanner {
        debug!("creating owned scanner from snapshot");
        self.transaction.owned_scanner(range.into(), options)
    }

    /// Create an owned streaming forward/reverse scanner over `range` without consuming or
    /// borrowing this [`Snapshot`].
    ///
    /// The returned [`KVScanner`] shares this snapshot's timestamp, options, and lock hints via
    /// `Arc` so callers keeping [`Snapshot`] behind an async mutex can release the lock before
    /// driving network RPCs.
    ///
    /// Owned scanners snapshot the underlying transaction's status at creation and are intended for
    /// read-only snapshots (an owned scanner created from an active writable transaction would not
    /// automatically reject reads after the parent commits or rolls back).
    pub fn scanner_with_options(
        &self,
        range: impl Into<BoundRange>,
        options: ScanOptions,
    ) -> KVScanner {
        debug!("creating owned scanner sharing snapshot state");
        self.transaction.owned_scanner(range.into(), options)
    }

    /// Scan a range, return at most `limit` keys that lying in the range.
    pub async fn scan_keys(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = Key>> {
        debug!("invoking scan_keys request on snapshot");
        self.transaction.scan_keys(range, limit).await
    }

    /// Similar to scan, but in the reverse direction.
    pub async fn scan_reverse(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = KvPair>> {
        debug!("invoking scan_reverse request on snapshot");
        self.transaction.scan_reverse(range, limit).await
    }

    /// Similar to scan_keys, but in the reverse direction.
    pub async fn scan_keys_reverse(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = Key>> {
        debug!("invoking scan_keys_reverse request on snapshot");
        self.transaction.scan_keys_reverse(range, limit).await
    }

    // go: client-go txnsnapshot.KVSnapshot.SetReplicaRead L2
    /// Set the replica-read routing policy for subsequent read operations on this snapshot.
    ///
    /// Mirrors client-go `KVSnapshot.SetReplicaRead` (`txnsnapshot/snapshot.go:977-981`).
    pub fn set_replica_read(&mut self, replica_read: ReplicaRead) {
        self.transaction.set_replica_read(replica_read);
    }

    /// Return the currently configured replica-read routing policy.
    pub fn replica_read(&self) -> &ReplicaRead {
        self.transaction.replica_read()
    }

    // go: client-go txnsnapshot.KVSnapshot.SetIsStalenessReadOnly L2
    /// Send subsequent `get` and `batch_get` reads as stale reads (see
    /// [`TransactionOptions::stale_read`](crate::TransactionOptions::stale_read)).
    pub fn set_stale_read(&mut self, stale_read: bool) {
        self.transaction.set_stale_read(stale_read);
    }

    /// Whether `get` and `batch_get` are sent as stale reads.
    pub fn is_stale_read(&self) -> bool {
        self.transaction.is_stale_read()
    }

    // go: client-go txnsnapshot.KVSnapshot.SetRuntimeStats L2
    /// Attach or clear an opt-in per-snapshot [`SnapshotRuntimeStats`](crate::SnapshotRuntimeStats)
    /// sink for subsequent `get` and `batch_get` operations (`client-go`
    /// `KVSnapshot.SetRuntimeStats`, `txnkv/txnsnapshot/snapshot.go:938-946`).
    pub fn set_runtime_stats(&mut self, stats: Option<Arc<crate::SnapshotRuntimeStats>>) {
        self.transaction.set_runtime_stats(stats);
    }

    /// Return the currently attached [`SnapshotRuntimeStats`](crate::SnapshotRuntimeStats), if any.
    pub fn runtime_stats(&self) -> Option<&Arc<crate::SnapshotRuntimeStats>> {
        self.transaction.runtime_stats()
    }

    /// Attach or clear an opt-in per-attempt [`RpcTargetObserver`](crate::RpcTargetObserver)
    /// invoked with the target TiKV store address immediately before each KV or coprocessor RPC
    /// attempt.
    pub fn set_rpc_target_observer(&mut self, observer: Option<crate::RpcTargetObserver>) {
        self.transaction.set_rpc_target_observer(observer);
    }

    /// Return the currently attached [`RpcTargetObserver`](crate::RpcTargetObserver), if any.
    pub fn rpc_target_observer(&self) -> Option<&crate::RpcTargetObserver> {
        self.transaction.rpc_target_observer()
    }

    /// Attach or clear an opt-in per-attempt [`RpcTraceObserver`](crate::RpcTraceObserver)
    /// invoked with [`RpcTraceEvent`](crate::RpcTraceEvent) after each KV or coprocessor RPC
    /// attempt completes.
    pub fn set_rpc_trace_observer(&mut self, observer: Option<crate::RpcTraceObserver>) {
        self.transaction.set_rpc_trace_observer(observer);
    }

    /// Return the currently attached [`RpcTraceObserver`](crate::RpcTraceObserver), if any.
    pub fn rpc_trace_observer(&self) -> Option<&crate::RpcTraceObserver> {
        self.transaction.rpc_trace_observer()
    }

    /// Attach or clear optional [`SourceStmtInfo`](crate::SourceStmtInfo) injected into
    /// `kvrpcpb::Context.source_stmt.{connection_id, session_alias}` on outbound TiKV RPCs.
    pub fn set_source_stmt(&mut self, info: Option<crate::SourceStmtInfo>) {
        self.transaction.set_source_stmt(info);
    }

    /// Return the currently attached [`SourceStmtInfo`](crate::SourceStmtInfo), if any.
    pub fn source_stmt(&self) -> Option<&crate::SourceStmtInfo> {
        self.transaction.source_stmt()
    }

    /// A [`CopSender`](crate::CopSender) reading at the snapshot's timestamp, inheriting its
    /// configured [`ReplicaRead`] policy: one coprocessor RPC per region with
    /// client-go `SendReqCtx` semantics, for callers that build and schedule the tasks
    /// themselves.
    pub fn cop_sender(&self) -> Result<crate::CopSender> {
        self.transaction.cop_sender()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_exposes_replica_read_accessors() {
        let _: fn(&mut Snapshot, ReplicaRead) = Snapshot::set_replica_read;
        let _: fn(&Snapshot) -> &ReplicaRead = Snapshot::replica_read;
    }
}
