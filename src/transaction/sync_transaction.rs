use crate::transaction::sync_client::safe_block_on;
use crate::{
    transaction::Mutation, BoundRange, Key, KvPair, ReplicaRead, Result, Timestamp, Transaction,
    Value,
};
use std::sync::Arc;

/// A synchronous transaction.
///
/// This is a wrapper around the async [`Transaction`] that provides blocking methods.
/// All operations block the current thread until completed.
pub struct SyncTransaction {
    inner: Transaction,
    runtime: Arc<tokio::runtime::Runtime>,
}

impl SyncTransaction {
    pub(crate) fn new(inner: Transaction, runtime: Arc<tokio::runtime::Runtime>) -> Self {
        Self { inner, runtime }
    }

    /// Get the value associated with the given key.
    pub fn get(&mut self, key: impl Into<Key>) -> Result<Option<Value>> {
        safe_block_on(&self.runtime, self.inner.get(key))
    }

    /// Get the value associated with the given key, and lock the key.
    pub fn get_for_update(&mut self, key: impl Into<Key>) -> Result<Option<Value>> {
        safe_block_on(&self.runtime, self.inner.get_for_update(key))
    }

    /// Check if the given key exists.
    pub fn key_exists(&mut self, key: impl Into<Key>) -> Result<bool> {
        safe_block_on(&self.runtime, self.inner.key_exists(key))
    }

    /// Get the values associated with the given keys.
    pub fn batch_get(
        &mut self,
        keys: impl IntoIterator<Item = impl Into<Key>>,
    ) -> Result<impl Iterator<Item = KvPair>> {
        safe_block_on(&self.runtime, self.inner.batch_get(keys))
    }

    /// Get the values associated with the given keys, and lock the keys.
    pub fn batch_get_for_update(
        &mut self,
        keys: impl IntoIterator<Item = impl Into<Key>>,
    ) -> Result<Vec<KvPair>> {
        safe_block_on(&self.runtime, self.inner.batch_get_for_update(keys))
    }

    /// Scan a range and return the key-value pairs.
    pub fn scan(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = KvPair>> {
        safe_block_on(&self.runtime, self.inner.scan(range, limit))
    }

    /// Scan a range and return only the keys.
    pub fn scan_keys(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = Key>> {
        safe_block_on(&self.runtime, self.inner.scan_keys(range, limit))
    }

    /// Scan a range in reverse order.
    pub fn scan_reverse(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = KvPair>> {
        safe_block_on(&self.runtime, self.inner.scan_reverse(range, limit))
    }

    /// Scan keys in a range in reverse order.
    pub fn scan_keys_reverse(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = Key>> {
        safe_block_on(&self.runtime, self.inner.scan_keys_reverse(range, limit))
    }

    /// Set the value associated with the given key.
    pub fn put(&mut self, key: impl Into<Key>, value: impl Into<Value>) -> Result<()> {
        safe_block_on(&self.runtime, self.inner.put(key, value))
    }

    /// Insert the key-value pair. Returns an error if the key already exists.
    pub fn insert(&mut self, key: impl Into<Key>, value: impl Into<Value>) -> Result<()> {
        safe_block_on(&self.runtime, self.inner.insert(key, value))
    }

    /// Delete the given key.
    pub fn delete(&mut self, key: impl Into<Key>) -> Result<()> {
        safe_block_on(&self.runtime, self.inner.delete(key))
    }

    /// Apply multiple mutations atomically.
    pub fn batch_mutate(&mut self, mutations: impl IntoIterator<Item = Mutation>) -> Result<()> {
        safe_block_on(&self.runtime, self.inner.batch_mutate(mutations))
    }

    /// Lock the given keys without associating any values.
    pub fn lock_keys(&mut self, keys: impl IntoIterator<Item = impl Into<Key>>) -> Result<()> {
        safe_block_on(&self.runtime, self.inner.lock_keys(keys))
    }

    /// Commit the transaction.
    pub fn commit(&mut self) -> Result<Option<Timestamp>> {
        safe_block_on(&self.runtime, self.inner.commit())
    }

    /// Rollback the transaction.
    pub fn rollback(&mut self) -> Result<()> {
        safe_block_on(&self.runtime, self.inner.rollback())
    }

    /// Send a heart beat message to keep the transaction alive.
    pub fn send_heart_beat(&mut self) -> Result<u64> {
        safe_block_on(&self.runtime, self.inner.send_heart_beat())
    }

    /// Set the replica-read routing policy for subsequent read operations on this transaction.
    pub fn set_replica_read(&mut self, replica_read: ReplicaRead) {
        self.inner.set_replica_read(replica_read);
    }

    /// Return the currently configured replica-read routing policy.
    pub fn replica_read(&self) -> &ReplicaRead {
        self.inner.replica_read()
    }

    /// Attach or clear an opt-in per-snapshot [`SnapshotRuntimeStats`](crate::SnapshotRuntimeStats)
    /// sink for subsequent `get` and `batch_get` operations.
    pub fn set_runtime_stats(
        &mut self,
        stats: Option<std::sync::Arc<crate::SnapshotRuntimeStats>>,
    ) {
        self.inner.set_runtime_stats(stats);
    }

    /// Return the currently attached [`SnapshotRuntimeStats`](crate::SnapshotRuntimeStats), if any.
    pub fn runtime_stats(&self) -> Option<&std::sync::Arc<crate::SnapshotRuntimeStats>> {
        self.inner.runtime_stats()
    }

    /// Attach or clear an opt-in per-attempt [`RpcTargetObserver`](crate::RpcTargetObserver).
    pub fn set_rpc_target_observer(&mut self, observer: Option<crate::RpcTargetObserver>) {
        self.inner.set_rpc_target_observer(observer);
    }

    /// Return the currently attached [`RpcTargetObserver`](crate::RpcTargetObserver), if any.
    pub fn rpc_target_observer(&self) -> Option<&crate::RpcTargetObserver> {
        self.inner.rpc_target_observer()
    }

    /// Attach or clear an opt-in per-attempt [`RpcTraceObserver`](crate::RpcTraceObserver).
    pub fn set_rpc_trace_observer(&mut self, observer: Option<crate::RpcTraceObserver>) {
        self.inner.set_rpc_trace_observer(observer);
    }

    /// Return the currently attached [`RpcTraceObserver`](crate::RpcTraceObserver), if any.
    pub fn rpc_trace_observer(&self) -> Option<&crate::RpcTraceObserver> {
        self.inner.rpc_trace_observer()
    }

    /// Attach or clear optional [`SourceStmtInfo`](crate::SourceStmtInfo) injected into
    /// `kvrpcpb::Context.source_stmt.{connection_id, session_alias}` on outbound TiKV RPCs.
    pub fn set_source_stmt(&mut self, info: Option<crate::SourceStmtInfo>) {
        self.inner.set_source_stmt(info);
    }

    /// Return the currently attached [`SourceStmtInfo`](crate::SourceStmtInfo), if any.
    pub fn source_stmt(&self) -> Option<&crate::SourceStmtInfo> {
        self.inner.source_stmt()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sync_transaction_exposes_replica_read_accessors() {
        let _: fn(&mut SyncTransaction, ReplicaRead) = SyncTransaction::set_replica_read;
        let _: fn(&SyncTransaction) -> &ReplicaRead = SyncTransaction::replica_read;
    }
}
