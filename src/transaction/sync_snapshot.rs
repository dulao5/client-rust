use crate::transaction::sync_client::safe_block_on;
use crate::{BoundRange, Key, KvPair, ReplicaRead, Result, Snapshot, Value};
use std::sync::Arc;

/// A synchronous read-only snapshot.
///
/// This is a wrapper around the async [`Snapshot`] that provides blocking methods.
/// All operations block the current thread until completed.
pub struct SyncSnapshot {
    inner: Snapshot,
    runtime: Arc<tokio::runtime::Runtime>,
}

impl SyncSnapshot {
    pub(crate) fn new(inner: Snapshot, runtime: Arc<tokio::runtime::Runtime>) -> Self {
        Self { inner, runtime }
    }

    /// Get the value associated with the given key.
    pub fn get(&mut self, key: impl Into<Key>) -> Result<Option<Value>> {
        safe_block_on(&self.runtime, self.inner.get(key))
    }

    /// Check whether the key exists.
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

    /// Scan a range, return at most `limit` key-value pairs that lie in the range.
    pub fn scan(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = KvPair>> {
        safe_block_on(&self.runtime, self.inner.scan(range, limit))
    }

    /// Scan a range, return at most `limit` keys that lie in the range.
    pub fn scan_keys(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = Key>> {
        safe_block_on(&self.runtime, self.inner.scan_keys(range, limit))
    }

    /// Similar to scan, but in the reverse direction.
    pub fn scan_reverse(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = KvPair>> {
        safe_block_on(&self.runtime, self.inner.scan_reverse(range, limit))
    }

    /// Similar to scan_keys, but in the reverse direction.
    pub fn scan_keys_reverse(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = Key>> {
        safe_block_on(&self.runtime, self.inner.scan_keys_reverse(range, limit))
    }

    /// Set the replica-read routing policy for subsequent read operations on this snapshot.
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
    fn sync_snapshot_exposes_replica_read_accessors() {
        let _: fn(&mut SyncSnapshot, ReplicaRead) = SyncSnapshot::set_replica_read;
        let _: fn(&SyncSnapshot) -> &ReplicaRead = SyncSnapshot::replica_read;
    }
}
