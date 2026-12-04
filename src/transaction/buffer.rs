// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::btree_map::Entry;
use std::collections::btree_map::Range;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::future::Future;

use crate::proto::kvrpcpb;
use crate::BoundRange;
use crate::Key;
use crate::KvPair;
use crate::Result;
use crate::Value;

use super::transaction::Mutation;

/// A caching layer which buffers reads and writes in a transaction.
pub struct Buffer {
    primary_key: Option<Key>,
    entry_map: BTreeMap<Key, BufferEntry>,
    is_pessimistic: bool,
    cache_reads: bool,
}

impl Buffer {
    // go: client-go art.New L2
    // go: client-go rbt.New L2
    // go: client-go unionstore.newArtDBWithContext L3
    pub fn new(is_pessimistic: bool) -> Buffer {
        Buffer {
            primary_key: None,
            entry_map: BTreeMap::new(),
            is_pessimistic,
            cache_reads: true,
        }
    }

    /// Control whether snapshot reads are cached in the local buffer.
    ///
    /// Disabled for `start_ts == u64::MAX` (`MaxTS`), which always reads the latest committed
    /// state and must not cache stale values across reads (`client-go` `snapshot.go:1132`).
    pub fn with_read_cache(mut self, cache_reads: bool) -> Self {
        self.cache_reads = cache_reads;
        self
    }

    // go: client-go transaction.twoPhaseCommitter.primary L3
    /// Get the primary key of the buffer.
    pub fn get_primary_key(&self) -> Option<Key> {
        self.primary_key.clone()
    }

    /// Set the primary key if it is not set
    pub fn primary_key_or(&mut self, key: &Key) {
        self.primary_key.get_or_insert_with(|| key.clone());
    }

    // go: client-go art.ART.Get L2
    // go: client-go rbt.RBT.Get L2
    // go: client-go unionstore.artDBWithContext.Get L2
    // go: client-go unionstore.artDBWithContext.GetLocal L3
    // go: client-go unionstore.rbtDBWithContext.Get L2
    // go: client-go unionstore.rbtDBWithContext.GetLocal L3
    /// Get a value from the buffer.
    /// If the returned value is None, it means the key doesn't exist in buffer yet.
    pub fn get(&self, key: &Key) -> Option<Value> {
        match self.get_from_mutations(key) {
            MutationValue::Determined(value) => value,
            MutationValue::Undetermined => None,
        }
    }

    /// Get a value from the buffer. If the value is not present, run `f` to get
    /// the value.
    pub async fn get_or_else<F, Fut>(&mut self, key: Key, f: F) -> Result<Option<Value>>
    where
        F: FnOnce(Key) -> Fut,
        Fut: Future<Output = Result<Option<Value>>>,
    {
        match self.get_from_mutations(&key) {
            MutationValue::Determined(value) => Ok(value),
            MutationValue::Undetermined => {
                let value = f(key.clone()).await?;
                self.update_cache(key, value.clone());
                Ok(value)
            }
        }
    }

    // go: client-go unionstore.artDBWithContext.BatchGet L3
    // go: client-go unionstore.rbtDBWithContext.BatchGet L3
    // go: client-go transaction.BufferBatchGetter.BatchGet L2
    /// Get multiple values from the buffer. If any are not present, run `f` to
    /// get the missing values.
    ///
    /// only used for snapshot read (i.e. not for `batch_get_for_update`)
    pub async fn batch_get_or_else<F, Fut>(
        &mut self,
        keys: impl Iterator<Item = Key>,
        f: F,
    ) -> Result<impl Iterator<Item = KvPair>>
    where
        F: FnOnce(Box<dyn Iterator<Item = Key> + Send>) -> Fut,
        Fut: Future<Output = Result<Vec<KvPair>>>,
    {
        let (cached_results, undetermined_keys) = {
            // Partition the keys into those we have buffered and those we have to
            // get from the store.
            let (undetermined_keys, cached_results): (Vec<_>, Vec<_>) = keys
                .map(|key| {
                    let value = self
                        .entry_map
                        .get(&key)
                        .map(BufferEntry::get_value)
                        .unwrap_or(MutationValue::Undetermined);
                    (key, value)
                })
                .partition(|(_, v)| *v == MutationValue::Undetermined);

            let cached_results = cached_results
                .into_iter()
                .filter_map(|(k, v)| v.unwrap().map(|v| KvPair(k, v)));

            let undetermined_keys = undetermined_keys.into_iter().map(|(k, _)| k);
            (cached_results, undetermined_keys)
        };

        let fetched_results = f(Box::new(undetermined_keys)).await?;
        for kvpair in &fetched_results {
            let key = kvpair.0.clone();
            let value = Some(kvpair.1.clone());
            self.update_cache(key, value);
        }

        let results = cached_results.chain(fetched_results);
        Ok(results)
    }

    // go: client-go unionstore.artDBWithContext.IterReverse L3
    // go: client-go unionstore.rbtDBWithContext.IterReverse L3
    /// Run `f` to fetch entries in `range` from TiKV. Combine them with mutations in local buffer. Returns the results.
    pub async fn scan_and_fetch<F, Fut>(
        &mut self,
        range: BoundRange,
        limit: u32,
        update_cache: bool,
        reverse: bool,
        f: F,
    ) -> Result<impl Iterator<Item = KvPair>>
    where
        F: FnOnce(BoundRange, u32) -> Fut,
        Fut: Future<Output = Result<Vec<KvPair>>>,
    {
        // read from local buffer
        let mutation_range = self.entry_map.range(range.clone());

        // fetch from TiKV
        // fetch more entries because some of them may be hidden by buffered
        // deletions or not-exist checks.
        let deleted_count = u32::try_from(
            mutation_range
                .clone()
                .filter(|(_, m)| matches!(m, BufferEntry::Del | BufferEntry::CheckNotExist))
                .count(),
        )
        .unwrap_or(u32::MAX);
        let redundant_limit = limit.saturating_add(deleted_count);

        let mut results = f(range, redundant_limit)
            .await?
            .into_iter()
            .map(|pair| pair.into())
            .collect::<HashMap<Key, Value>>();

        // Override using local data. An inserted value is visible like a put
        // and a not-exist check hides the key like a delete, consistent with
        // point reads (`get_value`) and the scanner's `MutationIterator`;
        // cached reads and locks do not change the visible value.
        for (k, m) in mutation_range {
            match m {
                BufferEntry::Put(v) | BufferEntry::Insert(v) => {
                    results.insert(k.clone(), v.clone());
                }
                BufferEntry::Del | BufferEntry::CheckNotExist => {
                    results.remove(k);
                }
                _ => {}
            }
        }

        // update local buffer
        if update_cache {
            for (k, v) in &results {
                self.update_cache(k.clone(), Some(v.clone()));
            }
        }

        let mut res = results
            .into_iter()
            .map(|(k, v)| KvPair::new(k, v))
            .collect::<Vec<_>>();

        // TODO: use `BTreeMap` instead of `HashMap` to avoid sorting.
        if reverse {
            res.sort_unstable_by(|a, b| b.key().cmp(a.key()));
        } else {
            res.sort_unstable_by(|a, b| a.key().cmp(b.key()));
        }

        Ok(res.into_iter().take(limit as usize))
    }

    // go: client-go art.ART.Iter L2
    // go: client-go rbt.RBT.Iter L2
    // go: client-go unionstore.artDBWithContext.Iter L2
    // go: client-go unionstore.rbtDBWithContext.Iter L2
    /// Iterate over buffered mutations in `range` in key order.
    ///
    /// Cached reads and locks do not change the value visible through a scan,
    /// so they are skipped. The underlying `BTreeMap` range is created once and
    /// then advanced linearly, matching client-go's mem-buffer iterator without
    /// materializing all mutations in an intermediate collection.
    pub(super) fn mutation_iter(&self, range: BoundRange) -> MutationIterator<'_> {
        MutationIterator {
            inner: self.entry_map.range(range),
        }
    }

    /// Lock the given key if necessary.
    pub fn lock(&mut self, key: Key) {
        self.primary_key.get_or_insert_with(|| key.clone());
        let value = self
            .entry_map
            .entry(key)
            // Mutated keys don't need a lock.
            .or_insert(BufferEntry::Locked(None));
        // But values which we have only read, but not written, do.
        if let BufferEntry::Cached(v) = value {
            *value = BufferEntry::Locked(Some(v.take()))
        }
    }

    /// Unlock the given key if locked.
    pub fn unlock(&mut self, key: &Key) {
        if let Some(value) = self.entry_map.get_mut(key) {
            if let BufferEntry::Locked(v) = value {
                if let Some(v) = v {
                    *value = BufferEntry::Cached(v.take());
                } else {
                    self.entry_map.remove(key);
                }
                self.recompute_primary_key();
            }
        }
    }

    /// Whether `key` already holds a lock (or mutation that acquired a pessimistic lock) in this
    /// buffer (`client-go` `MemBuffer.GetFlags(k).HasLocked()`).
    pub(crate) fn is_locked(&self, key: &Key) -> bool {
        self.entry_map
            .get(key)
            .is_some_and(Self::is_primary_eligible)
    }

    /// Keys in this buffer that may hold a lock on TiKV (excluding read-cache and `CheckNotExist`
    /// entries).
    pub(crate) fn locked_keys(&self) -> Vec<Key> {
        self.entry_map
            .iter()
            .filter(|(_, v)| Self::is_primary_eligible(v))
            .map(|(k, _)| k.clone())
            .collect()
    }

    fn is_primary_eligible(entry: &BufferEntry) -> bool {
        !matches!(entry, BufferEntry::Cached(_) | BufferEntry::CheckNotExist)
    }

    fn recompute_primary_key(&mut self) {
        let primary_still_valid = self
            .primary_key
            .as_ref()
            .and_then(|pk| self.entry_map.get(pk))
            .is_some_and(Self::is_primary_eligible);
        if !primary_still_valid {
            self.primary_key = self
                .entry_map
                .iter()
                .find_map(|(k, v)| Self::is_primary_eligible(v).then(|| k.clone()));
        }
    }

    // go: client-go art.ART.Set L3
    // go: client-go rbt.RBT.Set L3
    // go: client-go unionstore.artDBWithContext.Set L2
    // go: client-go unionstore.rbtDBWithContext.Set L2
    /// Put a value into the buffer (does not write through).
    pub fn put(&mut self, key: Key, value: Value) {
        let mut entry = self.entry_map.entry(key.clone());
        match entry {
            Entry::Occupied(ref mut o)
                if matches!(o.get(), BufferEntry::Insert(_))
                    || matches!(o.get(), BufferEntry::CheckNotExist) =>
            {
                o.insert(BufferEntry::Insert(value));
                self.primary_key.get_or_insert_with(|| key.clone());
            }
            _ => self.insert_entry(key, BufferEntry::Put(value)),
        }
    }

    /// Mark a value as Insert mutation into the buffer (does not write through).
    pub fn insert(&mut self, key: Key, value: Value) {
        let mut entry = self.entry_map.entry(key.clone());
        match entry {
            Entry::Occupied(ref mut o) if matches!(o.get(), BufferEntry::Del) => {
                o.insert(BufferEntry::Put(value));
            }
            _ => self.insert_entry(key, BufferEntry::Insert(value)),
        }
    }

    // go: client-go unionstore.artDBWithContext.Delete L2
    // go: client-go unionstore.rbtDBWithContext.Delete L2
    /// Mark a value as deleted.
    pub fn delete(&mut self, key: Key) {
        let is_pessimistic = self.is_pessimistic;
        let mut entry = self.entry_map.entry(key.clone());

        match entry {
            Entry::Occupied(ref mut o)
                if !is_pessimistic
                    && (matches!(o.get(), BufferEntry::Insert(_))
                        || matches!(o.get(), BufferEntry::CheckNotExist)) =>
            {
                o.insert(BufferEntry::CheckNotExist);
                // Re-select primary_key if it pointed at this now-CheckNotExist key
                // (`client-go` `2pc.go:615-621, 770-778`).
                self.recompute_primary_key();
            }
            _ => self.insert_entry(key, BufferEntry::Del),
        }
    }

    pub(crate) fn mutate(&mut self, m: Mutation) {
        match m {
            Mutation::Put(key, value) => self.put(key, value),
            Mutation::Delete(key) => self.delete(key),
        };
    }

    // go: client-go transaction.KVTxn.collectLockedKeys L3
    // go: client-go transaction.twoPhaseCommitter.initKeysAndMutations L3
    /// Converts the buffered mutations to the proto buffer version
    pub fn to_proto_mutations(&self) -> Vec<kvrpcpb::Mutation> {
        self.entry_map
            .iter()
            .filter_map(|(key, mutation)| mutation.to_proto_with_key(key))
            .collect()
    }

    // go: client-go art.ART.Size L2
    // go: client-go rbt.RBT.Size L2
    // go: client-go transaction.KVTxn.Size L2
    pub fn get_write_size(&self) -> usize {
        self.entry_map
            .iter()
            .map(|(k, v)| match v {
                BufferEntry::Put(val) | BufferEntry::Insert(val) => val.len() + k.len(),
                BufferEntry::Del => k.len(),
                _ => 0,
            })
            .sum()
    }

    // go: client-go txnsnapshot.KVSnapshot.getSnapCacheWithoutLock L3
    fn get_from_mutations(&self, key: &Key) -> MutationValue {
        self.entry_map
            .get(key)
            .map(BufferEntry::get_value)
            .unwrap_or(MutationValue::Undetermined)
    }

    // go: client-go txnsnapshot.KVSnapshot.UpdateSnapshotCache L2
    fn update_cache(&mut self, key: Key, value: Option<Value>) {
        if !self.cache_reads {
            return;
        }
        match self.entry_map.get(&key) {
            Some(BufferEntry::Locked(None)) => {
                self.entry_map.insert(key, BufferEntry::Locked(Some(value)));
            }
            None => {
                self.entry_map.insert(key, BufferEntry::Cached(value));
            }
            Some(BufferEntry::Cached(v)) | Some(BufferEntry::Locked(Some(v))) => {
                assert!(&value == v);
            }
            Some(BufferEntry::Put(v)) => assert!(value.as_ref() == Some(v)),
            Some(BufferEntry::Del) => {
                assert!(value.is_none());
            }
            Some(BufferEntry::Insert(v)) => assert!(value.as_ref() == Some(v)),
            Some(BufferEntry::CheckNotExist) => {
                assert!(value.is_none());
            }
        }
    }

    // go: client-go unionstore.artDBWithContext.set L3
    // go: client-go unionstore.rbtDBWithContext.set L3
    fn insert_entry(&mut self, key: impl Into<Key>, entry: BufferEntry) {
        let key = key.into();
        if !matches!(entry, BufferEntry::Cached(_) | BufferEntry::CheckNotExist) {
            self.primary_key.get_or_insert_with(|| key.clone());
        }
        self.entry_map.insert(key, entry);
    }
}

/// A key-ordered iterator over the mutations visible to a transactional scan.
pub(super) struct MutationIterator<'a> {
    inner: Range<'a, Key, BufferEntry>,
}

impl Iterator for MutationIterator<'_> {
    type Item = (Key, Option<Value>);

    // go: client-go art.Iterator.Key L3
    // go: client-go art.Iterator.Next L2
    // go: client-go art.Iterator.Valid L3
    // go: client-go art.Iterator.Value L3
    // go: client-go rbt.RBTIterator.Key L3
    // go: client-go rbt.RBTIterator.Next L2
    // go: client-go rbt.RBTIterator.Valid L3
    // go: client-go rbt.RBTIterator.Value L3
    fn next(&mut self) -> Option<Self::Item> {
        self.inner.find_map(|(key, entry)| match entry {
            BufferEntry::Put(value) | BufferEntry::Insert(value) => {
                Some((key.clone(), Some(value.clone())))
            }
            BufferEntry::Del | BufferEntry::CheckNotExist => Some((key.clone(), None)),
            BufferEntry::Cached(_) | BufferEntry::Locked(_) => None,
        })
    }
}

// The state of a key-value pair in the buffer.
// It includes two kinds of state:
//
// Mutations:
//   - `Put`
//   - `Del`
//   - `Insert`
//   - `CheckNotExist`, a constraint to ensure the key doesn't exist. See https://github.com/pingcap/tidb/pull/14968.
// Cache of read requests:
//   - `Cached`, generated by normal read requests
//   - `ReadLockCached`, generated by lock commands (`lock_keys`, `get_for_update`) and optionally read requests
//
#[derive(Debug, Clone)]
enum BufferEntry {
    // The value has been read from the server. None means there is no entry.
    // Also means the entry isn't locked.
    Cached(Option<Value>),
    // Key is locked.
    //
    // Cached value:
    //   - Outer Option: Whether there is cached value
    //   - Inner Option: Whether the value is empty
    //   - Note: The cache is not what the lock request reads, but what normal read (`get`) requests read.
    //
    // In optimistic transaction:
    //   The key is locked by `lock_keys`.
    //   It means letting the server check for conflicts when committing
    //
    // In pessimistic transaction:
    //   The key is locked by `get_for_update` or `batch_get_for_update`
    Locked(Option<Option<Value>>),
    // Value has been written.
    Put(Value),
    // Value has been deleted.
    Del,
    // Key should be check not exists before.
    Insert(Value),
    // Key should be check not exists before.
    CheckNotExist,
}

impl BufferEntry {
    fn to_proto_with_key(&self, key: &Key) -> Option<kvrpcpb::Mutation> {
        let mut pb = kvrpcpb::Mutation::default();
        match self {
            BufferEntry::Cached(_) => return None,
            BufferEntry::Put(v) => {
                pb.op = kvrpcpb::Op::Put.into();
                pb.value.clone_from(v);
            }
            BufferEntry::Del => pb.op = kvrpcpb::Op::Del.into(),
            BufferEntry::Locked(_) => pb.op = kvrpcpb::Op::Lock.into(),
            BufferEntry::Insert(v) => {
                pb.op = kvrpcpb::Op::Insert.into();
                pb.value.clone_from(v);
            }
            BufferEntry::CheckNotExist => pb.op = kvrpcpb::Op::CheckNotExists.into(),
        };
        pb.key = key.clone().into();
        Some(pb)
    }

    fn get_value(&self) -> MutationValue {
        match self {
            BufferEntry::Cached(value) => MutationValue::Determined(value.clone()),
            BufferEntry::Put(value) => MutationValue::Determined(Some(value.clone())),
            BufferEntry::Del => MutationValue::Determined(None),
            BufferEntry::Locked(None) => MutationValue::Undetermined,
            BufferEntry::Locked(Some(value)) => MutationValue::Determined(value.clone()),
            BufferEntry::Insert(value) => MutationValue::Determined(Some(value.clone())),
            BufferEntry::CheckNotExist => MutationValue::Determined(None),
        }
    }
}

// The state of a value as known by the buffer.
#[derive(Eq, PartialEq, Debug)]
enum MutationValue {
    // The buffer can determine the value.
    Determined(Option<Value>),
    // The buffer cannot determine the value.
    Undetermined,
}

impl MutationValue {
    fn unwrap(self) -> Option<Value> {
        match self {
            MutationValue::Determined(v) => v,
            MutationValue::Undetermined => unreachable!(),
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::executor::block_on;
    use futures::future::ready;

    use super::*;
    use crate::internal_err;

    #[test]
    fn set_and_get_from_buffer() {
        let mut buffer = Buffer::new(false);
        buffer.put(b"key1".to_vec().into(), b"value1".to_vec());
        buffer.put(b"key2".to_vec().into(), b"value2".to_vec());
        assert_eq!(
            block_on(
                buffer.get_or_else(b"key1".to_vec().into(), move |_| ready(Err(internal_err!(
                    ""
                ))))
            )
            .unwrap()
            .unwrap(),
            b"value1".to_vec()
        );

        buffer.delete(b"key2".to_vec().into());
        buffer.put(b"key1".to_vec().into(), b"value".to_vec());
        assert_eq!(
            block_on(buffer.batch_get_or_else(
                vec![b"key2".to_vec().into(), b"key1".to_vec().into()].into_iter(),
                move |_| ready(Ok(vec![])),
            ))
            .unwrap()
            .collect::<Vec<_>>(),
            vec![KvPair(Key::from(b"key1".to_vec()), b"value".to_vec(),),]
        );
    }

    #[test]
    fn insert_and_get_from_buffer() {
        let mut buffer = Buffer::new(false);
        buffer.insert(b"key1".to_vec().into(), b"value1".to_vec());
        buffer.insert(b"key2".to_vec().into(), b"value2".to_vec());
        assert_eq!(
            block_on(
                buffer.get_or_else(b"key1".to_vec().into(), move |_| ready(Err(internal_err!(
                    ""
                ))))
            )
            .unwrap()
            .unwrap(),
            b"value1".to_vec()
        );

        buffer.delete(b"key2".to_vec().into());
        buffer.insert(b"key1".to_vec().into(), b"value".to_vec());
        assert_eq!(
            block_on(buffer.batch_get_or_else(
                vec![b"key2".to_vec().into(), b"key1".to_vec().into()].into_iter(),
                move |_| ready(Ok(vec![])),
            ))
            .unwrap()
            .collect::<Vec<_>>(),
            vec![KvPair(Key::from(b"key1".to_vec()), b"value".to_vec()),]
        );
    }

    #[test]
    fn repeat_reads_are_cached() {
        let k1: Key = b"key1".to_vec().into();
        let k1_ = k1.clone();
        let k2: Key = b"key2".to_vec().into();
        let k2_ = k2.clone();
        let v1: Value = b"value1".to_vec();
        let v1_ = v1.clone();
        let v1__ = v1.clone();
        let v2: Value = b"value2".to_vec();
        let v2_ = v2.clone();

        let mut buffer = Buffer::new(false);
        let r1 = block_on(buffer.get_or_else(k1.clone(), move |_| ready(Ok(Some(v1_)))));
        let r2 = block_on(buffer.get_or_else(k1.clone(), move |_| ready(Err(internal_err!("")))));
        assert_eq!(r1.unwrap().unwrap(), v1);
        assert_eq!(r2.unwrap().unwrap(), v1);

        let mut buffer = Buffer::new(false);
        let r1 = block_on(
            buffer.batch_get_or_else(vec![k1.clone(), k2.clone()].into_iter(), move |_| {
                ready(Ok(vec![(k1_, v1__).into(), (k2_, v2_).into()]))
            }),
        );
        let r2 = block_on(buffer.get_or_else(k2.clone(), move |_| ready(Err(internal_err!("")))));
        let r3 = block_on(
            buffer.batch_get_or_else(vec![k1.clone(), k2.clone()].into_iter(), move |_| {
                ready(Ok(vec![]))
            }),
        );
        assert_eq!(
            r1.unwrap().collect::<Vec<_>>(),
            vec![
                KvPair(k1.clone(), v1.clone()),
                KvPair(k2.clone(), v2.clone())
            ]
        );
        assert_eq!(r2.unwrap().unwrap(), v2);
        assert_eq!(
            r3.unwrap().collect::<Vec<_>>(),
            vec![KvPair(k1, v1), KvPair(k2, v2)]
        );
    }

    #[test]
    fn scan_and_fetch_redundant_limit_does_not_overflow() {
        let mut buffer = Buffer::new(false);
        buffer.delete(b"key1".to_vec().into());

        let range: BoundRange = (..).into();
        let res =
            block_on(
                buffer.scan_and_fetch(range, u32::MAX, false, false, |_, redundant_limit| {
                    assert_eq!(redundant_limit, u32::MAX);
                    ready(Ok(Vec::<KvPair>::new()))
                }),
            )
            .unwrap()
            .collect::<Vec<_>>();

        assert!(res.is_empty());
    }

    #[test]
    fn scan_and_fetch_overlays_insert_and_check_not_exist() {
        let mut buffer = Buffer::new(false);
        // An inserted value is visible like a put: it overrides an existing
        // TiKV value and adds an absent one.
        buffer.insert(b"key1".to_vec().into(), b"inserted1".to_vec());
        buffer.insert(b"key2".to_vec().into(), b"inserted2".to_vec());
        // Insert + Delete = CheckNotExist, which hides the key like a delete.
        buffer.insert(b"key3".to_vec().into(), b"inserted3".to_vec());
        buffer.delete(b"key3".to_vec().into());

        // The single hidden key raises the fetch limit by one.
        let res = block_on(
            buffer.scan_and_fetch((..).into(), 10, false, false, |_, limit| {
                assert_eq!(limit, 11);
                ready(Ok(vec![
                    KvPair::new(b"key1".to_vec(), b"tikv1".to_vec()),
                    KvPair::new(b"key3".to_vec(), b"tikv3".to_vec()),
                    KvPair::new(b"key4".to_vec(), b"tikv4".to_vec()),
                ]))
            }),
        )
        .unwrap()
        .collect::<Vec<_>>();

        assert_eq!(
            res,
            vec![
                KvPair::new(b"key1".to_vec(), b"inserted1".to_vec()),
                KvPair::new(b"key2".to_vec(), b"inserted2".to_vec()),
                KvPair::new(b"key4".to_vec(), b"tikv4".to_vec()),
            ]
        );
    }

    // Check that multiple writes to the same key combine in the correct way.
    #[test]
    fn state_machine() {
        let mut buffer = Buffer::new(false);

        macro_rules! assert_entry {
            ($key: ident, $p: pat) => {
                assert!(matches!(buffer.entry_map.get(&$key), Some(&$p),))
            };
        }

        macro_rules! assert_entry_none {
            ($key: ident) => {
                assert!(buffer.entry_map.get(&$key).is_none())
            };
        }

        // Insert + Delete = CheckNotExists
        let key: Key = b"key1".to_vec().into();
        buffer.insert(key.clone(), b"value1".to_vec());
        buffer.delete(key.clone());
        assert_entry!(key, BufferEntry::CheckNotExist);

        // CheckNotExists + Delete = CheckNotExists
        buffer.delete(key.clone());
        assert_entry!(key, BufferEntry::CheckNotExist);

        // CheckNotExists + Put = Insert
        buffer.put(key.clone(), b"value2".to_vec());
        assert_entry!(key, BufferEntry::Insert(_));

        // Insert + Put = Insert
        let key: Key = b"key2".to_vec().into();
        buffer.insert(key.clone(), b"value1".to_vec());
        buffer.put(key.clone(), b"value2".to_vec());
        assert_entry!(key, BufferEntry::Insert(_));

        // Delete + Insert = Put
        let key: Key = b"key3".to_vec().into();
        buffer.delete(key.clone());
        buffer.insert(key.clone(), b"value1".to_vec());
        assert_entry!(key, BufferEntry::Put(_));

        // Lock + Unlock = None
        let key: Key = b"key4".to_vec().into();
        buffer.lock(key.clone());
        buffer.unlock(&key);
        assert_entry_none!(key);

        // Cached + Lock + Unlock = Cached
        let key: Key = b"key5".to_vec().into();
        let val: Value = b"value5".to_vec();
        let val_ = val.clone();
        let r = block_on(buffer.get_or_else(key.clone(), move |_| ready(Ok(Some(val_)))));
        assert_eq!(r.unwrap().unwrap(), val);
        buffer.lock(key.clone());
        buffer.unlock(&key);
        assert_entry!(key, BufferEntry::Cached(Some(_)));
        assert_eq!(
            block_on(buffer.get_or_else(key, move |_| ready(Err(internal_err!("")))))
                .unwrap()
                .unwrap(),
            val
        );
    }

    #[test]
    fn max_ts_read_cache_disabled_refetches_without_panicking() {
        let mut buffer = Buffer::new(false).with_read_cache(false);
        let key: Key = b"k1".to_vec().into();

        // Consecutive get_or_else calls see updated values and never panic on mismatch.
        let v1 =
            block_on(buffer.get_or_else(key.clone(), |_| ready(Ok(Some(b"v1".to_vec()))))).unwrap();
        assert_eq!(v1, Some(b"v1".to_vec()));
        let v2 =
            block_on(buffer.get_or_else(key.clone(), |_| ready(Ok(Some(b"v2".to_vec()))))).unwrap();
        assert_eq!(v2, Some(b"v2".to_vec()));

        // Consecutive batch_get_or_else calls re-fetch and see updated values.
        let b1: Vec<KvPair> =
            block_on(buffer.batch_get_or_else(std::iter::once(key.clone()), |_| {
                ready(Ok(vec![KvPair(b"k1".to_vec().into(), b"v3".to_vec())]))
            }))
            .unwrap()
            .collect();
        assert_eq!(b1, vec![KvPair(b"k1".to_vec().into(), b"v3".to_vec())]);
        let b2: Vec<KvPair> =
            block_on(buffer.batch_get_or_else(std::iter::once(key.clone()), |_| {
                ready(Ok(vec![KvPair(b"k1".to_vec().into(), b"v4".to_vec())]))
            }))
            .unwrap()
            .collect();
        assert_eq!(b2, vec![KvPair(b"k1".to_vec().into(), b"v4".to_vec())]);

        // scan_and_fetch with update_cache=true also does not cache or panic when values change.
        let s1: Vec<KvPair> =
            block_on(buffer.scan_and_fetch((..).into(), 10, true, false, |_, _| {
                ready(Ok(vec![KvPair(b"k1".to_vec().into(), b"v5".to_vec())]))
            }))
            .unwrap()
            .collect();
        assert_eq!(s1, vec![KvPair(b"k1".to_vec().into(), b"v5".to_vec())]);
        let s2: Vec<KvPair> =
            block_on(buffer.scan_and_fetch((..).into(), 10, true, false, |_, _| {
                ready(Ok(vec![KvPair(b"k1".to_vec().into(), b"v6".to_vec())]))
            }))
            .unwrap()
            .collect();
        assert_eq!(s2, vec![KvPair(b"k1".to_vec().into(), b"v6".to_vec())]);
    }

    #[test]
    fn primary_key_recomputed_on_check_not_exist_and_unlock() {
        let k1: Key = b"k1".to_vec().into();
        let k2: Key = b"k2".to_vec().into();
        let k_cached: Key = b"k0".to_vec().into();

        // Optimistic: insert(k1) -> delete(k1) clears primary_key (`CheckNotExist` is ineligible).
        let mut buf = Buffer::new(false);
        buf.insert(k1.clone(), b"v1".to_vec());
        assert_eq!(buf.get_primary_key(), Some(k1.clone()));
        buf.delete(k1.clone());
        assert_eq!(buf.get_primary_key(), None);
        assert!(buf.locked_keys().is_empty());
        assert!(!buf.is_locked(&k1));

        // CheckNotExist -> put(k1) restores primary_key.
        buf.put(k1.clone(), b"v1_new".to_vec());
        assert_eq!(buf.get_primary_key(), Some(k1.clone()));
        assert!(buf.is_locked(&k1));
        assert_eq!(buf.locked_keys(), vec![k1.clone()]);

        // insert(k1) + put(k2) + delete(k1) re-selects k2 as primary_key and excludes k1 from locked_keys.
        let mut buf2 = Buffer::new(false);
        let _ = block_on(buf2.get_or_else(k_cached.clone(), |_| ready(Ok(Some(b"vc".to_vec())))));
        buf2.insert(k1.clone(), b"v1".to_vec());
        buf2.put(k2.clone(), b"v2".to_vec());
        assert_eq!(buf2.get_primary_key(), Some(k1.clone()));
        buf2.delete(k1.clone());
        assert_eq!(buf2.get_primary_key(), Some(k2.clone()));
        assert_eq!(buf2.locked_keys(), vec![k2.clone()]);

        // Pessimistic: unlock sole key clears primary_key; unlock primary with remaining locked key re-selects.
        let mut pbuf = Buffer::new(true);
        pbuf.lock(k1.clone());
        assert_eq!(pbuf.get_primary_key(), Some(k1.clone()));
        assert!(pbuf.is_locked(&k1));
        pbuf.unlock(&k1);
        assert_eq!(pbuf.get_primary_key(), None);
        assert!(!pbuf.is_locked(&k1));

        pbuf.lock(k1.clone());
        pbuf.lock(k2.clone());
        assert_eq!(pbuf.get_primary_key(), Some(k1.clone()));
        pbuf.unlock(&k1);
        assert_eq!(pbuf.get_primary_key(), Some(k2.clone()));
        assert_eq!(pbuf.locked_keys(), vec![k2]);
    }
}
