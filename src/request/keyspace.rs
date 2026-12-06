// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::ops::{Bound, Range};

use serde_derive::{Deserialize, Serialize};

use crate::internal_err;
use crate::proto::{coprocessor, errorpb, kvrpcpb};
use crate::transaction::Mutation;
use crate::{BoundRange, Error, Key, KvPair, Result};

pub const RAW_KEY_PREFIX: u8 = b'r';
pub const TXN_KEY_PREFIX: u8 = b'x';
pub const KEYSPACE_PREFIX_LEN: usize = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Keyspace {
    // go: client-go apicodec.codecV1.GetKeyspaceID L3
    Disable,
    // go: client-go apicodec.codecV2.GetKeyspaceID L2
    Enable {
        keyspace_id: u32,
    },
    /// Use API V2 without adding or removing the API V2 keyspace/key-mode prefix.
    ///
    /// This mode is intended for **server-side embedding** use cases (e.g. embedding this client in
    /// `tikv-server`) where keys are already in API V2 "logical key bytes" form and must be passed
    /// through unchanged.
    ApiV2NoPrefix,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum KeyMode {
    Raw,
    Txn,
}

impl Keyspace {
    // go: client-go apicodec.codecV1.GetAPIVersion L2
    // go: client-go apicodec.codecV2.GetAPIVersion L2
    pub fn api_version(&self) -> kvrpcpb::ApiVersion {
        match self {
            Keyspace::Disable => kvrpcpb::ApiVersion::V1,
            Keyspace::Enable { .. } => kvrpcpb::ApiVersion::V2,
            Keyspace::ApiV2NoPrefix => kvrpcpb::ApiVersion::V2,
        }
    }
}

pub trait EncodeKeyspace {
    fn encode_keyspace(self, keyspace: Keyspace, key_mode: KeyMode) -> Self;
}

pub trait TruncateKeyspace {
    fn truncate_keyspace(self, keyspace: Keyspace) -> Self;
}

impl EncodeKeyspace for Key {
    // go: client-go apicodec.codecV1.EncodeKey L2
    // go: client-go apicodec.codecV2.EncodeKey L2
    fn encode_keyspace(mut self, keyspace: Keyspace, key_mode: KeyMode) -> Self {
        let Keyspace::Enable { keyspace_id } = keyspace else {
            return self;
        };
        let prefix = keyspace_prefix(keyspace_id, key_mode);

        prepend_bytes(&mut self.0, &prefix);

        self
    }
}

impl EncodeKeyspace for KvPair {
    // go: client-go apicodec.codecV2.encodeParis L2
    fn encode_keyspace(mut self, keyspace: Keyspace, key_mode: KeyMode) -> Self {
        self.0 = self.0.encode_keyspace(keyspace, key_mode);
        self
    }
}

impl EncodeKeyspace for BoundRange {
    // go: client-go apicodec.codecV1.EncodeRange L2
    // go: client-go apicodec.codecV2.encodeRange L2
    fn encode_keyspace(mut self, keyspace: Keyspace, key_mode: KeyMode) -> Self {
        self.from = match self.from {
            Bound::Included(key) => Bound::Included(key.encode_keyspace(keyspace, key_mode)),
            Bound::Excluded(key) => Bound::Excluded(key.encode_keyspace(keyspace, key_mode)),
            Bound::Unbounded => Bound::Included(Key::EMPTY.encode_keyspace(keyspace, key_mode)),
        };

        self.to = match self.to {
            Bound::Included(key) if !key.is_empty() => {
                Bound::Included(key.encode_keyspace(keyspace, key_mode))
            }
            Bound::Excluded(key) if !key.is_empty() => {
                Bound::Excluded(key.encode_keyspace(keyspace, key_mode))
            }
            _ => match keyspace {
                Keyspace::Enable { keyspace_id } => Bound::Excluded(Key::from(
                    keyspace_end_prefix(keyspace_id, key_mode).to_vec(),
                )),
                _ => Bound::Excluded(Key::EMPTY),
            },
        };
        self
    }
}

impl EncodeKeyspace for Mutation {
    // go: client-go apicodec.codecV2.encodeMutations L2
    fn encode_keyspace(self, keyspace: Keyspace, key_mode: KeyMode) -> Self {
        match self {
            Mutation::Put(key, val) => Mutation::Put(key.encode_keyspace(keyspace, key_mode), val),
            Mutation::Delete(key) => Mutation::Delete(key.encode_keyspace(keyspace, key_mode)),
        }
    }
}

impl TruncateKeyspace for Key {
    // go: client-go apicodec.codecV1.DecodeKey L2
    // go: client-go apicodec.codecV2.DecodeKey L3
    fn truncate_keyspace(mut self, keyspace: Keyspace) -> Self {
        if !matches!(keyspace, Keyspace::Enable { .. }) {
            return self;
        }

        pretruncate_bytes::<KEYSPACE_PREFIX_LEN>(&mut self.0);

        self
    }
}

impl TruncateKeyspace for KvPair {
    fn truncate_keyspace(mut self, keyspace: Keyspace) -> Self {
        self.0 = self.0.truncate_keyspace(keyspace);
        self
    }
}

impl TruncateKeyspace for Range<Key> {
    // go: client-go apicodec.codecV1.DecodeRange L3
    // go: client-go apicodec.codecV2.DecodeRange L3
    fn truncate_keyspace(mut self, keyspace: Keyspace) -> Self {
        self.start = self.start.truncate_keyspace(keyspace);
        self.end = self.end.truncate_keyspace(keyspace);
        self
    }
}

impl TruncateKeyspace for Vec<Range<Key>> {
    fn truncate_keyspace(mut self, keyspace: Keyspace) -> Self {
        if !matches!(keyspace, Keyspace::Enable { .. }) {
            return self;
        }
        for range in &mut self {
            take_mut::take(range, |range| range.truncate_keyspace(keyspace));
        }
        self
    }
}

impl TruncateKeyspace for Vec<KvPair> {
    // go: client-go apicodec.codecV2.decodePairs L3
    fn truncate_keyspace(mut self, keyspace: Keyspace) -> Self {
        if !matches!(keyspace, Keyspace::Enable { .. }) {
            return self;
        }
        for pair in &mut self {
            take_mut::take(pair, |pair| pair.truncate_keyspace(keyspace));
        }
        self
    }
}

/// Is this key field UNSET, as opposed to carrying the empty logical key?
///
/// An encoded key always carries its 4-byte keyspace prefix, so on the wire an empty
/// byte string means "not set" — never "the empty logical key", which encodes to the
/// bare prefix. Guarding on this keeps the codecs off `pretruncate_bytes`' length
/// assertion for fields a shared-lock wrapper leaves unset, and mirrors client-go's
/// `codecV2.DecodeKey`, which returns early on a zero-length key.
fn is_unset_key(key: &[u8]) -> bool {
    key.is_empty()
}

impl TruncateKeyspace for Vec<crate::proto::kvrpcpb::LockInfo> {
    // go: client-go apicodec.codecV2.decodeLockInfos L3
    fn truncate_keyspace(mut self, keyspace: Keyspace) -> Self {
        if !matches!(keyspace, Keyspace::Enable { .. }) {
            return self;
        }
        for lock in &mut self {
            // Convert this lock's OWN key fields, then recurse into any shared-lock
            // members — the shape of client-go's `codecV2.decodeLockInfo`, which
            // decodes Key/PrimaryLock/Secondaries and *then* walks SharedLockInfos,
            // with no wrapper special case.
            //
            // Per TiKV's writer (`SharedLocks::into_lock_info`, txn_types/src/lock.rs)
            // a wrapper sets `lock_type`, `shared_lock_infos` and `key` — the key it
            // locks — and leaves `primary_lock`/`lock_version` at their defaults. Each
            // member is built from that SAME raw key plus its own primary and version.
            // So the wrapper's key must be converted like any other (skipping it would
            // hand `scan_locks` a physical key beside decoded member keys), while its
            // unset fields must be left alone — hence no wrapper special case, just the
            // per-field guard below.
            // go: client-go apicodec.codecV2.decodeLockInfo L3
            if !is_unset_key(&lock.key) {
                take_mut::take(&mut lock.key, |key| {
                    Key::from(key).truncate_keyspace(keyspace).into()
                });
            }
            if !is_unset_key(&lock.primary_lock) {
                take_mut::take(&mut lock.primary_lock, |primary| {
                    Key::from(primary).truncate_keyspace(keyspace).into()
                });
            }
            for secondary in lock.secondaries.iter_mut() {
                // Unlike `key`/`primary_lock` above, this guard is not an unset-field
                // case: an unset `secondaries` is an empty Vec, with no elements to
                // visit. A present-but-empty ELEMENT is malformed input (an encoded
                // key always carries its prefix); skipping it merely keeps a corrupt
                // entry from panicking the codec on `pretruncate_bytes`' length
                // assertion.
                if is_unset_key(secondary) {
                    continue;
                }
                take_mut::take(secondary, |secondary| {
                    Key::from(secondary).truncate_keyspace(keyspace).into()
                });
            }
            take_mut::take(&mut lock.shared_lock_infos, |members| {
                members.truncate_keyspace(keyspace)
            });
        }
        self
    }
}

impl EncodeKeyspace for Vec<crate::proto::kvrpcpb::LockInfo> {
    fn encode_keyspace(mut self, keyspace: Keyspace, key_mode: KeyMode) -> Self {
        if !matches!(keyspace, Keyspace::Enable { .. }) {
            return self;
        }
        for lock in &mut self {
            // Deliberately NOT symmetric with the TruncateKeyspace impl above. There,
            // empty bytes can only mean "unset", because an encoded key always carries
            // its 4-byte prefix. Here the input is a LOGICAL key, and the empty logical
            // key is valid in API v2 — it encodes to the bare prefix. Skipping empties
            // would strand a lock on the empty key with no prefix, and `scan_locks` ->
            // `resolve_locks` (transaction/client.rs) round-trips exactly that way, so
            // its region lookup would then use an empty physical key.
            //
            // Shared-lock wrappers do not need the unset-field guard here: resolution
            // refuses them (`reject_shared_locks`) before anything acts on the encoded
            // result.
            take_mut::take(&mut lock.key, |key| {
                Key::from(key).encode_keyspace(keyspace, key_mode).into()
            });
            take_mut::take(&mut lock.primary_lock, |primary| {
                Key::from(primary)
                    .encode_keyspace(keyspace, key_mode)
                    .into()
            });
            for secondary in lock.secondaries.iter_mut() {
                take_mut::take(secondary, |secondary| {
                    Key::from(secondary)
                        .encode_keyspace(keyspace, key_mode)
                        .into()
                });
            }
            take_mut::take(&mut lock.shared_lock_infos, |members| {
                members.encode_keyspace(keyspace, key_mode)
            });
        }
        self
    }
}

// go: client-go apicodec.codecV2.GetKeyspace L2
// go: client-go apicodec.NewCodecV2 L2
fn keyspace_prefix(keyspace_id: u32, key_mode: KeyMode) -> [u8; KEYSPACE_PREFIX_LEN] {
    // go: client-go apicodec.getIDByte L3
    let mut prefix = keyspace_id.to_be_bytes();
    prefix[0] = match key_mode {
        KeyMode::Raw => RAW_KEY_PREFIX,
        KeyMode::Txn => TXN_KEY_PREFIX,
    };
    prefix
}

/// Exclusive upper-bound prefix for an open-ended range in `keyspace_id` (`client-go`
/// `internal/apicodec/codec_v2.go:88-89`: `binary.BigEndian.PutUint32(endKey, prefixVal + 1)`).
///
/// Carrying across the full big-endian 4-byte prefix ensures max 24-bit `keyspace_id = 0x00ff_ffff`
/// advances `[b'x', 0xff, 0xff, 0xff]` → `[b'y', 0x00, 0x00, 0x00]` (and `b'r'` → `b's'`) instead
/// of wrapping back to keyspace `0`.
// go: client-go apicodec.NewCodecV2 L2
pub(crate) fn keyspace_end_prefix(
    keyspace_id: u32,
    key_mode: KeyMode,
) -> [u8; KEYSPACE_PREFIX_LEN] {
    let prefix = keyspace_prefix(keyspace_id, key_mode);
    (u32::from_be_bytes(prefix) + 1).to_be_bytes()
}

/// Encode a logical `[start, end)` key range into physical API v2 keyspace bytes
/// (`client-go` `internal/apicodec/codec_v2.go:654-675`).
///
/// An empty `end` encodes to the keyspace's exclusive `end_prefix`.
// go: client-go apicodec.codecV2.EncodeRange L2
pub(crate) fn encode_range_bytes(
    start: &[u8],
    end: &[u8],
    keyspace: Keyspace,
    key_mode: KeyMode,
) -> (Vec<u8>, Vec<u8>) {
    let Keyspace::Enable { keyspace_id } = keyspace else {
        return (start.to_vec(), end.to_vec());
    };
    let prefix = keyspace_prefix(keyspace_id, key_mode);
    let mut encoded_start = Vec::with_capacity(KEYSPACE_PREFIX_LEN + start.len());
    encoded_start.extend_from_slice(&prefix);
    encoded_start.extend_from_slice(start);

    let encoded_end = if end.is_empty() {
        keyspace_end_prefix(keyspace_id, key_mode).to_vec()
    } else {
        let mut buf = Vec::with_capacity(KEYSPACE_PREFIX_LEN + end.len());
        buf.extend_from_slice(&prefix);
        buf.extend_from_slice(end);
        buf
    };
    (encoded_start, encoded_end)
}

/// Decode a physical API v2 key back into a logical key, returning an error if the key does not
/// carry this keyspace's prefix (`client-go` `internal/apicodec/codec_v2.go:702-713`).
// Symbol-level fidelity stays L3 while the legacy `TruncateKeyspace` error paths (#101) remain.
// go: client-go apicodec.codecV2.DecodeKey L3
pub(crate) fn decode_key_checked(
    encoded_key: &[u8],
    keyspace: Keyspace,
    key_mode: KeyMode,
) -> Result<Vec<u8>> {
    let Keyspace::Enable { keyspace_id } = keyspace else {
        return Ok(encoded_key.to_vec());
    };
    let prefix = keyspace_prefix(keyspace_id, key_mode);
    encoded_key
        .strip_prefix(&prefix)
        .map(|rest| rest.to_vec())
        .ok_or_else(|| {
            internal_err!(
                "key out of keyspace bound (keyspace_id={keyspace_id}, len={})",
                encoded_key.len()
            )
        })
}

enum DecodeRangeError {
    OutOfBound(Error),
    Codec(Error),
}

impl From<DecodeRangeError> for Error {
    fn from(err: DecodeRangeError) -> Self {
        match err {
            DecodeRangeError::OutOfBound(e) | DecodeRangeError::Codec(e) => e,
        }
    }
}

fn decode_range_inner(
    encoded_start: &[u8],
    encoded_end: &[u8],
    keyspace: Keyspace,
    key_mode: KeyMode,
) -> std::result::Result<(Vec<u8>, Vec<u8>), DecodeRangeError> {
    let Keyspace::Enable { keyspace_id } = keyspace else {
        return Ok((encoded_start.to_vec(), encoded_end.to_vec()));
    };
    let prefix = keyspace_prefix(keyspace_id, key_mode);
    let end_key = keyspace_end_prefix(keyspace_id, key_mode);
    if encoded_start >= &end_key[..] || (!encoded_end.is_empty() && encoded_end <= &prefix[..]) {
        return Err(DecodeRangeError::OutOfBound(internal_err!(
            "range out of keyspace bound (keyspace_id={keyspace_id})"
        )));
    }
    let start = encoded_start
        .strip_prefix(&prefix)
        .map(|s| s.to_vec())
        .unwrap_or_default();
    let end = encoded_end
        .strip_prefix(&prefix)
        .map(|e| e.to_vec())
        .unwrap_or_default();
    Ok((start, end))
}

/// Decode a physical `[encoded_start, encoded_end)` range back into logical keyspace bounds,
/// clamping cross-keyspace endpoints to `[]` and rejecting completely disjoint ranges
/// (`client-go` `internal/apicodec/codec_v2.go:679-696`).
// Symbol-level fidelity stays L3 while the legacy `TruncateKeyspace` error paths (#101) remain.
// go: client-go apicodec.codecV2.DecodeRange L3
pub(crate) fn decode_range_checked(
    encoded_start: &[u8],
    encoded_end: &[u8],
    keyspace: Keyspace,
    key_mode: KeyMode,
) -> Result<(Vec<u8>, Vec<u8>)> {
    decode_range_inner(encoded_start, encoded_end, keyspace, key_mode).map_err(Error::from)
}

/// Decode a memcomparable-encoded region range (as returned inside TiKV `errorpb::KeyNotInRegion`
/// and `errorpb::EpochNotMatch.current_regions`) into logical keyspace bounds
/// (`client-go` `internal/apicodec/codec_v2.go:636-652`).
// Symbol-level fidelity stays L3 while the legacy `TruncateKeyspace` error paths (#101) remain.
// go: client-go apicodec.codecV2.DecodeRegionRange L3
fn decode_region_range_inner(
    encoded_start: &[u8],
    encoded_end: &[u8],
    keyspace: Keyspace,
    key_mode: KeyMode,
) -> std::result::Result<(Vec<u8>, Vec<u8>), DecodeRangeError> {
    if !matches!(keyspace, Keyspace::Enable { .. }) {
        return Ok((encoded_start.to_vec(), encoded_end.to_vec()));
    }
    let mut start = encoded_start.to_vec();
    let mut end = encoded_end.to_vec();
    crate::kv::codec::decode_bytes_in_place(&mut start, false).map_err(DecodeRangeError::Codec)?;
    crate::kv::codec::decode_bytes_in_place(&mut end, false).map_err(DecodeRangeError::Codec)?;
    decode_range_inner(&start, &end, keyspace, key_mode)
}

/// client-go `codecV2.DecodeBucketKeys` (`internal/apicodec/codec_v2.go:988-1015`) on keys
/// the PD codec already memcomparable-decoded: an out-of-keyspace first or last key becomes
/// empty (the region's open bound), the keyspace prefix is stripped from the others, and keys of
/// other keyspaces are dropped.
// go: client-go apicodec.codecV2.DecodeBucketKeys L2
pub(crate) fn decode_bucket_keys(
    keys: &[Vec<u8>],
    keyspace: Keyspace,
    key_mode: KeyMode,
) -> Vec<Vec<u8>> {
    let Keyspace::Enable { keyspace_id } = keyspace else {
        return keys.to_vec();
    };
    let prefix = keyspace_prefix(keyspace_id, key_mode);
    let end_key = keyspace_end_prefix(keyspace_id, key_mode);
    let mut ks: Vec<Vec<u8>> = Vec::with_capacity(keys.len());
    for (i, k) in keys.iter().enumerate() {
        let before_keyspace = i == 0 && k.as_slice() < &prefix[..];
        let after_keyspace = i == keys.len() - 1 && (k.is_empty() || k.as_slice() >= &end_key[..]);
        if before_keyspace || after_keyspace {
            ks.push(Vec::new());
        } else if let Some(raw) = k.strip_prefix(&prefix[..]) {
            if raw.is_empty() && ks.first().is_some_and(|first| first.is_empty()) {
                continue;
            }
            ks.push(raw.to_vec());
        }
    }
    ks
}

// go: client-go apicodec.codecV2.encodeCopRange L2
pub(crate) fn encode_cop_range(
    range: &mut coprocessor::KeyRange,
    keyspace: Keyspace,
    key_mode: KeyMode,
) {
    let (start, end) = encode_range_bytes(&range.start, &range.end, keyspace, key_mode);
    range.start = start;
    range.end = end;
}

// go: client-go apicodec.codecV2.decodeCopRange L2
pub(crate) fn decode_cop_range(
    range: &mut coprocessor::KeyRange,
    keyspace: Keyspace,
    key_mode: KeyMode,
) -> Result<()> {
    let (start, end) = decode_range_checked(&range.start, &range.end, keyspace, key_mode)?;
    range.start = start;
    range.end = end;
    Ok(())
}

// go: client-go apicodec.codecV2.encodeCopRanges L2
pub(crate) fn encode_cop_ranges(
    ranges: &mut [coprocessor::KeyRange],
    keyspace: Keyspace,
    key_mode: KeyMode,
) {
    if !matches!(keyspace, Keyspace::Enable { .. }) {
        return;
    }
    for range in ranges {
        encode_cop_range(range, keyspace, key_mode);
    }
}

// go: client-go apicodec.codecV2.encodeStoreBatchTasks L2
pub(crate) fn encode_store_batch_tasks(
    tasks: &mut [coprocessor::StoreBatchTask],
    keyspace: Keyspace,
    key_mode: KeyMode,
) {
    if !matches!(keyspace, Keyspace::Enable { .. }) {
        return;
    }
    for task in tasks {
        encode_cop_ranges(&mut task.ranges, keyspace, key_mode);
    }
}

/// Strip keyspace prefix from `LockInfo` fields (including recursive `shared_lock_infos`
/// members), failing with an out-of-bound error on prefix mismatch
/// (`client-go` `internal/apicodec/codec_v2.go:955-975`).
// Symbol-level fidelity stays L3 while the legacy `TruncateKeyspace` error paths (#101) remain.
// go: client-go apicodec.codecV2.decodeLockInfo L3
pub(crate) fn decode_lock_info_checked(
    lock: &mut kvrpcpb::LockInfo,
    keyspace: Keyspace,
    key_mode: KeyMode,
) -> Result<()> {
    if !matches!(keyspace, Keyspace::Enable { .. }) {
        return Ok(());
    }
    if !is_unset_key(&lock.key) {
        lock.key = decode_key_checked(&lock.key, keyspace, key_mode)?;
    }
    if !is_unset_key(&lock.primary_lock) {
        lock.primary_lock = decode_key_checked(&lock.primary_lock, keyspace, key_mode)?;
    }
    for secondary in &mut lock.secondaries {
        if !is_unset_key(secondary) {
            *secondary = decode_key_checked(secondary, keyspace, key_mode)?;
        }
    }
    for member in &mut lock.shared_lock_infos {
        decode_lock_info_checked(member, keyspace, key_mode)?;
    }
    Ok(())
}

/// Decode keyspace-prefixed fields inside `errorpb::Error` (`KeyNotInRegion` and
/// `EpochNotMatch.current_regions`, dropping out-of-keyspace regions)
/// (`client-go` `internal/apicodec/codec_v2.go:849-882`).
// Symbol-level fidelity stays L3 while the legacy `TruncateKeyspace` error paths (#101) remain.
// go: client-go apicodec.codecV2.decodeRegionError L3
pub(crate) fn decode_region_error_checked(
    region_error: &mut errorpb::Error,
    keyspace: Keyspace,
    key_mode: KeyMode,
) -> Result<()> {
    if !matches!(keyspace, Keyspace::Enable { .. }) {
        return Ok(());
    }
    if let Some(err_info) = region_error.key_not_in_region.as_mut() {
        err_info.key = decode_key_checked(&err_info.key, keyspace, key_mode)?;
        let (start, end) =
            decode_region_range_inner(&err_info.start_key, &err_info.end_key, keyspace, key_mode)?;
        err_info.start_key = start;
        err_info.end_key = end;
    }
    if let Some(err_info) = region_error.epoch_not_match.as_mut() {
        let mut decoded_regions = Vec::with_capacity(err_info.current_regions.len());
        for mut meta in std::mem::take(&mut err_info.current_regions) {
            match decode_region_range_inner(&meta.start_key, &meta.end_key, keyspace, key_mode) {
                Ok((start, end)) => {
                    meta.start_key = start;
                    meta.end_key = end;
                    decoded_regions.push(meta);
                }
                Err(DecodeRangeError::OutOfBound(_)) => {
                    // Skip regions outside this keyspace (`codec_v2.go:870-873`).
                }
                Err(DecodeRangeError::Codec(e)) => return Err(e),
            }
        }
        err_info.current_regions = decoded_regions;
    }
    Ok(())
}

fn prepend_bytes<const N: usize>(vec: &mut Vec<u8>, prefix: &[u8; N]) {
    unsafe {
        vec.reserve_exact(N);
        std::ptr::copy(vec.as_ptr(), vec.as_mut_ptr().add(N), vec.len());
        std::ptr::copy_nonoverlapping(prefix.as_ptr(), vec.as_mut_ptr(), N);
        vec.set_len(vec.len() + N);
    }
}

fn pretruncate_bytes<const N: usize>(vec: &mut Vec<u8>) {
    assert!(vec.len() >= N);
    unsafe {
        std::ptr::copy(vec.as_ptr().add(N), vec.as_mut_ptr(), vec.len() - N);
        vec.set_len(vec.len() - N);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_bucket_keys_strips_the_keyspace_like_codec_v2() {
        let ks = Keyspace::Enable { keyspace_id: 4 };
        let prefix = keyspace_prefix(4, KeyMode::Txn).to_vec();
        let end = keyspace_end_prefix(4, KeyMode::Txn).to_vec();
        let with_prefix = |k: &[u8]| [prefix.as_slice(), k].concat();
        // First key before the keyspace and last key after it become the open bounds.
        let keys = vec![
            vec![b'x', 0, 0, 1],
            with_prefix(b"a"),
            with_prefix(b"m"),
            end.clone(),
        ];
        assert_eq!(
            decode_bucket_keys(&keys, ks, KeyMode::Txn),
            vec![vec![], b"a".to_vec(), b"m".to_vec(), vec![]]
        );
        // The keyspace's own start key right after an open first bound is dropped, keys of
        // another keyspace in the middle are dropped, and an empty last key stays empty.
        let keys = vec![
            vec![],
            prefix.clone(),
            vec![b'x', 0, 0, 9, b'z'],
            with_prefix(b"q"),
            vec![],
        ];
        assert_eq!(
            decode_bucket_keys(&keys, ks, KeyMode::Txn),
            vec![vec![], b"q".to_vec(), vec![]]
        );
        // Without a keyspace the keys are unchanged.
        assert_eq!(
            decode_bucket_keys(&keys, Keyspace::Disable, KeyMode::Txn),
            keys
        );
    }

    #[test]
    fn test_keyspace_prefix() {
        let key_mode = KeyMode::Raw;
        assert_eq!(keyspace_prefix(0, key_mode), [b'r', 0, 0, 0]);
        assert_eq!(keyspace_prefix(1, key_mode), [b'r', 0, 0, 1]);
        assert_eq!(keyspace_prefix(0xFFFF, key_mode), [b'r', 0, 0xFF, 0xFF]);

        let key_mode = KeyMode::Txn;
        assert_eq!(keyspace_prefix(0, key_mode), [b'x', 0, 0, 0]);
        assert_eq!(keyspace_prefix(1, key_mode), [b'x', 0, 0, 1]);
        assert_eq!(keyspace_prefix(0xFFFF, key_mode), [b'x', 0, 0xFF, 0xFF]);
    }

    #[test]
    fn test_encode_version() {
        let keyspace = Keyspace::Enable {
            keyspace_id: 0xDEAD,
        };
        let key_mode = KeyMode::Raw;

        let key = Key::from(vec![0xBE, 0xEF]);
        let expected_key = Key::from(vec![b'r', 0, 0xDE, 0xAD, 0xBE, 0xEF]);
        assert_eq!(key.encode_keyspace(keyspace, key_mode), expected_key);

        let bound: BoundRange = (Key::from(vec![0xDE, 0xAD])..Key::from(vec![0xBE, 0xEF])).into();
        let expected_bound: BoundRange = (Key::from(vec![b'r', 0, 0xDE, 0xAD, 0xDE, 0xAD])
            ..Key::from(vec![b'r', 0, 0xDE, 0xAD, 0xBE, 0xEF]))
            .into();
        assert_eq!(bound.encode_keyspace(keyspace, key_mode), expected_bound);

        let bound: BoundRange = (..).into();
        let expected_bound: BoundRange =
            (Key::from(vec![b'r', 0, 0xDE, 0xAD])..Key::from(vec![b'r', 0, 0xDE, 0xAE])).into();
        assert_eq!(bound.encode_keyspace(keyspace, key_mode), expected_bound);

        let bound: BoundRange = (Key::from(vec![])..Key::from(vec![])).into();
        let expected_bound: BoundRange =
            (Key::from(vec![b'r', 0, 0xDE, 0xAD])..Key::from(vec![b'r', 0, 0xDE, 0xAE])).into();
        assert_eq!(bound.encode_keyspace(keyspace, key_mode), expected_bound);

        let bound: BoundRange = (Key::from(vec![])..=Key::from(vec![])).into();
        let expected_bound: BoundRange =
            (Key::from(vec![b'r', 0, 0xDE, 0xAD])..Key::from(vec![b'r', 0, 0xDE, 0xAE])).into();
        assert_eq!(bound.encode_keyspace(keyspace, key_mode), expected_bound);

        let mutation = Mutation::Put(Key::from(vec![0xBE, 0xEF]), vec![4, 5, 6]);
        let expected_mutation = Mutation::Put(
            Key::from(vec![b'r', 0, 0xDE, 0xAD, 0xBE, 0xEF]),
            vec![4, 5, 6],
        );
        assert_eq!(
            mutation.encode_keyspace(keyspace, key_mode),
            expected_mutation
        );

        let mutation = Mutation::Delete(Key::from(vec![0xBE, 0xEF]));
        let expected_mutation = Mutation::Delete(Key::from(vec![b'r', 0, 0xDE, 0xAD, 0xBE, 0xEF]));
        assert_eq!(
            mutation.encode_keyspace(keyspace, key_mode),
            expected_mutation
        );

        let key_mode = KeyMode::Txn;
        let lock = crate::proto::kvrpcpb::LockInfo {
            key: vec![b'k', b'1'],
            primary_lock: vec![b'p', b'1'],
            secondaries: vec![vec![b's', b'1'], vec![b's', b'2']],
            ..Default::default()
        };
        let locks = vec![lock].encode_keyspace(keyspace, key_mode);
        assert_eq!(locks.len(), 1);
        assert_eq!(locks[0].key, vec![b'x', 0, 0xDE, 0xAD, b'k', b'1']);
        assert_eq!(locks[0].primary_lock, vec![b'x', 0, 0xDE, 0xAD, b'p', b'1']);
        assert_eq!(
            locks[0].secondaries,
            vec![
                vec![b'x', 0, 0xDE, 0xAD, b's', b'1'],
                vec![b'x', 0, 0xDE, 0xAD, b's', b'2']
            ]
        );
    }

    #[test]
    fn test_truncate_version() {
        let keyspace = Keyspace::Enable {
            keyspace_id: 0xDEAD,
        };

        let key = Key::from(vec![b'r', 0, 0xDE, 0xAD, 0xBE, 0xEF]);
        let expected_key = Key::from(vec![0xBE, 0xEF]);
        assert_eq!(key.truncate_keyspace(keyspace), expected_key);

        let key = Key::from(vec![b'x', 0, 0xDE, 0xAD, 0xBE, 0xEF]);
        let expected_key = Key::from(vec![0xBE, 0xEF]);
        assert_eq!(key.truncate_keyspace(keyspace), expected_key);

        let pair = KvPair(Key::from(vec![b'x', 0, 0xDE, 0xAD, b'k']), vec![b'v']);
        let expected_pair = KvPair(Key::from(vec![b'k']), vec![b'v']);
        assert_eq!(pair.truncate_keyspace(keyspace), expected_pair);

        let range = Range {
            start: Key::from(vec![b'x', 0, 0xDE, 0xAD, b'a']),
            end: Key::from(vec![b'x', 0, 0xDE, 0xAD, b'b']),
        };
        let expected_range = Range {
            start: Key::from(vec![b'a']),
            end: Key::from(vec![b'b']),
        };
        assert_eq!(range.truncate_keyspace(keyspace), expected_range);

        let ranges = vec![
            Range {
                start: Key::from(vec![b'x', 0, 0xDE, 0xAD, b'a']),
                end: Key::from(vec![b'x', 0, 0xDE, 0xAD, b'b']),
            },
            Range {
                start: Key::from(vec![b'x', 0, 0xDE, 0xAD, b'c']),
                end: Key::from(vec![b'x', 0, 0xDE, 0xAD, b'd']),
            },
        ];
        let expected_ranges = vec![
            Range {
                start: Key::from(vec![b'a']),
                end: Key::from(vec![b'b']),
            },
            Range {
                start: Key::from(vec![b'c']),
                end: Key::from(vec![b'd']),
            },
        ];
        assert_eq!(ranges.truncate_keyspace(keyspace), expected_ranges);

        let pairs = vec![
            KvPair(Key::from(vec![b'x', 0, 0xDE, 0xAD, b'k']), vec![b'v']),
            KvPair(
                Key::from(vec![b'x', 0, 0xDE, 0xAD, b'k', b'2']),
                vec![b'v', b'2'],
            ),
        ];
        let expected_pairs = vec![
            KvPair(Key::from(vec![b'k']), vec![b'v']),
            KvPair(Key::from(vec![b'k', b'2']), vec![b'v', b'2']),
        ];
        assert_eq!(pairs.truncate_keyspace(keyspace), expected_pairs);

        let lock = crate::proto::kvrpcpb::LockInfo {
            key: vec![b'x', 0, 0xDE, 0xAD, b'k'],
            primary_lock: vec![b'x', 0, 0xDE, 0xAD, b'p'],
            secondaries: vec![vec![b'x', 0, 0xDE, 0xAD, b's']],
            ..Default::default()
        };
        let expected_lock = crate::proto::kvrpcpb::LockInfo {
            key: vec![b'k'],
            primary_lock: vec![b'p'],
            secondaries: vec![vec![b's']],
            ..Default::default()
        };
        assert_eq!(vec![lock].truncate_keyspace(keyspace), vec![expected_lock]);
    }

    #[test]
    fn test_apiv2_no_prefix_api_version() {
        assert_eq!(
            Keyspace::ApiV2NoPrefix.api_version(),
            kvrpcpb::ApiVersion::V2
        );
    }

    #[test]
    fn test_apiv2_no_prefix_encode_is_noop() {
        let keyspace = Keyspace::ApiV2NoPrefix;
        let key_mode = KeyMode::Txn;

        let key = Key::from(vec![b'x', 0, 0, 0, b'k']);
        assert_eq!(key.clone().encode_keyspace(keyspace, key_mode), key);

        let pair = KvPair(Key::from(vec![b'x', 0, 0, 0, b'k']), vec![b'v']);
        assert_eq!(pair.clone().encode_keyspace(keyspace, key_mode), pair);

        let bound: BoundRange =
            (Key::from(vec![b'x', 0, 0, 0, b'a'])..Key::from(vec![b'x', 0, 0, 0, b'b'])).into();
        assert_eq!(bound.clone().encode_keyspace(keyspace, key_mode), bound);

        let mutation = Mutation::Put(Key::from(vec![b'x', 0, 0, 0, b'k']), vec![1, 2, 3]);
        assert_eq!(
            mutation.clone().encode_keyspace(keyspace, key_mode),
            mutation
        );

        let lock = crate::proto::kvrpcpb::LockInfo {
            key: vec![b'x', 0, 0, 0, b'k'],
            primary_lock: vec![b'x', 0, 0, 0, b'p'],
            secondaries: vec![vec![b'x', 0, 0, 0, b's']],
            ..Default::default()
        };
        let locks = vec![lock];
        assert_eq!(locks.clone().encode_keyspace(keyspace, key_mode), locks);

        let lock = crate::proto::kvrpcpb::LockInfo {
            key: vec![b'k', b'1'],
            primary_lock: vec![b'p', b'1'],
            secondaries: vec![vec![b's', b'1']],
            ..Default::default()
        };
        let locks = vec![lock.clone()];
        assert_eq!(
            locks.clone().encode_keyspace(Keyspace::Disable, key_mode),
            locks
        );
    }

    #[test]
    fn test_apiv2_no_prefix_truncate_is_noop() {
        let keyspace = Keyspace::ApiV2NoPrefix;

        let key = Key::from(vec![b'x', 0, 0, 0, b'k']);
        assert_eq!(key.clone().truncate_keyspace(keyspace), key);

        let pair = KvPair(Key::from(vec![b'x', 0, 0, 0, b'k']), vec![b'v']);
        assert_eq!(pair.clone().truncate_keyspace(keyspace), pair);

        let range = Range {
            start: Key::from(vec![b'x', 0, 0, 0, b'a']),
            end: Key::from(vec![b'x', 0, 0, 0, b'b']),
        };
        assert_eq!(range.clone().truncate_keyspace(keyspace), range);

        let pairs = vec![pair];
        assert_eq!(pairs.clone().truncate_keyspace(keyspace), pairs);

        let lock = crate::proto::kvrpcpb::LockInfo {
            key: vec![b'x', 0, 0, 0, b'k'],
            primary_lock: vec![b'x', 0, 0, 0, b'p'],
            secondaries: vec![vec![b'x', 0, 0, 0, b's']],
            ..Default::default()
        };
        let locks = vec![lock];
        assert_eq!(locks.clone().truncate_keyspace(keyspace), locks);
    }

    /// A shared-lock wrapper carries the key it locks, and its members are built from
    /// that same raw key (TiKV's `SharedLocks::into_lock_info`). Both must be converted:
    /// skipping the wrapper would hand `scan_locks` a physical key beside decoded member
    /// keys. The wrapper's *other* fields are a different matter — see
    /// [`unset_lock_key_fields_survive_truncation`].
    #[test]
    fn shared_lock_wrapper_keys_are_converted_alongside_their_members() {
        use crate::proto::kvrpcpb::{LockInfo, Op};
        let keyspace = Keyspace::Enable { keyspace_id: 0 };

        let wrapper = LockInfo {
            key: vec![b'x', 0, 0, 0, b'k'],
            lock_type: Op::SharedLock as i32,
            shared_lock_infos: vec![LockInfo {
                key: vec![b'x', 0, 0, 0, b'm'],
                primary_lock: vec![b'x', 0, 0, 0, b'p'],
                lock_version: 8,
                ..Default::default()
            }],
            ..Default::default()
        };

        let out = vec![wrapper].truncate_keyspace(keyspace);
        assert_eq!(
            out[0].key,
            vec![b'k'],
            "the wrapper's own key must be decoded, not left physical"
        );
        assert_eq!(out[0].shared_lock_infos[0].key, vec![b'm']);
        assert_eq!(out[0].shared_lock_infos[0].primary_lock, vec![b'p']);

        let back = out.encode_keyspace(keyspace, KeyMode::Txn);
        assert_eq!(back[0].key, vec![b'x', 0, 0, 0, b'k']);
        assert_eq!(back[0].shared_lock_infos[0].key, vec![b'x', 0, 0, 0, b'm']);
    }

    /// The empty logical key is VALID in API v2: it encodes to the bare keyspace
    /// prefix. `scan_locks` -> `resolve_locks` round-trips locks through
    /// truncate-then-encode, so a lock on the empty key must regain its prefix —
    /// otherwise resolution would look up the region for an empty physical key.
    /// This is why the encode side does not share the truncate side's unset guard.
    #[test]
    fn a_lock_on_the_empty_logical_key_round_trips() {
        use crate::proto::kvrpcpb::LockInfo;
        let keyspace = Keyspace::Enable { keyspace_id: 0 };

        let physical = vec![LockInfo {
            key: vec![b'x', 0, 0, 0],
            primary_lock: vec![b'x', 0, 0, 0],
            ..Default::default()
        }];
        let logical = physical.clone().truncate_keyspace(keyspace);
        assert!(logical[0].key.is_empty(), "the empty logical key");

        let back = logical.encode_keyspace(keyspace, KeyMode::Txn);
        assert_eq!(
            back, physical,
            "a lock on the empty logical key must regain its keyspace prefix"
        );
    }

    /// TiKV's `SharedLocks::into_lock_info` leaves a wrapper's `primary_lock` at its
    /// default, so the codec meets genuinely unset fields in practice — they must be
    /// skipped, not run into `pretruncate_bytes`' length assertion.
    #[test]
    fn unset_lock_key_fields_survive_truncation() {
        use crate::proto::kvrpcpb::{LockInfo, Op};
        let keyspace = Keyspace::Enable { keyspace_id: 0 };

        // The writer's actual shape: key and members set, primary_lock left default.
        let realistic = LockInfo {
            key: vec![b'x', 0, 0, 0, b'k'],
            lock_type: Op::SharedLock as i32,
            shared_lock_infos: vec![LockInfo {
                key: vec![b'x', 0, 0, 0, b'k'],
                primary_lock: vec![b'x', 0, 0, 0, b'p'],
                ..Default::default()
            }],
            ..Default::default()
        };
        let out = vec![realistic].truncate_keyspace(keyspace);
        assert_eq!(out[0].key, vec![b'k']);
        assert!(
            out[0].primary_lock.is_empty(),
            "the wrapper's unset primary must be skipped, not truncated"
        );
        assert_eq!(out[0].shared_lock_infos[0].primary_lock, vec![b'p']);

        // Defensively, a wrapper with no key at all must not panic either.
        let keyless = LockInfo {
            lock_type: Op::SharedLock as i32,
            ..Default::default()
        };
        let out = vec![keyless].truncate_keyspace(keyspace);
        assert!(out[0].key.is_empty());
    }

    /// An empty element INSIDE `secondaries` is a different case from the unset
    /// fields above: an unset `secondaries` is an empty Vec with no elements, so a
    /// present-but-empty element can only be malformed input. It is tolerated —
    /// skipped rather than run into `pretruncate_bytes`' length assertion — while
    /// the well-formed elements beside it still convert.
    #[test]
    fn a_malformed_empty_secondary_is_tolerated_not_truncated() {
        use crate::proto::kvrpcpb::LockInfo;
        let keyspace = Keyspace::Enable { keyspace_id: 0 };

        let malformed = LockInfo {
            key: vec![b'x', 0, 0, 0, b'k'],
            secondaries: vec![vec![], vec![b'x', 0, 0, 0, b's']],
            ..Default::default()
        };
        let out = vec![malformed].truncate_keyspace(keyspace);
        assert_eq!(out[0].secondaries, vec![vec![], vec![b's']]);
    }

    // go: client-go apicodec.NewCodecV2 L2
    // Replays all `keyspace_key` and `keyspace_range` differential vectors in
    // `tests/vectors/client_go_v2/key_encoding.jsonl` generated from pinned `client-go`
    // (`c3b50791b9fb`, `internal/apicodec/codec_v2.go`), including `maxKeyspaceID = 0x00ff_ffff`.
    #[test]
    fn govec_replay_keyspace_encoding_vectors() {
        use crate::kv::codec::BytesEncoder;

        fn decode_hex(s: &str) -> Vec<u8> {
            assert_eq!(s.len() % 2, 0, "odd hex length: {s}");
            (0..s.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
                .collect()
        }

        fn memcmp_encode(raw: &[u8]) -> Vec<u8> {
            let mut out = Vec::new();
            out.encode_bytes(raw, false).unwrap();
            out
        }

        let raw = include_str!("../../tests/vectors/client_go_v2/key_encoding.jsonl");
        let mut replayed_keys = 0usize;
        let mut replayed_ranges = 0usize;
        for (line_no, line) in raw.lines().enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            let v: serde_json::Value = serde_json::from_str(line)
                .unwrap_or_else(|e| panic!("key_encoding.jsonl:{}: {e}", line_no + 1));
            let kind = v["kind"].as_str().unwrap();
            let id = v["id"].as_str().unwrap();

            match kind {
                "keyspace_key" => {
                    replayed_keys += 1;
                    let mode = match v["mode"].as_str().unwrap() {
                        "txn" => KeyMode::Txn,
                        "raw" => KeyMode::Raw,
                        other => panic!("unexpected mode {other}"),
                    };
                    let ks = Keyspace::Enable {
                        keyspace_id: v["keyspace_id"].as_u64().unwrap() as u32,
                    };
                    let logical = decode_hex(v["key_hex"].as_str().unwrap());
                    let exp_enc = decode_hex(v["encoded_hex"].as_str().unwrap());
                    let exp_reg = decode_hex(v["region_key_hex"].as_str().unwrap());

                    let enc: Vec<u8> = Key::from(logical.clone()).encode_keyspace(ks, mode).into();
                    assert_eq!(enc, exp_enc, "vector {id}: EncodeKey");
                    assert_eq!(memcmp_encode(&enc), exp_reg, "vector {id}: EncodeRegionKey");

                    let dec: Vec<u8> = Key::from(enc).truncate_keyspace(ks).into();
                    assert_eq!(dec, logical, "vector {id}: DecodeKey roundtrip");
                }
                "keyspace_range" => {
                    replayed_ranges += 1;
                    let mode = match v["mode"].as_str().unwrap() {
                        "txn" => KeyMode::Txn,
                        "raw" => KeyMode::Raw,
                        other => panic!("unexpected mode {other}"),
                    };
                    let ks = Keyspace::Enable {
                        keyspace_id: v["keyspace_id"].as_u64().unwrap() as u32,
                    };
                    let start = decode_hex(v["start_hex"].as_str().unwrap());
                    let end = decode_hex(v["end_hex"].as_str().unwrap());
                    let exp_start = decode_hex(v["encoded_start_hex"].as_str().unwrap());
                    let exp_end = decode_hex(v["encoded_end_hex"].as_str().unwrap());
                    let exp_reg_start = decode_hex(v["region_start_hex"].as_str().unwrap());
                    let exp_reg_end = decode_hex(v["region_end_hex"].as_str().unwrap());

                    let br: BoundRange = (Key::from(start)..Key::from(end)).into();
                    let (act_start, act_end) = br.encode_keyspace(ks, mode).into_keys();
                    let act_start_bytes: Vec<u8> = act_start.into();
                    let act_end_bytes: Vec<u8> = act_end.expect("keyspace end bound").into();
                    assert_eq!(act_start_bytes, exp_start, "vector {id}: EncodeRange start");
                    assert_eq!(act_end_bytes, exp_end, "vector {id}: EncodeRange end");
                    assert_eq!(
                        memcmp_encode(&act_start_bytes),
                        exp_reg_start,
                        "vector {id}: EncodeRegionRange start"
                    );
                    assert_eq!(
                        memcmp_encode(&act_end_bytes),
                        exp_reg_end,
                        "vector {id}: EncodeRegionRange end"
                    );
                }
                "memcomparable_bytes" | "memcomparable_decode_err" => {}
                other => panic!("unexpected key_encoding vector kind: {other}"),
            }
        }
        assert_eq!(replayed_keys, 36, "expected 36 keyspace_key vectors");
        assert_eq!(replayed_ranges, 48, "expected 48 keyspace_range vectors");
    }

    #[test]
    fn cop_v2_encode_decode_ranges_tasks_locks_and_region_errors() {
        use crate::kv::codec::BytesEncoder;
        use crate::proto::metapb;

        let encode_bytes = |raw: &[u8]| {
            let mut out = Vec::new();
            out.encode_bytes(raw, false).unwrap();
            out
        };

        let ks = Keyspace::Enable { keyspace_id: 7 };
        let prefix = [b'x', 0, 0, 7];
        let end_prefix = [b'x', 0, 0, 8];

        // 1. encode_cop_ranges & encode_store_batch_tasks (bounded + open-ended + max 24-bit carry).
        let mut ranges = vec![
            coprocessor::KeyRange {
                start: b"a".to_vec(),
                end: b"z".to_vec(),
            },
            coprocessor::KeyRange {
                start: b"".to_vec(),
                end: b"".to_vec(),
            },
        ];
        encode_cop_ranges(&mut ranges, ks, KeyMode::Txn);
        assert_eq!(ranges[0].start, [prefix.as_slice(), b"a"].concat());
        assert_eq!(ranges[0].end, [prefix.as_slice(), b"z"].concat());
        assert_eq!(ranges[1].start, prefix.to_vec());
        assert_eq!(ranges[1].end, end_prefix.to_vec());

        let mut tasks = vec![coprocessor::StoreBatchTask {
            region_id: 42,
            ranges: vec![coprocessor::KeyRange {
                start: b"k1".to_vec(),
                end: vec![],
            }],
            ..Default::default()
        }];
        encode_store_batch_tasks(&mut tasks, ks, KeyMode::Txn);
        assert_eq!(
            tasks[0].ranges[0].start,
            [prefix.as_slice(), b"k1"].concat()
        );
        assert_eq!(tasks[0].ranges[0].end, end_prefix.to_vec());

        // Max 24-bit keyspace_id = 0x00ff_ffff carries into b'y'.
        let ks_max = Keyspace::Enable {
            keyspace_id: 0x00ff_ffff,
        };
        let mut max_range = coprocessor::KeyRange {
            start: vec![],
            end: vec![],
        };
        encode_cop_range(&mut max_range, ks_max, KeyMode::Txn);
        assert_eq!(max_range.start, vec![b'x', 0xff, 0xff, 0xff]);
        assert_eq!(max_range.end, vec![b'y', 0x00, 0x00, 0x00]);

        // 2. decode_cop_range: in-keyspace, cross-keyspace clamping to [], and out-of-bound error.
        let mut r_in = coprocessor::KeyRange {
            start: [prefix.as_slice(), b"a"].concat(),
            end: [prefix.as_slice(), b"b"].concat(),
        };
        decode_cop_range(&mut r_in, ks, KeyMode::Txn).unwrap();
        assert_eq!(r_in.start, b"a");
        assert_eq!(r_in.end, b"b");

        let mut r_cross = coprocessor::KeyRange {
            start: vec![b'x', 0, 0, 6, b'z'],
            end: vec![b'x', 0, 0, 8, b'a'],
        };
        decode_cop_range(&mut r_cross, ks, KeyMode::Txn).unwrap();
        assert!(r_cross.start.is_empty());
        assert!(r_cross.end.is_empty());

        let mut r_oob_after = coprocessor::KeyRange {
            start: vec![b'x', 0, 0, 8, b'a'],
            end: vec![b'x', 0, 0, 9],
        };
        assert!(decode_cop_range(&mut r_oob_after, ks, KeyMode::Txn).is_err());

        let mut r_oob_before = coprocessor::KeyRange {
            start: vec![b'x', 0, 0, 5],
            end: prefix.to_vec(),
        };
        assert!(decode_cop_range(&mut r_oob_before, ks, KeyMode::Txn).is_err());

        // 3. decode_lock_info_checked: normal + SharedLock wrapper + out-of-bound error.
        let mut lock = kvrpcpb::LockInfo {
            key: [prefix.as_slice(), b"k1"].concat(),
            primary_lock: vec![],
            lock_type: kvrpcpb::Op::SharedLock as i32,
            shared_lock_infos: vec![kvrpcpb::LockInfo {
                key: [prefix.as_slice(), b"k1"].concat(),
                primary_lock: [prefix.as_slice(), b"p1"].concat(),
                secondaries: vec![[prefix.as_slice(), b"s1"].concat()],
                lock_type: kvrpcpb::Op::SharedPessimisticLock as i32,
                ..Default::default()
            }],
            ..Default::default()
        };
        decode_lock_info_checked(&mut lock, ks, KeyMode::Txn).unwrap();
        assert_eq!(lock.key, b"k1");
        assert!(lock.primary_lock.is_empty());
        assert_eq!(lock.shared_lock_infos[0].key, b"k1");
        assert_eq!(lock.shared_lock_infos[0].primary_lock, b"p1");
        assert_eq!(lock.shared_lock_infos[0].secondaries, vec![b"s1".to_vec()]);

        let mut bad_lock = kvrpcpb::LockInfo {
            key: vec![b'x', 0, 0, 9, b'k'],
            ..Default::default()
        };
        assert!(decode_lock_info_checked(&mut bad_lock, ks, KeyMode::Txn).is_err());

        // 4. decode_region_error_checked: KeyNotInRegion & EpochNotMatch (filtering OOB regions).
        let mut reg_err = errorpb::Error {
            key_not_in_region: Some(errorpb::KeyNotInRegion {
                key: [prefix.as_slice(), b"k1"].concat(),
                start_key: encode_bytes(&[prefix.as_slice(), b"a"].concat()),
                end_key: encode_bytes(&[end_prefix.as_slice(), b"z"].concat()),
                ..Default::default()
            }),
            epoch_not_match: Some(errorpb::EpochNotMatch {
                current_regions: vec![
                    metapb::Region {
                        id: 1,
                        start_key: encode_bytes(&[b'x', 0, 0, 6, b'a']),
                        end_key: encode_bytes(&[prefix.as_slice(), b"m"].concat()),
                        ..Default::default()
                    },
                    metapb::Region {
                        id: 2,
                        start_key: encode_bytes(&[b'x', 0, 0, 8, b'a']),
                        end_key: encode_bytes(&[b'x', 0, 0, 9]),
                        ..Default::default()
                    },
                ],
            }),
            ..Default::default()
        };
        decode_region_error_checked(&mut reg_err, ks, KeyMode::Txn).unwrap();
        let knr = reg_err.key_not_in_region.unwrap();
        assert_eq!(knr.key, b"k1");
        assert_eq!(knr.start_key, b"a");
        assert!(
            knr.end_key.is_empty(),
            "cross-keyspace end must clamp to []"
        );
        let enm = reg_err.epoch_not_match.unwrap();
        assert_eq!(enm.current_regions.len(), 1);
        assert_eq!(enm.current_regions[0].id, 1);
        assert!(enm.current_regions[0].start_key.is_empty());
        assert_eq!(enm.current_regions[0].end_key, b"m");

        // 5. Disable and ApiV2NoPrefix are pass-throughs.
        for passthrough in [Keyspace::Disable, Keyspace::ApiV2NoPrefix] {
            let mut r = coprocessor::KeyRange {
                start: b"a".to_vec(),
                end: vec![],
            };
            encode_cop_range(&mut r, passthrough, KeyMode::Txn);
            assert_eq!(r.start, b"a");
            assert!(r.end.is_empty());
            decode_cop_range(&mut r, passthrough, KeyMode::Txn).unwrap();
            assert_eq!(r.start, b"a");
            assert!(r.end.is_empty());
        }
    }
}
