// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use crate::proto::metapb;
use crate::Error;
use crate::Key;
use crate::Result;

/// The ID of a region
pub type RegionId = u64;
/// The ID of a store
pub type StoreId = u64;

// go: client-go tikv.NewRegionVerID L1
// go: client-go locate.NewRegionVerID L1
// go: client-go locate.RegionVerID.Equals L1
// go: client-go locate.RegionVerID.String L2
/// The ID and version information of a region.
#[derive(Eq, PartialEq, Hash, Clone, Default, Debug)]
pub struct RegionVerId {
    // go: client-go locate.RegionVerID.GetID L1
    /// The ID of the region
    pub id: RegionId,
    // go: client-go locate.RegionVerID.GetConfVer L1
    /// Conf change version, auto increment when add or remove peer
    pub conf_ver: u64,
    // go: client-go locate.RegionVerID.GetVer L1
    /// Region version, auto increment when split or merge
    pub ver: u64,
}

/// Information about a TiKV region and its leader.
///
/// In TiKV all data is partitioned by range. Each partition is called a region.
///
/// The underlying [`metapb::Region`] is shared via [`Arc`] so cache hits,
/// plan cloning, and leader switches avoid deep-cloning key bounds and peer lists.
// go: client-go locate.Region L2
#[derive(Clone, Default, Debug, PartialEq)]
pub struct RegionWithLeader {
    // go: client-go locate.Region.GetMeta L2
    pub region: Arc<metapb::Region>,
    // go: client-go locate.Region.GetLeaderPeerID L2
    pub leader: Option<metapb::Peer>,
    has_down_peers: bool,
    /// The region's bucket metadata (`regionStore.buckets`), shared via [`Arc`]. As in
    /// client-go it is not accurate: it can change even if the region is not changed, it can be
    /// stale, and its keys can be out of the region range.
    pub buckets: Option<Arc<metapb::Buckets>>,
}

impl Eq for RegionWithLeader {}

impl RegionWithLeader {
    /// Construct a [`RegionWithLeader`] sharing `region` via [`Arc`].
    pub fn new(region: impl Into<Arc<metapb::Region>>, leader: Option<metapb::Peer>) -> Self {
        Self {
            region: region.into(),
            leader,
            has_down_peers: false,
            buckets: None,
        }
    }

    /// Attach PD's bucket metadata for this region (`router.Region.Buckets`, kept by
    /// client-go `newRegion` in `regionStore.buckets`, `internal/locate/region_cache.go:369`).
    pub fn with_buckets(mut self, buckets: Option<metapb::Buckets>) -> Self {
        self.buckets = buckets.map(Arc::new);
        self
    }

    /// The version of the region's buckets, or 0 when it has none (client-go
    /// `KeyLocation.GetBucketVersion`, `internal/locate/region_cache.go:1181-1186`).
    // go: client-go locate.KeyLocation.GetBucketVersion L1
    pub fn bucket_version(&self) -> u64 {
        self.buckets.as_ref().map_or(0, |b| b.version)
    }

    /// Record whether PD reported any `down_peers` for this region
    /// (`client-go` `newRegion`, `internal/locate/region_cache.go:426-428`).
    pub fn with_down_peers(mut self, has_down_peers: bool) -> Self {
        self.has_down_peers = has_down_peers;
        self
    }

    /// Returns `true` when PD reported at least one down peer for this region.
    pub fn has_down_peers(&self) -> bool {
        self.has_down_peers
    }

    /// Update the cached leader peer without reallocating the underlying [`metapb::Region`].
    // go: client-go locate.Region.switchWorkLeaderToPeer L2
    pub fn switch_peer(&mut self, leader: Option<metapb::Peer>) {
        self.leader = leader;
    }

    // go: client-go locate.KeyLocation.Contains L2
    /// Returns `true` if `key` falls in `[start_key, end_key)` without cloning key bytes.
    // go: client-go locate.Region.Contains L1
    pub fn contains(&self, key: &Key) -> bool {
        self.contains_bytes(key.into())
    }

    // go: client-go locate.contains L1
    /// Returns `true` if `key` falls in `[start_key, end_key)` without cloning key bytes.
    // go: client-go locate.Region.Contains L1
    pub fn contains_bytes(&self, key: &[u8]) -> bool {
        let start_key = self.start_key_bytes();
        let end_key = self.end_key_bytes();
        key >= start_key && (key < end_key || end_key.is_empty())
    }

    /// Returns true if `key` falls in `(start_key, end_key]` when treated as a range end key.
    ///
    /// An empty `key` represents the unbounded right end of the keyspace and matches only a region
    /// whose own `end_key` is empty.
    // go: client-go locate.Region.ContainsByEnd L1
    pub fn contains_by_end(&self, key: &Key) -> bool {
        self.contains_by_end_bytes(key.into())
    }

    /// Returns true if `key` falls in `(start_key, end_key]` when treated as a range end key.
    // go: client-go locate.Region.ContainsByEnd L1
    pub fn contains_by_end_bytes(&self, key: &[u8]) -> bool {
        if key.is_empty() {
            return self.region.end_key.is_empty();
        }
        let start_key = self.start_key_bytes();
        let end_key = self.end_key_bytes();
        start_key < key && (key <= end_key || end_key.is_empty())
    }

    /// Borrow the region's inclusive start key without allocating.
    // go: client-go locate.Region.StartKey L1
    pub fn start_key_bytes(&self) -> &[u8] {
        &self.region.start_key
    }

    /// Borrow the region's exclusive end key without allocating (empty means `+inf`).
    // go: client-go locate.Region.EndKey L1
    pub fn end_key_bytes(&self) -> &[u8] {
        &self.region.end_key
    }

    pub fn start_key(&self) -> Key {
        self.region.start_key.to_vec().into()
    }

    pub fn end_key(&self) -> Key {
        self.region.end_key.to_vec().into()
    }

    pub fn range(&self) -> (Key, Key) {
        (self.start_key(), self.end_key())
    }

    // go: client-go locate.Region.VerID L1
    pub fn ver_id(&self) -> RegionVerId {
        let region = &self.region;
        let epoch = region.region_epoch.as_ref().unwrap();
        RegionVerId {
            id: region.id,
            conf_ver: epoch.conf_ver,
            ver: epoch.version,
        }
    }

    // go: client-go locate.Region.GetID L1
    pub fn id(&self) -> RegionId {
        self.region.id
    }

    // go: client-go locate.Region.GetLeaderStoreID L2
    pub fn get_store_id(&self) -> Result<StoreId> {
        self.leader
            .as_ref()
            .map(|s| s.store_id)
            .ok_or_else(|| Error::LeaderNotFound {
                region: self.ver_id(),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_meta() -> metapb::Region {
        metapb::Region {
            id: 42,
            start_key: b"a".to_vec(),
            end_key: b"z".to_vec(),
            region_epoch: Some(metapb::RegionEpoch {
                conf_ver: 1,
                version: 2,
            }),
            peers: vec![
                metapb::Peer {
                    id: 10,
                    store_id: 1,
                    ..Default::default()
                },
                metapb::Peer {
                    id: 20,
                    store_id: 2,
                    ..Default::default()
                },
            ],
            ..Default::default()
        }
    }

    #[test]
    fn region_with_leader_shares_arc_across_clone_and_switch_peer() {
        let r1 = RegionWithLeader::new(
            sample_meta(),
            Some(metapb::Peer {
                id: 10,
                store_id: 1,
                ..Default::default()
            }),
        );
        let mut r2 = r1.clone();
        assert!(Arc::ptr_eq(&r1.region, &r2.region));
        assert_eq!(r1.start_key_bytes(), b"a");
        assert_eq!(r1.end_key_bytes(), b"z");
        assert!(r1.contains(&Key::from(b"m".to_vec())));
        assert!(!r1.contains_bytes(b"z"));
        assert!(r1.contains_by_end_bytes(b"z"));
        assert_eq!(r1.get_store_id().unwrap(), 1);

        r2.switch_peer(Some(metapb::Peer {
            id: 20,
            store_id: 2,
            ..Default::default()
        }));
        assert!(Arc::ptr_eq(&r1.region, &r2.region));
        assert_eq!(r2.get_store_id().unwrap(), 2);
        assert_eq!(r1.get_store_id().unwrap(), 1);
    }
}
