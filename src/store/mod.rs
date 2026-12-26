// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

mod batch;
mod client;
mod errors;
pub(crate) mod liveness;
mod request;

use std::cmp::max;
use std::cmp::min;
use std::sync::Arc;

use derive_new::new;
use futures::prelude::*;
use futures::stream::BoxStream;

pub use self::batch::BatchCmd;
pub use self::batch::BatchConfig;
pub use self::batch::BatchConn;
pub(crate) use self::batch::BatchGrpc;
pub use self::batch::BatchRespCmd;
pub use self::batch::EncodedBatchCmd;
pub use self::client::KvClient;
pub use self::client::KvConnect;
pub use self::client::StoreType;
pub use self::client::TikvConnect;
pub use self::errors::HasKeyErrors;
pub use self::errors::HasRegionError;
pub use self::errors::HasRegionErrors;
pub use self::liveness::Liveness;
pub use self::liveness::StoreLiveness;
pub(crate) use self::request::apply_target_to_context;
pub(crate) use self::request::context_store_id;
pub(crate) use self::request::exec_details_wall_time_ns;
pub(crate) use self::request::is_leader_peer;
pub(crate) use self::request::patch_request_source;
pub(crate) use self::request::with_deadline;
pub use self::request::Request;
pub(crate) use self::request::RequestSourceState;
pub(crate) use self::request::READ_TIMEOUT_MEDIUM;
pub(crate) use self::request::READ_TIMEOUT_SHORT;
use crate::pd::PdClient;
use crate::proto::kvrpcpb;
use crate::proto::metapb;
use crate::region::RegionWithLeader;
use crate::BoundRange;
use crate::Key;
use crate::Result;

#[derive(new, Clone)]
pub struct RegionStore {
    pub region_with_leader: RegionWithLeader,
    pub client: Arc<dyn KvClient + Send + Sync>,
    #[new(default)]
    pub store: Option<Arc<metapb::Store>>,
    #[new(default)]
    pub store_address: String,
}

/// The store of one replica, and a connection to it.
#[derive(Clone)]
pub struct PeerStore {
    pub client: Arc<dyn KvClient + Send + Sync>,
    /// `None`: only the address is known.
    pub store: Option<Arc<metapb::Store>>,
    pub address: String,
}

impl PeerStore {
    // go: client-go locate.Store.GetAddr L2
    pub fn address(&self) -> &str {
        self.store
            .as_deref()
            .map_or(self.address.as_str(), |s| s.address.as_str())
    }
}

impl RegionStore {
    pub fn with_store(mut self, store: Arc<metapb::Store>) -> Self {
        self.store = Some(store);
        self
    }

    pub fn with_store_address(mut self, store_address: String) -> Self {
        self.store_address = store_address;
        self
    }

    // go: client-go locate.Store.GetAddr L2
    pub fn store_address(&self) -> &str {
        self.store
            .as_deref()
            .map_or(self.store_address.as_str(), |s| s.address.as_str())
    }

    // go: client-go locate.Store.StoreID L2
    pub fn store_id(&self) -> u64 {
        self.store
            .as_deref()
            .map(|s| s.id)
            .or_else(|| self.region_with_leader.leader.as_ref().map(|p| p.store_id))
            .unwrap_or(0)
    }
}

#[derive(new, Clone)]
pub struct Store {
    pub client: Arc<dyn KvClient + Send + Sync>,
}

// go: client-go transaction.groupSortedMutationsByRegion L2
/// Maps keys to a stream of stores. `key_data` must be sorted in increasing order
pub fn region_stream_for_keys<K, KOut, PdC>(
    key_data: impl Iterator<Item = K> + Send + Sync + 'static,
    pd_client: Arc<PdC>,
) -> BoxStream<'static, Result<(Vec<KOut>, RegionWithLeader)>>
where
    PdC: PdClient,
    K: AsRef<Key> + Into<KOut> + Send + Sync + 'static,
    KOut: Send + Sync + 'static,
{
    pd_client.clone().group_keys_by_region(key_data)
}

#[allow(clippy::type_complexity)]
pub fn region_stream_for_range<PdC: PdClient>(
    range: (Vec<u8>, Vec<u8>),
    pd_client: Arc<PdC>,
) -> BoxStream<'static, Result<((Vec<u8>, Vec<u8>), RegionWithLeader)>> {
    let bnd_range = if range.1.is_empty() {
        BoundRange::range_from(range.0.clone().into())
    } else {
        BoundRange::from(range.clone())
    };
    pd_client
        .regions_for_range(bnd_range)
        .map_ok(move |region| {
            let region_range = region.range();
            let result_range = range_intersection(
                region_range,
                (range.0.clone().into(), range.1.clone().into()),
            );
            ((result_range.0.into(), result_range.1.into()), region)
        })
        .boxed()
}

/// The range used for request should be the intersection of `region_range` and `range`.
fn range_intersection(region_range: (Key, Key), range: (Key, Key)) -> (Key, Key) {
    let (lower, upper) = region_range;
    let up = if upper.is_empty() {
        range.1
    } else if range.1.is_empty() {
        upper
    } else {
        min(upper, range.1)
    };
    (max(lower, range.0), up)
}

pub fn region_stream_for_ranges<PdC: PdClient>(
    ranges: Vec<kvrpcpb::KeyRange>,
    pd_client: Arc<PdC>,
) -> BoxStream<'static, Result<(Vec<kvrpcpb::KeyRange>, RegionWithLeader)>> {
    pd_client.clone().group_ranges_by_region(ranges)
}
