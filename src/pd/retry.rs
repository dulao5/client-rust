// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

//! A utility module for managing and retrying PD requests.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use async_trait::async_trait;
use tokio::sync::RwLock;
use tokio::time::sleep;

use crate::internal_err;
use crate::metrics;
use crate::metrics::PdCmd;
use crate::pd::Cluster;
use crate::pd::Connection;
use crate::proto::keyspacepb;
use crate::proto::metapb;
use crate::proto::pdpb::Timestamp;
use crate::proto::pdpb::{self};
use crate::proto::resource_manager;
use crate::region::RegionId;
use crate::region::RegionWithLeader;
use crate::region::StoreId;
use crate::stats::pd_stats;
use crate::Error;
use crate::Result;
use crate::SecurityManager;

// FIXME: these numbers and how they are used are all just cargo-culted in, there
// may be more optimal values.
const RECONNECT_INTERVAL_SEC: u64 = 1;
/// Try reconnecting once per failed PD RPC (`try_connect_leader` already probes all cluster
/// members with `self.timeout`). Retries across repeated PD unavailability are driven by the
/// caller's `BackoffType::PdRpc` budget (`client-go` `BoPDRPC`).
const MAX_REQUEST_COUNT: usize = 1;
const LEADER_CHANGE_RETRY: usize = 10;

#[async_trait]
pub trait RetryClientTrait: Send + Sync {
    // These get_* functions will try multiple times to make a request, reconnecting as necessary.
    // It does not know about encoding. Caller should take care of it.
    async fn get_region(self: Arc<Self>, key: Vec<u8>) -> Result<RegionWithLeader>;

    async fn get_prev_region(self: Arc<Self>, key: Vec<u8>) -> Result<RegionWithLeader>;

    async fn get_region_by_id(self: Arc<Self>, region_id: RegionId) -> Result<RegionWithLeader>;

    // go: pd/client pd.client.ScanRegions L2
    async fn scan_regions(
        self: Arc<Self>,
        _start_key: Vec<u8>,
        _end_key: Vec<u8>,
        _limit: i32,
    ) -> Result<Vec<RegionWithLeader>> {
        Err(Error::Unimplemented)
    }

    // go: pd/client pd.client.BatchScanRegions L2
    async fn batch_scan_regions(
        self: Arc<Self>,
        _ranges: Vec<pdpb::KeyRange>,
        _limit: i32,
        _contain_all_key_range: bool,
        _need_buckets: bool,
    ) -> Result<Vec<RegionWithLeader>> {
        Err(Error::Unimplemented)
    }

    async fn get_store(self: Arc<Self>, id: StoreId) -> Result<Option<metapb::Store>>;

    async fn get_all_stores(self: Arc<Self>) -> Result<Vec<metapb::Store>>;

    async fn get_timestamp(self: Arc<Self>) -> Result<Timestamp>;

    async fn get_timestamp_silent(self: Arc<Self>) -> Result<Timestamp>;

    async fn update_safepoint(self: Arc<Self>, safepoint: u64) -> Result<u64>;

    async fn get_external_timestamp(self: Arc<Self>) -> Result<u64>;

    async fn load_keyspace(&self, keyspace: &str) -> Result<keyspacepb::KeyspaceMeta>;
}
struct ReconnectState {
    last_connected: Instant,
    last_failed: Option<(Instant, String)>,
}

/// Client for communication with a PD cluster. Has the facility to reconnect to the cluster.
pub struct RetryClient<Cl = Cluster> {
    // Current active cluster handle; callers clone the `Arc` under a short read lock and drop the
    // guard before awaiting any RPC so in-flight RPCs never block concurrent RPCs or reconnects.
    cluster: RwLock<Arc<Cl>>,
    // Serializes reconnect probes and coalesces concurrent callers behind an in-flight attempt.
    reconnect_state: tokio::sync::Mutex<ReconnectState>,
    cluster_id: u64,
    connection: Connection,
    http_client: super::http::PdHttpClient,
    timeout: Duration,
}

impl<Cl> RetryClient<Cl> {
    /// Return the PD cluster ID captured during initial cluster connection.
    pub fn cluster_id(&self) -> u64 {
        self.cluster_id
    }

    pub(crate) fn security_mgr(&self) -> &Arc<SecurityManager> {
        self.connection.security_mgr()
    }
}

#[cfg(test)]
impl<Cl> RetryClient<Cl> {
    pub fn new_with_cluster(
        security_mgr: Arc<SecurityManager>,
        timeout: Duration,
        cluster: Cl,
    ) -> RetryClient<Cl> {
        let connection = Connection::new(security_mgr);
        RetryClient {
            cluster: RwLock::new(Arc::new(cluster)),
            reconnect_state: tokio::sync::Mutex::new(ReconnectState {
                last_connected: Instant::now(),
                last_failed: None,
            }),
            cluster_id: 0,
            connection,
            http_client: super::http::PdHttpClient::new(),
            timeout,
        }
    }

    pub fn with_cluster_id(mut self, cluster_id: u64) -> Self {
        self.cluster_id = cluster_id;
        self
    }
}

/// The sleep after the `attempt`-th failed PD request: 10 ms, doubled, at most
/// RECONNECT_INTERVAL_SEC (the attempts span about 4 s in all).
fn retry_backoff(attempt: usize) -> Duration {
    Duration::from_millis(10u64 << attempt.min(10)).min(Duration::from_secs(RECONNECT_INTERVAL_SEC))
}

// The leader-change retry loop shared by `retry_core!` and `retry_uncounted!`.
macro_rules! retry_loop {
    ($self: ident, $tag: literal, $call: expr) => {{
        let stats = pd_stats($tag);
        async {
            let mut last_err = Ok(());
            for attempt in 0..LEADER_CHANGE_RETRY {
                let res = $call;

                match stats.done(res) {
                    Ok(r) => return Ok(r),
                    Err(e) => last_err = Err(e),
                }

                let mut reconnect_count = MAX_REQUEST_COUNT;
                while let Err(e) = $self.reconnect(RECONNECT_INTERVAL_SEC).await {
                    reconnect_count -= 1;
                    if reconnect_count == 0 {
                        return Err(e);
                    }
                    sleep(Duration::from_secs(RECONNECT_INTERVAL_SEC)).await;
                }
                // Wait before the next attempt. `reconnect` does nothing within
                // RECONNECT_INTERVAL_SEC of the last reconnect, so without a sleep a burst of
                // failures (a broken TSO stream) used up all attempts in milliseconds and
                // reached the caller (tidb-rs weekly build, wide_rows). client-go's PD client
                // retries with a backoff too.
                if attempt + 1 < LEADER_CHANGE_RETRY {
                    sleep(retry_backoff(attempt)).await;
                }
            }

            last_err?;
            unreachable!();
        }
        .await
    }};
}

macro_rules! retry_core {
    ($self: ident, $tag: literal, $cmd: expr, $call: expr) => {{
        // PD client's `cmdDuration` / `cmdFailedDuration`: the whole call, retries included.
        let start = Instant::now();
        let result = retry_loop!($self, $tag, $call);
        metrics::pd_cmd($cmd, start.elapsed(), result.is_ok());
        result
    }};
}

macro_rules! retry {
    ($self: ident, $tag: literal, $cmd: expr, |$cluster: ident| $call: expr) => {{
        retry_core!($self, $tag, $cmd, {
            // Clone `Arc<Cl>` and drop the read guard before `.await` so in-flight PD RPCs
            // never block concurrent RPCs or `reconnect()`.
            let $cluster = Arc::clone(&*$self.cluster.read().await);
            $call.await
        })
    }};
}

// `retry!` for PD commands the Go PD client records no `cmdDuration` for.
macro_rules! retry_uncounted {
    ($self: ident, $tag: literal, |$cluster: ident| $call: expr) => {{
        retry_loop!($self, $tag, {
            let $cluster = Arc::clone(&*$self.cluster.read().await);
            $call.await
        })
    }};
}

impl RetryClient<Cluster> {
    pub async fn connect(
        endpoints: &[String],
        security_mgr: Arc<SecurityManager>,
        timeout: Duration,
    ) -> Result<RetryClient> {
        Self::connect_with_retry(
            endpoints,
            security_mgr,
            timeout,
            crate::config::DEFAULT_PD_INIT_MAX_RETRIES,
            crate::config::DEFAULT_PD_INIT_RETRY_INTERVAL,
        )
        .await
    }

    // go: client-go tikv.NewPDClient L3
    // go: pd/client servicediscovery.pdServiceDiscovery.Init L2
    pub async fn connect_with_retry(
        endpoints: &[String],
        security_mgr: Arc<SecurityManager>,
        timeout: Duration,
        max_retries: usize,
        retry_interval: Duration,
    ) -> Result<RetryClient> {
        Self::connect_with_retry_and_max_decoding_message_size(
            endpoints,
            security_mgr,
            timeout,
            max_retries,
            retry_interval,
            crate::Config::default().grpc_max_decoding_message_size,
        )
        .await
    }

    pub async fn connect_with_retry_and_max_decoding_message_size(
        endpoints: &[String],
        security_mgr: Arc<SecurityManager>,
        timeout: Duration,
        max_retries: usize,
        retry_interval: Duration,
        max_decoding_message_size: usize,
    ) -> Result<RetryClient> {
        let connection =
            Connection::new(security_mgr).with_max_decoding_message_size(max_decoding_message_size);
        let connected = connection
            .connect_cluster_with_retry(endpoints, timeout, max_retries, retry_interval)
            .await?;
        let cluster_id = connected.id();
        let cluster = RwLock::new(Arc::new(connected));
        let reconnect_state = tokio::sync::Mutex::new(ReconnectState {
            last_connected: Instant::now(),
            last_failed: None,
        });
        Ok(RetryClient {
            cluster,
            reconnect_state,
            cluster_id,
            connection,
            http_client: super::http::PdHttpClient::new(),
            timeout,
        })
    }

    // go: pd/client http.client.GetMinResolvedTSByStoresIDs L2
    pub(crate) async fn get_min_resolved_ts_by_stores_ids(
        &self,
        store_ids: &[u64],
    ) -> Result<(u64, std::collections::HashMap<u64, u64>)> {
        let urls = self.http_urls().await;
        self.http_client
            .get_min_resolved_ts_by_stores_ids(
                &urls,
                self.connection.security_mgr().as_ref(),
                self.timeout,
                store_ids,
            )
            .await
    }

    /// Return PD member HTTP client URLs ordered with the current leader first, followed by
    /// other cluster members (deduplicated, 0 network RPCs).
    pub(crate) async fn http_urls(&self) -> Vec<String> {
        let cluster = Arc::clone(&*self.cluster.read().await);
        cluster.http_urls()
    }

    /// Fetch the current PD member list from the PD cluster, reconnecting on transient failures.
    pub(crate) async fn get_members(self: Arc<Self>) -> Result<pdpb::GetMembersResponse> {
        retry_uncounted!(self, "get_members", |cluster| async {
            cluster.get_members(self.timeout).await
        })
    }

    /// Fetch all stores from PD, optionally asking PD to exclude tombstone stores.
    pub(crate) async fn get_all_stores_with_options(
        self: Arc<Self>,
        exclude_tombstone: bool,
    ) -> Result<Vec<metapb::Store>> {
        retry!(
            self,
            "get_all_stores",
            PdCmd::GetAllStores,
            |cluster| async {
                cluster
                    .get_all_stores_with_options(exclude_tombstone, self.timeout)
                    .await
                    .map(|resp| resp.stores)
            }
        )
    }

    /// List resource groups from PD's `ResourceManager` service (`WithRUStats = false`).
    pub(crate) async fn list_resource_groups(
        self: Arc<Self>,
    ) -> Result<Vec<resource_manager::ResourceGroup>> {
        let stats = pd_stats("list_resource_groups");
        let mut last_err = Ok(());
        for attempt in 0..LEADER_CHANGE_RETRY {
            let res = {
                let cluster = Arc::clone(&*self.cluster.read().await);
                cluster.list_resource_groups(self.timeout).await
            };
            match stats.done(res) {
                Ok(groups) => return Ok(groups),
                Err(e) if is_unimplemented_error(&e) => return Err(e),
                Err(e) => last_err = Err(e),
            }

            let mut reconnect_count = MAX_REQUEST_COUNT;
            while let Err(e) = self.reconnect(RECONNECT_INTERVAL_SEC).await {
                reconnect_count -= 1;
                if reconnect_count == 0 {
                    return Err(e);
                }
                sleep(Duration::from_secs(RECONNECT_INTERVAL_SEC)).await;
            }
            if attempt + 1 < LEADER_CHANGE_RETRY {
                sleep(retry_backoff(attempt)).await;
            }
        }
        last_err?;
        unreachable!();
    }
}

#[async_trait]
impl RetryClientTrait for RetryClient<Cluster> {
    // These get_* functions will try multiple times to make a request, reconnecting as necessary.
    // It does not know about encoding. Caller should take care of it.
    // go: client-go util.InterceptedPDClient.GetRegion L2
    async fn get_region(self: Arc<Self>, key: Vec<u8>) -> Result<RegionWithLeader> {
        let _pd_wait = crate::util::exec_details::PdWaitGuard::new();
        retry!(self, "get_region", PdCmd::GetRegion, |cluster| {
            let key = key.clone();
            async {
                cluster
                    .get_region(key.clone(), self.timeout)
                    .await
                    .and_then(|resp| {
                        region_from_response(resp, || Error::RegionForKeyNotFound { key })
                    })
            }
        })
    }

    // go: client-go util.InterceptedPDClient.GetPrevRegion L2
    async fn get_prev_region(self: Arc<Self>, key: Vec<u8>) -> Result<RegionWithLeader> {
        let _pd_wait = crate::util::exec_details::PdWaitGuard::new();
        retry!(self, "get_prev_region", PdCmd::GetPrevRegion, |cluster| {
            let key = key.clone();
            async {
                cluster
                    .get_prev_region(key.clone(), self.timeout)
                    .await
                    .and_then(|resp| {
                        region_from_response(resp, || Error::RegionForKeyNotFound { key })
                    })
            }
        })
    }

    // go: client-go util.InterceptedPDClient.GetRegionByID L2
    async fn get_region_by_id(self: Arc<Self>, region_id: RegionId) -> Result<RegionWithLeader> {
        let _pd_wait = crate::util::exec_details::PdWaitGuard::new();
        // PD returning an empty `region` field is a valid answer that the region ID no longer
        // exists (e.g. merged away), not a PD transport/leader failure. Do not retry or
        // reconnect PD on it, matching client-go `RegionCache.loadRegionByID`
        // (`internal/locate/region_cache.go:2210-2212`).
        let resp = retry!(
            self,
            "get_region_by_id",
            PdCmd::GetRegionById,
            |cluster| async { cluster.get_region_by_id(region_id, self.timeout).await }
        )?;
        region_from_response(resp, || Error::RegionNotFoundInResponse { region_id })
    }

    // go: pd/client pd.client.ScanRegions L2
    // go: client-go util.InterceptedPDClient.ScanRegions L2
    async fn scan_regions(
        self: Arc<Self>,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        limit: i32,
    ) -> Result<Vec<RegionWithLeader>> {
        let _pd_wait = crate::util::exec_details::PdWaitGuard::new();
        let timeout = self.timeout;
        let resp = retry!(self, "scan_regions", PdCmd::ScanRegions, |cluster| {
            let start_key = start_key.clone();
            let end_key = end_key.clone();
            async move {
                cluster
                    .scan_regions(start_key, end_key, limit, timeout)
                    .await
            }
        })?;
        Ok(regions_from_scan_response(resp))
    }

    // go: pd/client pd.client.BatchScanRegions L2
    async fn batch_scan_regions(
        self: Arc<Self>,
        ranges: Vec<pdpb::KeyRange>,
        limit: i32,
        contain_all_key_range: bool,
        need_buckets: bool,
    ) -> Result<Vec<RegionWithLeader>> {
        // Deliberately not wrapped in `PdWaitGuard`: client-go's `InterceptedPDClient` does not
        // override `BatchScanRegions`, so only the `scan_regions` fallback counts toward
        // `WaitPDRespDuration`.
        let stats = pd_stats("batch_scan_regions");
        let start = Instant::now();
        let result = async {
            let mut last_err = Ok(());
            for attempt in 0..LEADER_CHANGE_RETRY {
                let res = {
                    let cluster = Arc::clone(&*self.cluster.read().await);
                    cluster
                        .batch_scan_regions(
                            ranges.clone(),
                            limit,
                            contain_all_key_range,
                            need_buckets,
                            self.timeout,
                        )
                        .await
                };
                match stats.done(res) {
                    Ok(r) => return Ok(r),
                    // Do not reconnect or sleep when PD does not support BatchScanRegions; the
                    // caller immediately falls back to ScanRegions.
                    Err(e) if is_unimplemented_error(&e) => return Err(e),
                    Err(e) => last_err = Err(e),
                }

                let mut reconnect_count = MAX_REQUEST_COUNT;
                while let Err(e) = self.reconnect(RECONNECT_INTERVAL_SEC).await {
                    reconnect_count -= 1;
                    if reconnect_count == 0 {
                        return Err(e);
                    }
                    sleep(Duration::from_secs(RECONNECT_INTERVAL_SEC)).await;
                }
                if attempt + 1 < LEADER_CHANGE_RETRY {
                    sleep(retry_backoff(attempt)).await;
                }
            }
            last_err?;
            unreachable!();
        }
        .await;
        metrics::pd_cmd(PdCmd::BatchScanRegions, start.elapsed(), result.is_ok());
        result.map(regions_from_batch_scan_response)
    }

    // go: client-go util.InterceptedPDClient.GetStore L2
    async fn get_store(self: Arc<Self>, id: StoreId) -> Result<Option<metapb::Store>> {
        let _pd_wait = crate::util::exec_details::PdWaitGuard::new();
        let stats = pd_stats("get_store");
        let start = Instant::now();
        let result = async {
            let mut last_err = Ok(());
            for attempt in 0..LEADER_CHANGE_RETRY {
                let cluster = Arc::clone(&*self.cluster.read().await);
                let res = cluster
                    .get_store(id, self.timeout)
                    .await
                    .and_then(|resp| handle_store_response(id, resp));

                match stats.done(res) {
                    Ok(r) => return Ok(r),
                    // Store-not-found is a permanent PD response (not a transient leader/transport
                    // error); return immediately without reconnecting or sleeping.
                    Err(e) if is_store_not_found_error(&e) => return Err(e),
                    Err(e) => last_err = Err(e),
                }

                let mut reconnect_count = MAX_REQUEST_COUNT;
                while let Err(e) = self.reconnect(RECONNECT_INTERVAL_SEC).await {
                    reconnect_count -= 1;
                    if reconnect_count == 0 {
                        return Err(e);
                    }
                    sleep(Duration::from_secs(RECONNECT_INTERVAL_SEC)).await;
                }
                if attempt + 1 < LEADER_CHANGE_RETRY {
                    sleep(retry_backoff(attempt)).await;
                }
            }
            last_err?;
            unreachable!();
        }
        .await;
        metrics::pd_cmd(PdCmd::GetStore, start.elapsed(), result.is_ok());
        result
    }

    async fn get_all_stores(self: Arc<Self>) -> Result<Vec<metapb::Store>> {
        retry!(
            self,
            "get_all_stores",
            PdCmd::GetAllStores,
            |cluster| async {
                cluster
                    .get_all_stores(self.timeout)
                    .await
                    .map(|resp| resp.stores)
            }
        )
    }

    // go: client-go util.InterceptedPDClient.GetTS L2
    async fn get_timestamp(self: Arc<Self>) -> Result<Timestamp> {
        let _pd_wait = crate::util::exec_details::PdWaitGuard::new();
        retry!(self, "get_timestamp", PdCmd::Tso, |cluster| cluster
            .get_timestamp())
    }

    // go: client-go util.InterceptedPDClient.GetTSAsync L2
    async fn get_timestamp_silent(self: Arc<Self>) -> Result<Timestamp> {
        let _pd_wait = crate::util::exec_details::PdWaitGuard::new();
        retry!(self, "get_timestamp", PdCmd::Tso, |cluster| cluster
            .get_timestamp_silent())
    }

    async fn update_safepoint(self: Arc<Self>, safepoint: u64) -> Result<u64> {
        retry!(
            self,
            "update_gc_safepoint",
            PdCmd::UpdateGcSafePoint,
            |cluster| async {
                cluster
                    .update_safepoint(safepoint, self.timeout)
                    .await
                    .map(|resp| resp.new_safe_point)
            }
        )
    }

    // go: pd/client pd.client.GetExternalTimestamp L2 (Go sends one RPC and fails at once; this
    // reconnects on PD errors like the other PD calls, so a persistent "not leader" or
    // cluster-id mismatch surfaces only after the retry budget, about 5 s or more)
    async fn get_external_timestamp(self: Arc<Self>) -> Result<u64> {
        // The Go PD client observes no `cmdDuration` for GetExternalTimestamp.
        retry_uncounted!(self, "get_external_timestamp", |cluster| async {
            cluster
                .get_external_timestamp(self.timeout)
                .await
                .map(|resp| resp.timestamp)
        })
    }

    async fn load_keyspace(&self, keyspace: &str) -> Result<keyspacepb::KeyspaceMeta> {
        retry!(
            self,
            "load_keyspace",
            PdCmd::LoadKeyspace,
            |cluster| async { cluster.load_keyspace(keyspace, self.timeout).await }
        )
    }
}

impl fmt::Debug for RetryClient {
    fn fmt(&self, fmt: &mut fmt::Formatter) -> fmt::Result {
        fmt.debug_struct("pd::RetryClient")
            .field("timeout", &self.timeout)
            .finish()
    }
}

/// Returns `true` when PD does not support an RPC (gRPC `Unimplemented` or [`Error::Unimplemented`]).
pub(crate) fn is_unimplemented_error(err: &Error) -> bool {
    matches!(err, Error::Unimplemented)
        || matches!(err, Error::GrpcAPI(status) if status.code() == tonic::Code::Unimplemented)
}

// go: pd/client pd.handleStoreResponse L1
fn handle_store_response(
    id: StoreId,
    resp: pdpb::GetStoreResponse,
) -> Result<Option<metapb::Store>> {
    let store = resp
        .store
        .ok_or_else(|| internal_err!("store {} not found in response", id))?;
    if store.node_state == metapb::NodeState::Removed as i32 {
        return Ok(None);
    }
    Ok(Some(store))
}

// go: client-go locate.isStoreNotFoundError L1
pub(crate) fn is_store_not_found_error(err: &Error) -> bool {
    if matches!(
        err,
        Error::GrpcAPI(status) if status.code() == tonic::Code::NotFound
    ) {
        return true;
    }
    let msg = err.to_string();
    ((msg.contains("invalid store ID") || msg.contains("store ")) && msg.contains("not found"))
        || msg.contains("not found in response")
}

fn normalize_leader(leader: Option<metapb::Peer>) -> Option<metapb::Peer> {
    leader.filter(|p| p.id != 0 || p.store_id != 0)
}

// go: client-go locate.isSamePeer L1
fn is_same_peer(lhs: &metapb::Peer, rhs: &metapb::Peer) -> bool {
    lhs.id == rhs.id && lhs.store_id == rhs.store_id
}

// go: client-go locate.newRegion L2
// Mirror `internal/locate/region_cache.go:392-428`: record `has_down_peers` (so
// `CachedRegion::new` sets `NEED_EXPIRE_AFTER_TTL`) and filter PD-reported down peers out
// of `region.peers` whenever at least one healthy peer remains.
fn build_region_with_leader(
    mut region: metapb::Region,
    leader: Option<metapb::Peer>,
    down_peers: &[pdpb::PeerStats],
) -> RegionWithLeader {
    let mut leader = normalize_leader(leader);
    let has_down_peers = !down_peers.is_empty();
    if has_down_peers && !region.peers.is_empty() {
        let is_down = |peer: &metapb::Peer| {
            down_peers
                .iter()
                .filter_map(|dp| dp.peer.as_ref())
                .any(|dp| is_same_peer(dp, peer))
        };
        let available: Vec<metapb::Peer> = region
            .peers
            .iter()
            .filter(|peer| !is_down(peer))
            .cloned()
            .collect();
        let first_selectable_voter = available
            .iter()
            .find(|peer| !peer.is_witness && peer.role != metapb::PeerRole::Learner as i32)
            .cloned();
        if let Some(fallback_leader) = first_selectable_voter {
            if leader.as_ref().is_some_and(is_down) {
                // Mirror `client-go` `newRegion` (`region_cache.go:375, 422`): when the reported
                // leader is filtered out as down, fall back to the first remaining selectable voter.
                leader = Some(fallback_leader);
            }
            region.peers = available;
        }
    }
    RegionWithLeader::new(region, leader).with_down_peers(has_down_peers)
}

fn regions_from_pb_regions(regions: Vec<pdpb::Region>) -> Vec<RegionWithLeader> {
    regions
        .into_iter()
        .filter_map(|r| {
            let region = r.region?;
            Some(build_region_with_leader(region, r.leader, &r.down_peers).with_buckets(r.buckets))
        })
        .collect()
}

// go: pd/client pd.handleRegionsResponse L2
fn regions_from_scan_response(resp: pdpb::ScanRegionsResponse) -> Vec<RegionWithLeader> {
    if resp.regions.is_empty() {
        let mut leaders = resp.leaders.into_iter();
        resp.region_metas
            .into_iter()
            .map(|region| RegionWithLeader::new(region, normalize_leader(leaders.next())))
            .collect()
    } else {
        regions_from_pb_regions(resp.regions)
    }
}

// go: pd/client pd.handleBatchRegionsResponse L2
fn regions_from_batch_scan_response(resp: pdpb::BatchScanRegionsResponse) -> Vec<RegionWithLeader> {
    regions_from_pb_regions(resp.regions)
}

fn region_from_response(
    mut resp: pdpb::GetRegionResponse,
    err: impl FnOnce() -> Error,
) -> Result<RegionWithLeader> {
    let region = resp.region.take().ok_or_else(err)?;
    Ok(
        build_region_with_leader(region, resp.leader.take(), &resp.down_peers)
            .with_buckets(resp.buckets.take()),
    )
}

// A node-like thing that can be connected to.
#[async_trait]
trait Reconnect {
    type Cl;
    async fn reconnect(&self, interval_sec: u64) -> Result<()>;
}

// go: pd/client servicediscovery.pdServiceDiscovery.ScheduleCheckMemberChanged L2
#[async_trait]
impl Reconnect for RetryClient<Cluster> {
    type Cl = Cluster;

    async fn reconnect(&self, interval_sec: u64) -> Result<()> {
        let reconnect_begin = Instant::now();
        let mut state = self.reconnect_state.lock().await;
        // If `last_connected + interval_sec` is larger or equal than `reconnect_begin`,
        // a concurrent reconnect just succeeded while this task waited for the lock.
        if reconnect_begin <= state.last_connected + Duration::from_secs(interval_sec) {
            return Ok(());
        }
        // Coalesce concurrent waiters behind a reconnect that already failed after this task
        // entered `reconnect()`, preventing background store refreshes and foreground TSO calls
        // from stacking redundant full-timeout probes while PD is hung.
        if let Some((failed_at, ref msg)) = state.last_failed {
            if failed_at >= reconnect_begin {
                return Err(Error::PdClientError(msg.clone()));
            }
        }
        let current = Arc::clone(&*self.cluster.read().await);
        match self.connection.reconnect(&current, self.timeout).await {
            Ok(next) => {
                *self.cluster.write().await = Arc::new(next);
                self.http_client.reset().await;
                state.last_connected = Instant::now();
                state.last_failed = None;
                Ok(())
            }
            Err(err) => {
                state.last_failed = Some((Instant::now(), err.to_string()));
                Err(err)
            }
        }
    }
}

#[cfg(test)]
mod test {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::sync::Mutex;

    use futures::executor;
    use futures::future::ready;

    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn test_reconnect() {
        struct MockClient {
            reconnect_count: AtomicUsize,
            cluster: RwLock<Arc<()>>,
        }

        #[async_trait]
        impl Reconnect for MockClient {
            type Cl = ();

            async fn reconnect(&self, _: u64) -> Result<()> {
                self.reconnect_count
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                // Not actually unimplemented, we just don't care about the error.
                Err(Error::Unimplemented)
            }
        }

        async fn retry_err(client: Arc<MockClient>) -> Result<()> {
            retry!(client, "test", PdCmd::GetRegion, |_c| ready(Err(
                internal_err!("whoops")
            )))
        }

        async fn retry_ok(client: Arc<MockClient>) -> Result<()> {
            retry!(client, "test", PdCmd::GetRegion, |_c| ready(
                Ok::<_, Error>(())
            ))
        }

        executor::block_on(async {
            let client = Arc::new(MockClient {
                reconnect_count: AtomicUsize::new(0),
                cluster: RwLock::new(Arc::new(())),
            });

            assert!(retry_err(client.clone()).await.is_err());
            assert_eq!(
                client
                    .reconnect_count
                    .load(std::sync::atomic::Ordering::SeqCst),
                MAX_REQUEST_COUNT
            );

            client
                .reconnect_count
                .store(0, std::sync::atomic::Ordering::SeqCst);
            assert!(retry_ok(client.clone()).await.is_ok());
            assert_eq!(
                client
                    .reconnect_count
                    .load(std::sync::atomic::Ordering::SeqCst),
                0
            );
        })
    }

    // Paused time: the retries now sleep between attempts.
    #[tokio::test(start_paused = true)]
    async fn test_retry() {
        struct MockClient {
            cluster: RwLock<Arc<AtomicUsize>>,
        }

        #[async_trait]
        impl Reconnect for MockClient {
            type Cl = Mutex<usize>;

            async fn reconnect(&self, _: u64) -> Result<()> {
                Ok(())
            }
        }

        async fn retry_max_err(
            client: Arc<MockClient>,
            max_retries: Arc<AtomicUsize>,
        ) -> Result<()> {
            retry!(client, "test", PdCmd::GetRegion, |c| {
                c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);

                let max_retries = max_retries.fetch_sub(1, Ordering::SeqCst) - 1;
                if max_retries == 0 {
                    ready(Ok(()))
                } else {
                    ready(Err(internal_err!("whoops")))
                }
            })
        }

        async fn retry_max_ok(
            client: Arc<MockClient>,
            max_retries: Arc<AtomicUsize>,
        ) -> Result<()> {
            retry!(client, "test", PdCmd::GetRegion, |c| {
                c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);

                let max_retries = max_retries.fetch_sub(1, Ordering::SeqCst) - 1;
                if max_retries == 0 {
                    ready(Ok(()))
                } else {
                    ready(Err(internal_err!("whoops")))
                }
            })
        }

        {
            let client = Arc::new(MockClient {
                cluster: RwLock::new(Arc::new(AtomicUsize::new(0))),
            });
            let max_retries = Arc::new(AtomicUsize::new(1000));

            assert!(retry_max_err(client.clone(), max_retries).await.is_err());
            assert_eq!(
                client.cluster.read().await.load(Ordering::SeqCst),
                LEADER_CHANGE_RETRY
            );

            let client = Arc::new(MockClient {
                cluster: RwLock::new(Arc::new(AtomicUsize::new(0))),
            });
            let max_retries = Arc::new(AtomicUsize::new(2));

            assert!(retry_max_ok(client.clone(), max_retries).await.is_ok());
            assert_eq!(client.cluster.read().await.load(Ordering::SeqCst), 2);
        }
    }

    #[tokio::test]
    async fn test_get_region_by_id_not_found_does_not_retry_or_reconnect() {
        use std::convert::Infallible;
        use std::task::Context;
        use std::task::Poll;

        use tonic::codegen::http;
        use tonic::codegen::Body;
        use tonic::codegen::BoxFuture;
        use tonic::codegen::Service;
        use tonic::codegen::StdError;
        use tonic::server::NamedService;
        use tonic::server::UnaryService;
        use tonic::transport::server::TcpIncoming;
        use tonic::transport::Server;

        #[derive(Clone)]
        struct MissingRegionPd {
            addr: String,
            get_members_calls: Arc<AtomicUsize>,
            get_region_by_id_calls: Arc<AtomicUsize>,
        }

        impl NamedService for MissingRegionPd {
            const NAME: &'static str = "pdpb.PD";
        }

        struct GetMembersSvc(String, Arc<AtomicUsize>);
        impl UnaryService<pdpb::GetMembersRequest> for GetMembersSvc {
            type Response = pdpb::GetMembersResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(&mut self, _req: tonic::Request<pdpb::GetMembersRequest>) -> Self::Future {
                self.1.fetch_add(1, Ordering::SeqCst);
                let member = pdpb::Member {
                    member_id: 1,
                    client_urls: vec![self.0.clone()],
                    ..Default::default()
                };
                futures::future::ready(Ok(tonic::Response::new(pdpb::GetMembersResponse {
                    header: Some(pdpb::ResponseHeader {
                        cluster_id: 42,
                        ..Default::default()
                    }),
                    members: vec![member.clone()],
                    leader: Some(member),
                    ..Default::default()
                })))
            }
        }

        struct GetRegionByIdSvc(Arc<AtomicUsize>);
        impl UnaryService<pdpb::GetRegionByIdRequest> for GetRegionByIdSvc {
            type Response = pdpb::GetRegionResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(&mut self, _req: tonic::Request<pdpb::GetRegionByIdRequest>) -> Self::Future {
                self.0.fetch_add(1, Ordering::SeqCst);
                // Healthy PD response for a merged-away region: header ok, region is None.
                futures::future::ready(Ok(tonic::Response::new(pdpb::GetRegionResponse {
                    header: Some(pdpb::ResponseHeader {
                        cluster_id: 42,
                        ..Default::default()
                    }),
                    region: None,
                    leader: None,
                    ..Default::default()
                })))
            }
        }

        impl<B> Service<http::Request<B>> for MissingRegionPd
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
                let addr = self.addr.clone();
                let members = self.get_members_calls.clone();
                let by_id = self.get_region_by_id_calls.clone();
                Box::pin(async move {
                    let resp = match path.as_str() {
                        "/pdpb.PD/GetMembers" => {
                            let mut grpc =
                                tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                            grpc.unary(GetMembersSvc(addr, members), req).await
                        }
                        "/pdpb.PD/GetRegionByID" => {
                            let mut grpc =
                                tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                            grpc.unary(GetRegionByIdSvc(by_id), req).await
                        }
                        other => panic!("unexpected PD path: {other}"),
                    };
                    Ok(resp)
                })
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let endpoint = format!("{addr}");
        let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
        let get_members_calls = Arc::new(AtomicUsize::new(0));
        let get_region_by_id_calls = Arc::new(AtomicUsize::new(0));
        let server = tokio::spawn(
            Server::builder()
                .add_service(MissingRegionPd {
                    addr: endpoint.clone(),
                    get_members_calls: get_members_calls.clone(),
                    get_region_by_id_calls: get_region_by_id_calls.clone(),
                })
                .serve_with_incoming(incoming),
        );

        let client = Arc::new(
            RetryClient::connect(
                &[endpoint],
                Arc::new(SecurityManager::default()),
                Duration::from_secs(5),
            )
            .await
            .unwrap(),
        );
        let members_after_connect = get_members_calls.load(Ordering::SeqCst);
        assert_eq!(client.cluster_id(), 42);
        assert_eq!(
            RetryClient::new_with_cluster(
                Arc::new(SecurityManager::default()),
                Duration::from_secs(1),
                (),
            )
            .with_cluster_id(777)
            .cluster_id(),
            777
        );

        let start = Instant::now();
        let err = client.get_region_by_id(470).await.unwrap_err();
        let elapsed = start.elapsed();

        server.abort();

        assert!(
            matches!(err, Error::RegionNotFoundInResponse { region_id: 470 }),
            "expected RegionNotFoundInResponse(470), got {err:?}"
        );
        assert_eq!(
            get_region_by_id_calls.load(Ordering::SeqCst),
            1,
            "missing region ID must not be retried"
        );
        assert_eq!(
            get_members_calls.load(Ordering::SeqCst),
            members_after_connect,
            "missing region ID must not trigger PD reconnects"
        );
        assert!(
            elapsed < Duration::from_secs(1),
            "missing region ID must fail immediately without retry backoff, took {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn test_scan_regions_and_batch_scan_regions_wire_and_unimplemented_fast_fail() {
        use std::convert::Infallible;
        use std::task::Context;
        use std::task::Poll;

        use tonic::codegen::http;
        use tonic::codegen::Body;
        use tonic::codegen::BoxFuture;
        use tonic::codegen::Service;
        use tonic::codegen::StdError;
        use tonic::server::NamedService;
        use tonic::server::UnaryService;
        use tonic::transport::server::TcpIncoming;
        use tonic::transport::Server;

        #[derive(Clone)]
        struct ScanMockPd {
            addr: String,
            get_members_calls: Arc<AtomicUsize>,
            scan_calls: Arc<AtomicUsize>,
            batch_scan_calls: Arc<AtomicUsize>,
            use_legacy_scan_fields: Arc<std::sync::atomic::AtomicBool>,
            batch_unimplemented: Arc<std::sync::atomic::AtomicBool>,
            last_scan_req: Arc<Mutex<Option<pdpb::ScanRegionsRequest>>>,
            last_batch_req: Arc<Mutex<Option<pdpb::BatchScanRegionsRequest>>>,
        }

        impl NamedService for ScanMockPd {
            const NAME: &'static str = "pdpb.PD";
        }

        struct FnUnarySvc<Req, Resp, F>(F, std::marker::PhantomData<fn(Req) -> Resp>);
        impl<Req, Resp, F> UnaryService<Req> for FnUnarySvc<Req, Resp, F>
        where
            F: FnMut(
                tonic::Request<Req>,
            ) -> std::result::Result<tonic::Response<Resp>, tonic::Status>,
        {
            type Response = Resp;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(&mut self, req: tonic::Request<Req>) -> Self::Future {
                futures::future::ready((self.0)(req))
            }
        }

        fn pd_header() -> Option<pdpb::ResponseHeader> {
            Some(pdpb::ResponseHeader {
                cluster_id: 99,
                ..Default::default()
            })
        }

        fn make_pb_region(id: u64, start: Vec<u8>, end: Vec<u8>, ver: u64) -> metapb::Region {
            metapb::Region {
                id,
                start_key: start,
                end_key: end,
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 1,
                    version: ver,
                }),
                peers: vec![metapb::Peer {
                    id: id * 10,
                    store_id: 41,
                    ..Default::default()
                }],
                ..Default::default()
            }
        }

        impl<B> Service<http::Request<B>> for ScanMockPd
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
                let state = self.clone();
                Box::pin(async move {
                    let resp = match path.as_str() {
                        "/pdpb.PD/GetMembers" => {
                            let svc = FnUnarySvc(
                                move |_: tonic::Request<pdpb::GetMembersRequest>| {
                                    state.get_members_calls.fetch_add(1, Ordering::SeqCst);
                                    let member = pdpb::Member {
                                        member_id: 1,
                                        client_urls: vec![state.addr.clone()],
                                        ..Default::default()
                                    };
                                    Ok(tonic::Response::new(pdpb::GetMembersResponse {
                                        header: pd_header(),
                                        members: vec![member.clone()],
                                        leader: Some(member),
                                        ..Default::default()
                                    }))
                                },
                                std::marker::PhantomData,
                            );
                            let mut grpc =
                                tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                            grpc.unary(svc, req).await
                        }
                        "/pdpb.PD/ScanRegions" => {
                            let svc = FnUnarySvc(
                                move |r: tonic::Request<pdpb::ScanRegionsRequest>| {
                                    state.scan_calls.fetch_add(1, Ordering::SeqCst);
                                    *state.last_scan_req.lock().unwrap() = Some(r.into_inner());
                                    let r1 = make_pb_region(1, vec![], vec![10], 1);
                                    let r2 = make_pb_region(2, vec![10], vec![], 1);
                                    let p1 = metapb::Peer {
                                        id: 10,
                                        store_id: 41,
                                        ..Default::default()
                                    };
                                    // Zeroed peer should normalize to `None`.
                                    let empty_peer = metapb::Peer::default();
                                    let body =
                                        if state.use_legacy_scan_fields.load(Ordering::SeqCst) {
                                            pdpb::ScanRegionsResponse {
                                                header: pd_header(),
                                                region_metas: vec![r1, r2],
                                                leaders: vec![p1, empty_peer],
                                                regions: Vec::new(),
                                            }
                                        } else {
                                            pdpb::ScanRegionsResponse {
                                                header: pd_header(),
                                                region_metas: Vec::new(),
                                                leaders: Vec::new(),
                                                regions: vec![
                                                    pdpb::Region {
                                                        region: Some(r1),
                                                        leader: Some(p1),
                                                        ..Default::default()
                                                    },
                                                    pdpb::Region {
                                                        region: Some(r2),
                                                        leader: Some(empty_peer),
                                                        ..Default::default()
                                                    },
                                                ],
                                            }
                                        };
                                    Ok(tonic::Response::new(body))
                                },
                                std::marker::PhantomData,
                            );
                            let mut grpc =
                                tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                            grpc.unary(svc, req).await
                        }
                        "/pdpb.PD/BatchScanRegions" => {
                            let svc = FnUnarySvc(
                                move |r: tonic::Request<pdpb::BatchScanRegionsRequest>| {
                                    state.batch_scan_calls.fetch_add(1, Ordering::SeqCst);
                                    *state.last_batch_req.lock().unwrap() = Some(r.into_inner());
                                    if state.batch_unimplemented.load(Ordering::SeqCst) {
                                        return Err(tonic::Status::unimplemented(
                                            "BatchScanRegions not supported",
                                        ));
                                    }
                                    Ok(tonic::Response::new(pdpb::BatchScanRegionsResponse {
                                        header: pd_header(),
                                        regions: vec![
                                            pdpb::Region {
                                                region: Some(make_pb_region(
                                                    10,
                                                    vec![1],
                                                    vec![5],
                                                    2,
                                                )),
                                                leader: Some(metapb::Peer {
                                                    id: 100,
                                                    store_id: 41,
                                                    ..Default::default()
                                                }),
                                                buckets: Some(metapb::Buckets {
                                                    region_id: 10,
                                                    version: 7,
                                                    keys: vec![vec![1], vec![3], vec![5]],
                                                    ..Default::default()
                                                }),
                                                ..Default::default()
                                            },
                                            pdpb::Region {
                                                region: Some(make_pb_region(
                                                    11,
                                                    vec![20],
                                                    vec![],
                                                    3,
                                                )),
                                                leader: Some(metapb::Peer::default()),
                                                ..Default::default()
                                            },
                                        ],
                                    }))
                                },
                                std::marker::PhantomData,
                            );
                            let mut grpc =
                                tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                            grpc.unary(svc, req).await
                        }
                        other => panic!("unexpected PD path: {other}"),
                    };
                    Ok(resp)
                })
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let endpoint = format!("{addr}");
        let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
        let state = ScanMockPd {
            addr: endpoint.clone(),
            get_members_calls: Arc::new(AtomicUsize::new(0)),
            scan_calls: Arc::new(AtomicUsize::new(0)),
            batch_scan_calls: Arc::new(AtomicUsize::new(0)),
            use_legacy_scan_fields: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            batch_unimplemented: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            last_scan_req: Arc::new(Mutex::new(None)),
            last_batch_req: Arc::new(Mutex::new(None)),
        };
        let server = tokio::spawn(
            Server::builder()
                .add_service(state.clone())
                .serve_with_incoming(incoming),
        );

        let client = Arc::new(
            RetryClient::connect(
                &[endpoint],
                Arc::new(SecurityManager::default()),
                Duration::from_secs(5),
            )
            .await
            .unwrap(),
        );
        let members_after_connect = state.get_members_calls.load(Ordering::SeqCst);

        // 1. Modern `ScanRegionsResponse.regions`.
        let modern = client
            .clone()
            .scan_regions(vec![1], vec![25], 128)
            .await
            .unwrap();
        assert_eq!(modern.len(), 2);
        assert_eq!(modern[0].id(), 1);
        assert!(modern[0].leader.is_some());
        assert_eq!(modern[1].id(), 2);
        assert!(modern[1].leader.is_none());
        let sent_scan = state.last_scan_req.lock().unwrap().clone().unwrap();
        assert_eq!(sent_scan.start_key, vec![1]);
        assert_eq!(sent_scan.end_key, vec![25]);
        assert_eq!(sent_scan.limit, 128);

        // 2. Legacy `region_metas` + `leaders` format.
        state.use_legacy_scan_fields.store(true, Ordering::SeqCst);
        let legacy = client
            .clone()
            .scan_regions(vec![], vec![], 64)
            .await
            .unwrap();
        assert_eq!(legacy.len(), 2);
        assert_eq!(legacy[0].leader.as_ref().unwrap().store_id, 41);
        assert!(legacy[1].leader.is_none());

        // 3. `BatchScanRegions` wire request and response normalization.
        let ranges = vec![
            pdpb::KeyRange {
                start_key: vec![1],
                end_key: vec![5],
            },
            pdpb::KeyRange {
                start_key: vec![20],
                end_key: vec![],
            },
        ];
        let batched = client
            .clone()
            .batch_scan_regions(ranges.clone(), 128, true, true)
            .await
            .unwrap();
        assert_eq!(batched.len(), 2);
        assert_eq!(batched[0].id(), 10);
        assert_eq!(batched[0].leader.as_ref().unwrap().id, 100);
        assert_eq!(batched[1].id(), 11);
        assert!(batched[1].leader.is_none());
        // `pdpb.Region.buckets` is kept on the region (client-go `router.Region.Buckets`).
        let b = batched[0].buckets.as_ref().expect("region 10 buckets");
        assert_eq!(
            (b.version, b.keys.clone()),
            (7, vec![vec![1], vec![3], vec![5]])
        );
        assert!(batched[1].buckets.is_none());
        let sent_batch = state.last_batch_req.lock().unwrap().clone().unwrap();
        assert_eq!(sent_batch.ranges, ranges);
        assert_eq!(sent_batch.limit, 128);
        assert!(sent_batch.contain_all_key_range);
        assert!(sent_batch.need_buckets);

        // 4. `Unimplemented` on `BatchScanRegions` fast-fails with 1 RPC, 0 reconnects, 0 backoff.
        state.batch_unimplemented.store(true, Ordering::SeqCst);
        let calls_before = state.batch_scan_calls.load(Ordering::SeqCst);
        let start = Instant::now();
        let err = client
            .batch_scan_regions(vec![], 128, false, false)
            .await
            .unwrap_err();
        let elapsed = start.elapsed();

        server.abort();

        assert!(is_unimplemented_error(&err), "unexpected error: {err:?}");
        assert_eq!(
            state.batch_scan_calls.load(Ordering::SeqCst),
            calls_before + 1
        );
        assert_eq!(
            state.get_members_calls.load(Ordering::SeqCst),
            members_after_connect
        );
        assert!(elapsed < Duration::from_secs(1), "took {elapsed:?}");
    }

    #[tokio::test]
    async fn test_hung_rpc_does_not_block_concurrent_pd_rpcs() {
        use std::convert::Infallible;
        use std::task::Context;
        use std::task::Poll;

        use tokio::sync::Notify;
        use tonic::codegen::http;
        use tonic::codegen::Body;
        use tonic::codegen::BoxFuture;
        use tonic::codegen::Service;
        use tonic::codegen::StdError;
        use tonic::server::NamedService;
        use tonic::server::UnaryService;
        use tonic::transport::server::TcpIncoming;
        use tonic::transport::Server;

        #[derive(Clone)]
        struct SlowStoresPd {
            addr: String,
            stores_entered: Arc<Notify>,
            stores_release: Arc<Notify>,
        }

        impl NamedService for SlowStoresPd {
            const NAME: &'static str = "pdpb.PD";
        }

        struct GetMembersSvc(String);
        impl UnaryService<pdpb::GetMembersRequest> for GetMembersSvc {
            type Response = pdpb::GetMembersResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(&mut self, _req: tonic::Request<pdpb::GetMembersRequest>) -> Self::Future {
                let member = pdpb::Member {
                    member_id: 1,
                    client_urls: vec![self.0.clone()],
                    ..Default::default()
                };
                futures::future::ready(Ok(tonic::Response::new(pdpb::GetMembersResponse {
                    header: Some(pdpb::ResponseHeader {
                        cluster_id: 7,
                        ..Default::default()
                    }),
                    members: vec![member.clone()],
                    leader: Some(member),
                    ..Default::default()
                })))
            }
        }

        struct AsyncGetAllStoresSvc(Arc<Notify>, Arc<Notify>);
        impl UnaryService<pdpb::GetAllStoresRequest> for AsyncGetAllStoresSvc {
            type Response = pdpb::GetAllStoresResponse;
            type Future = std::pin::Pin<
                Box<
                    dyn std::future::Future<
                            Output = std::result::Result<
                                tonic::Response<Self::Response>,
                                tonic::Status,
                            >,
                        > + Send,
                >,
            >;

            fn call(&mut self, _req: tonic::Request<pdpb::GetAllStoresRequest>) -> Self::Future {
                let entered = self.0.clone();
                let release = self.1.clone();
                Box::pin(async move {
                    entered.notify_one();
                    release.notified().await;
                    Ok(tonic::Response::new(pdpb::GetAllStoresResponse {
                        header: Some(pdpb::ResponseHeader {
                            cluster_id: 7,
                            ..Default::default()
                        }),
                        stores: Vec::new(),
                    }))
                })
            }
        }

        struct GetRegionByIdSvc;
        impl UnaryService<pdpb::GetRegionByIdRequest> for GetRegionByIdSvc {
            type Response = pdpb::GetRegionResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(&mut self, _req: tonic::Request<pdpb::GetRegionByIdRequest>) -> Self::Future {
                futures::future::ready(Ok(tonic::Response::new(pdpb::GetRegionResponse {
                    header: Some(pdpb::ResponseHeader {
                        cluster_id: 7,
                        ..Default::default()
                    }),
                    region: Some(metapb::Region {
                        id: 55,
                        ..Default::default()
                    }),
                    leader: None,
                    ..Default::default()
                })))
            }
        }

        impl<B> Service<http::Request<B>> for SlowStoresPd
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
                let state = self.clone();
                Box::pin(async move {
                    let resp = match path.as_str() {
                        "/pdpb.PD/GetMembers" => {
                            let mut grpc =
                                tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                            grpc.unary(GetMembersSvc(state.addr), req).await
                        }
                        "/pdpb.PD/GetAllStores" => {
                            let mut grpc =
                                tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                            grpc.unary(
                                AsyncGetAllStoresSvc(state.stores_entered, state.stores_release),
                                req,
                            )
                            .await
                        }
                        "/pdpb.PD/GetRegionByID" => {
                            let mut grpc =
                                tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                            grpc.unary(GetRegionByIdSvc, req).await
                        }
                        "/pdpb.PD/Tso" => tonic::Status::unimplemented("tso unused").into_http(),
                        other => panic!("unexpected PD path: {other}"),
                    };
                    Ok(resp)
                })
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("{}", listener.local_addr().unwrap());
        let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
        let stores_entered = Arc::new(Notify::new());
        let stores_release = Arc::new(Notify::new());
        let server = tokio::spawn(
            Server::builder()
                .add_service(SlowStoresPd {
                    addr: endpoint.clone(),
                    stores_entered: stores_entered.clone(),
                    stores_release: stores_release.clone(),
                })
                .serve_with_incoming(incoming),
        );

        let client = Arc::new(
            RetryClient::connect(
                &[endpoint],
                Arc::new(SecurityManager::default()),
                Duration::from_secs(5),
            )
            .await
            .unwrap(),
        );

        // Start a slow `get_all_stores` (simulating background store cache refresh) and wait until
        // it is actively executing on the server.
        let stores_task = tokio::spawn({
            let client = client.clone();
            async move { client.get_all_stores().await }
        });
        stores_entered.notified().await;

        // A concurrent PD RPC must complete immediately rather than blocking behind `get_all_stores`.
        let start = Instant::now();
        let region = client.clone().get_region_by_id(55).await.unwrap();
        let elapsed = start.elapsed();
        assert_eq!(region.id(), 55);
        assert!(
            elapsed < Duration::from_millis(500),
            "concurrent PD RPC blocked behind slow get_all_stores: {elapsed:?}"
        );

        stores_release.notify_one();
        assert!(stores_task.await.unwrap().is_ok());
        server.abort();
    }

    #[tokio::test]
    async fn test_concurrent_failed_reconnects_coalesce_and_subsequent_retries() {
        use std::convert::Infallible;
        use std::sync::atomic::AtomicBool;
        use std::task::Context;
        use std::task::Poll;

        use tonic::codegen::http;
        use tonic::codegen::Body;
        use tonic::codegen::BoxFuture;
        use tonic::codegen::Service;
        use tonic::codegen::StdError;
        use tonic::server::NamedService;
        use tonic::server::UnaryService;
        use tonic::transport::server::TcpIncoming;
        use tonic::transport::Server;

        #[derive(Clone)]
        struct HangablePd {
            addr: String,
            hang_members: Arc<AtomicBool>,
            hung_member_calls: Arc<AtomicUsize>,
        }

        impl NamedService for HangablePd {
            const NAME: &'static str = "pdpb.PD";
        }

        struct MembersSvc {
            addr: String,
            hang: Arc<AtomicBool>,
            hung_calls: Arc<AtomicUsize>,
        }

        impl UnaryService<pdpb::GetMembersRequest> for MembersSvc {
            type Response = pdpb::GetMembersResponse;
            type Future = std::pin::Pin<
                Box<
                    dyn std::future::Future<
                            Output = std::result::Result<
                                tonic::Response<Self::Response>,
                                tonic::Status,
                            >,
                        > + Send,
                >,
            >;

            fn call(&mut self, _req: tonic::Request<pdpb::GetMembersRequest>) -> Self::Future {
                let addr = self.addr.clone();
                let hang = self.hang.load(Ordering::SeqCst);
                let hung_calls = self.hung_calls.clone();
                Box::pin(async move {
                    if hang {
                        hung_calls.fetch_add(1, Ordering::SeqCst);
                        futures::future::pending::<()>().await;
                    }
                    let member = pdpb::Member {
                        member_id: 1,
                        client_urls: vec![addr],
                        ..Default::default()
                    };
                    Ok(tonic::Response::new(pdpb::GetMembersResponse {
                        header: Some(pdpb::ResponseHeader {
                            cluster_id: 8,
                            ..Default::default()
                        }),
                        members: vec![member.clone()],
                        leader: Some(member),
                        ..Default::default()
                    }))
                })
            }
        }

        impl<B> Service<http::Request<B>> for HangablePd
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
                let state = self.clone();
                Box::pin(async move {
                    let mut grpc = tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                    let resp = match path.as_str() {
                        "/pdpb.PD/GetMembers" => {
                            grpc.unary(
                                MembersSvc {
                                    addr: state.addr,
                                    hang: state.hang_members,
                                    hung_calls: state.hung_member_calls,
                                },
                                req,
                            )
                            .await
                        }
                        "/pdpb.PD/Tso" => tonic::Status::unimplemented("tso unused").into_http(),
                        other => panic!("unexpected PD path: {other}"),
                    };
                    Ok(resp)
                })
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("{}", listener.local_addr().unwrap());
        let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
        let hang_members = Arc::new(AtomicBool::new(false));
        let hung_member_calls = Arc::new(AtomicUsize::new(0));
        let server = tokio::spawn(
            Server::builder()
                .add_service(HangablePd {
                    addr: endpoint.clone(),
                    hang_members: hang_members.clone(),
                    hung_member_calls: hung_member_calls.clone(),
                })
                .serve_with_incoming(incoming),
        );

        let timeout = Duration::from_millis(200);
        let client = Arc::new(
            RetryClient::connect(&[endpoint], Arc::new(SecurityManager::default()), timeout)
                .await
                .unwrap(),
        );

        // Simulate PD hanging after initial connect.
        hang_members.store(true, Ordering::SeqCst);

        let start = Instant::now();
        let c1 = client.clone();
        let c2 = client.clone();
        let (r1, r2) = tokio::join!(c1.reconnect(0), async move {
            sleep(Duration::from_millis(30)).await;
            c2.reconnect(0).await
        });
        let concurrent_elapsed = start.elapsed();

        let err1 = r1.unwrap_err();
        let err2 = r2.unwrap_err();
        assert!(matches!(err1, Error::PdClientError(_)), "got {err1:?}");
        assert!(matches!(err2, Error::PdClientError(_)), "got {err2:?}");
        assert_eq!(
            hung_member_calls.load(Ordering::SeqCst),
            1,
            "concurrent failed reconnects must coalesce into a single PD probe"
        );
        assert!(
            concurrent_elapsed < timeout * 2 - Duration::from_millis(40),
            "concurrent failed reconnects should not stack two timeouts: {concurrent_elapsed:?}"
        );

        // A caller arriving after the failure completes must still run a fresh reconnect probe.
        let r3 = client.reconnect(0).await;
        assert!(r3.is_err());
        assert_eq!(
            hung_member_calls.load(Ordering::SeqCst),
            2,
            "subsequent reconnect after prior failure must probe PD again"
        );

        server.abort();
    }

    #[test]
    fn pd_responses_propagate_and_filter_down_peers() {
        let peer = |id: u64, store_id: u64| metapb::Peer {
            id,
            store_id,
            ..Default::default()
        };
        let p1 = peer(101, 41);
        let p2 = peer(102, 42);
        let p3 = peer(103, 43);
        let base_region = |id: u64| metapb::Region {
            id,
            peers: vec![p1.clone(), p2.clone(), p3.clone()],
            ..Default::default()
        };

        // 1. GetRegionResponse with a down follower filters out p3 and sets has_down_peers().
        let get_resp = pdpb::GetRegionResponse {
            region: Some(base_region(1)),
            leader: Some(p1.clone()),
            down_peers: vec![pdpb::PeerStats {
                peer: Some(p3.clone()),
                down_seconds: 60,
            }],
            ..Default::default()
        };
        let parsed = region_from_response(get_resp, || Error::RegionNotFoundInResponse {
            region_id: 1,
        })
        .unwrap();
        assert!(parsed.has_down_peers());
        assert_eq!(parsed.leader, Some(p1.clone()));
        assert_eq!(parsed.region.peers, vec![p1.clone(), p2.clone()]);

        // 2. ScanRegionsResponse & BatchScanRegionsResponse propagate has_down_peers() and filter.
        let pb_regions = vec![
            pdpb::Region {
                region: Some(base_region(2)),
                leader: Some(p1.clone()),
                down_peers: vec![pdpb::PeerStats {
                    peer: Some(p2.clone()),
                    down_seconds: 30,
                }],
                ..Default::default()
            },
            pdpb::Region {
                region: Some(base_region(3)),
                leader: Some(p2.clone()),
                down_peers: vec![],
                ..Default::default()
            },
        ];
        let scanned = regions_from_scan_response(pdpb::ScanRegionsResponse {
            regions: pb_regions.clone(),
            ..Default::default()
        });
        assert_eq!(scanned.len(), 2);
        assert!(scanned[0].has_down_peers());
        assert_eq!(scanned[0].region.peers, vec![p1.clone(), p3.clone()]);
        assert!(!scanned[1].has_down_peers());
        assert_eq!(
            scanned[1].region.peers,
            vec![p1.clone(), p2.clone(), p3.clone()]
        );

        let batch_scanned = regions_from_batch_scan_response(pdpb::BatchScanRegionsResponse {
            regions: pb_regions,
            ..Default::default()
        });
        assert_eq!(batch_scanned, scanned);

        // 3. If the reported leader itself is in down_peers while selectable voters remain,
        //    fall back to the first remaining selectable voter (matching client-go `region_cache.go:375, 422`).
        let leader_down = region_from_response(
            pdpb::GetRegionResponse {
                region: Some(base_region(4)),
                leader: Some(p1.clone()),
                down_peers: vec![pdpb::PeerStats {
                    peer: Some(p1.clone()),
                    down_seconds: 45,
                }],
                ..Default::default()
            },
            || Error::RegionNotFoundInResponse { region_id: 4 },
        )
        .unwrap();
        assert!(leader_down.has_down_peers());
        assert_eq!(leader_down.leader, Some(p2.clone()));
        assert_eq!(leader_down.region.peers, vec![p2.clone(), p3.clone()]);

        // 4. Safety fallback: if every peer is listed in down_peers, keep peers intact while
        //    still marking has_down_peers() so TTL stays frozen.
        let all_down = region_from_response(
            pdpb::GetRegionResponse {
                region: Some(base_region(5)),
                leader: Some(p1.clone()),
                down_peers: vec![
                    pdpb::PeerStats {
                        peer: Some(p1.clone()),
                        down_seconds: 60,
                    },
                    pdpb::PeerStats {
                        peer: Some(p2.clone()),
                        down_seconds: 60,
                    },
                    pdpb::PeerStats {
                        peer: Some(p3.clone()),
                        down_seconds: 60,
                    },
                ],
                ..Default::default()
            },
            || Error::RegionNotFoundInResponse { region_id: 5 },
        )
        .unwrap();
        assert!(all_down.has_down_peers());
        assert_eq!(all_down.leader, Some(p1.clone()));
        assert_eq!(all_down.region.peers, vec![p1.clone(), p2.clone(), p3]);

        // 5. Safety fallback: if filtering down_peers would leave only Learner or Witness peers
        //    (zero selectable voters), keep peers intact so ReplicaSelector still has candidates.
        let learner = metapb::Peer {
            id: 104,
            store_id: 44,
            role: metapb::PeerRole::Learner as i32,
            ..Default::default()
        };
        let witness = metapb::Peer {
            id: 105,
            store_id: 45,
            is_witness: true,
            ..Default::default()
        };
        let only_non_voters_left = region_from_response(
            pdpb::GetRegionResponse {
                region: Some(metapb::Region {
                    id: 6,
                    peers: vec![p1.clone(), p2.clone(), learner.clone(), witness.clone()],
                    ..Default::default()
                }),
                leader: Some(p1.clone()),
                down_peers: vec![
                    pdpb::PeerStats {
                        peer: Some(p1.clone()),
                        down_seconds: 60,
                    },
                    pdpb::PeerStats {
                        peer: Some(p2.clone()),
                        down_seconds: 60,
                    },
                ],
                ..Default::default()
            },
            || Error::RegionNotFoundInResponse { region_id: 6 },
        )
        .unwrap();
        assert!(only_non_voters_left.has_down_peers());
        assert_eq!(only_non_voters_left.leader, Some(p1.clone()));
        assert_eq!(
            only_non_voters_left.region.peers,
            vec![p1, p2, learner, witness]
        );
    }

    #[test]
    fn handle_store_response_treats_node_state_removed_as_none() {
        let serving = pdpb::GetStoreResponse {
            store: Some(metapb::Store {
                id: 1,
                address: "10.0.0.1:20160".to_owned(),
                state: metapb::StoreState::Up as i32,
                node_state: metapb::NodeState::Serving as i32,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(handle_store_response(1, serving).unwrap().unwrap().id, 1);

        let removed = pdpb::GetStoreResponse {
            store: Some(metapb::Store {
                id: 2,
                address: "10.0.0.2:20160".to_owned(),
                state: metapb::StoreState::Up as i32,
                node_state: metapb::NodeState::Removed as i32,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(handle_store_response(2, removed).unwrap().is_none());

        let missing = pdpb::GetStoreResponse {
            store: None,
            ..Default::default()
        };
        let err = handle_store_response(3, missing).unwrap_err();
        assert!(is_store_not_found_error(&err));
    }

    #[tokio::test]
    async fn test_pd_client_max_decoding_size_header_error_removed_store_and_update_safepoint() {
        use std::convert::Infallible;
        use std::task::Context;
        use std::task::Poll;

        use tonic::codegen::http;
        use tonic::codegen::Body;
        use tonic::codegen::BoxFuture;
        use tonic::codegen::Service;
        use tonic::codegen::StdError;
        use tonic::server::NamedService;
        use tonic::server::UnaryService;
        use tonic::transport::server::TcpIncoming;
        use tonic::transport::Server;

        #[derive(Clone)]
        struct TestPd {
            addr: String,
            get_store_calls: Arc<AtomicUsize>,
            safepoint: Arc<std::sync::atomic::AtomicU64>,
            ext_ts_calls: Arc<AtomicUsize>,
        }

        impl NamedService for TestPd {
            const NAME: &'static str = "pdpb.PD";
        }

        struct GetMembersSvc(String);
        impl UnaryService<pdpb::GetMembersRequest> for GetMembersSvc {
            type Response = pdpb::GetMembersResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(&mut self, _req: tonic::Request<pdpb::GetMembersRequest>) -> Self::Future {
                let member = pdpb::Member {
                    member_id: 1,
                    client_urls: vec![self.0.clone()],
                    ..Default::default()
                };
                futures::future::ready(Ok(tonic::Response::new(pdpb::GetMembersResponse {
                    header: Some(pdpb::ResponseHeader {
                        cluster_id: 77,
                        ..Default::default()
                    }),
                    members: vec![member.clone()],
                    leader: Some(member),
                    ..Default::default()
                })))
            }
        }

        struct LargeScanRegionsSvc;
        impl UnaryService<pdpb::ScanRegionsRequest> for LargeScanRegionsSvc {
            type Response = pdpb::ScanRegionsResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(&mut self, _req: tonic::Request<pdpb::ScanRegionsRequest>) -> Self::Future {
                // > 4 MiB payload so default tonic 4 MiB receive limit would reject it.
                let big_key = vec![b'k'; 4 * 1024 * 1024 + 65536];
                let region = pdpb::Region {
                    region: Some(metapb::Region {
                        id: 10,
                        start_key: big_key,
                        end_key: Vec::new(),
                        ..Default::default()
                    }),
                    leader: Some(metapb::Peer {
                        id: 11,
                        store_id: 1,
                        ..Default::default()
                    }),
                    ..Default::default()
                };
                futures::future::ready(Ok(tonic::Response::new(pdpb::ScanRegionsResponse {
                    header: Some(pdpb::ResponseHeader {
                        cluster_id: 77,
                        ..Default::default()
                    }),
                    regions: vec![region],
                    ..Default::default()
                })))
            }
        }

        struct HeaderErrRegionSvc;
        impl UnaryService<pdpb::GetRegionRequest> for HeaderErrRegionSvc {
            type Response = pdpb::GetRegionResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(&mut self, _req: tonic::Request<pdpb::GetRegionRequest>) -> Self::Future {
                futures::future::ready(Ok(tonic::Response::new(pdpb::GetRegionResponse {
                    header: Some(pdpb::ResponseHeader {
                        cluster_id: 77,
                        error: Some(pdpb::Error {
                            r#type: pdpb::ErrorType::Unknown as i32,
                            message: "not leader".to_owned(),
                        }),
                    }),
                    ..Default::default()
                })))
            }
        }

        struct BatchScanRegionsSvc;
        impl UnaryService<pdpb::BatchScanRegionsRequest> for BatchScanRegionsSvc {
            type Response = pdpb::BatchScanRegionsResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(
                &mut self,
                _req: tonic::Request<pdpb::BatchScanRegionsRequest>,
            ) -> Self::Future {
                futures::future::ready(Ok(tonic::Response::new(pdpb::BatchScanRegionsResponse {
                    header: Some(pdpb::ResponseHeader {
                        cluster_id: 77,
                        ..Default::default()
                    }),
                    regions: vec![pdpb::Region {
                        region: Some(metapb::Region {
                            id: 1,
                            start_key: Vec::new(),
                            end_key: Vec::new(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }],
                })))
            }
        }

        struct GetStoreSvc(Arc<AtomicUsize>);
        impl UnaryService<pdpb::GetStoreRequest> for GetStoreSvc {
            type Response = pdpb::GetStoreResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(&mut self, req: tonic::Request<pdpb::GetStoreRequest>) -> Self::Future {
                self.0.fetch_add(1, Ordering::SeqCst);
                let store_id = req.into_inner().store_id;
                let resp = match store_id {
                    1 => pdpb::GetStoreResponse {
                        header: Some(pdpb::ResponseHeader {
                            cluster_id: 77,
                            ..Default::default()
                        }),
                        store: Some(metapb::Store {
                            id: 1,
                            address: "10.0.0.1:20160".to_owned(),
                            state: metapb::StoreState::Up as i32,
                            node_state: metapb::NodeState::Serving as i32,
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                    2 => pdpb::GetStoreResponse {
                        header: Some(pdpb::ResponseHeader {
                            cluster_id: 77,
                            ..Default::default()
                        }),
                        store: Some(metapb::Store {
                            id: 2,
                            address: "10.0.0.2:20160".to_owned(),
                            state: metapb::StoreState::Up as i32,
                            node_state: metapb::NodeState::Removed as i32,
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                    other => pdpb::GetStoreResponse {
                        header: Some(pdpb::ResponseHeader {
                            cluster_id: 77,
                            error: Some(pdpb::Error {
                                r#type: pdpb::ErrorType::Unknown as i32,
                                message: format!("invalid store ID {other}, not found"),
                            }),
                        }),
                        ..Default::default()
                    },
                };
                futures::future::ready(Ok(tonic::Response::new(resp)))
            }
        }

        struct UpdateSafePointSvc(Arc<std::sync::atomic::AtomicU64>);
        impl UnaryService<pdpb::UpdateGcSafePointRequest> for UpdateSafePointSvc {
            type Response = pdpb::UpdateGcSafePointResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(
                &mut self,
                req: tonic::Request<pdpb::UpdateGcSafePointRequest>,
            ) -> Self::Future {
                let requested = req.into_inner().safe_point;
                let new_safe_point = self.0.fetch_max(requested, Ordering::SeqCst).max(requested);
                futures::future::ready(Ok(tonic::Response::new(pdpb::UpdateGcSafePointResponse {
                    header: Some(pdpb::ResponseHeader {
                        cluster_id: 77,
                        ..Default::default()
                    }),
                    new_safe_point,
                })))
            }
        }

        struct GetExternalTimestampSvc(Arc<AtomicUsize>);
        impl UnaryService<pdpb::GetExternalTimestampRequest> for GetExternalTimestampSvc {
            type Response = pdpb::GetExternalTimestampResponse;
            type Future = futures::future::Ready<
                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
            >;

            fn call(
                &mut self,
                _req: tonic::Request<pdpb::GetExternalTimestampRequest>,
            ) -> Self::Future {
                // The first call succeeds; later calls get a PD header error.
                let resp = if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
                    pdpb::GetExternalTimestampResponse {
                        header: Some(pdpb::ResponseHeader {
                            cluster_id: 77,
                            ..Default::default()
                        }),
                        timestamp: 4242,
                    }
                } else {
                    pdpb::GetExternalTimestampResponse {
                        header: Some(pdpb::ResponseHeader {
                            cluster_id: 77,
                            error: Some(pdpb::Error {
                                r#type: pdpb::ErrorType::Unknown as i32,
                                message: "external timestamp unavailable".to_owned(),
                            }),
                        }),
                        timestamp: 0,
                    }
                };
                futures::future::ready(Ok(tonic::Response::new(resp)))
            }
        }

        impl<B> Service<http::Request<B>> for TestPd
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
                let addr = self.addr.clone();
                let get_store_calls = self.get_store_calls.clone();
                let safepoint = self.safepoint.clone();
                let ext_ts_calls = self.ext_ts_calls.clone();
                match req.uri().path() {
                    "/pdpb.PD/GetMembers" => Box::pin(async move {
                        let mut grpc =
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                        Ok(grpc.unary(GetMembersSvc(addr), req).await)
                    }),
                    "/pdpb.PD/ScanRegions" => Box::pin(async move {
                        let mut grpc =
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                        Ok(grpc.unary(LargeScanRegionsSvc, req).await)
                    }),
                    "/pdpb.PD/BatchScanRegions" => Box::pin(async move {
                        let mut grpc =
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                        Ok(grpc.unary(BatchScanRegionsSvc, req).await)
                    }),
                    "/pdpb.PD/GetRegion" => Box::pin(async move {
                        let mut grpc =
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                        Ok(grpc.unary(HeaderErrRegionSvc, req).await)
                    }),
                    "/pdpb.PD/GetStore" => Box::pin(async move {
                        let mut grpc =
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                        Ok(grpc.unary(GetStoreSvc(get_store_calls), req).await)
                    }),
                    "/pdpb.PD/UpdateGCSafePoint" => Box::pin(async move {
                        let mut grpc =
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                        Ok(grpc.unary(UpdateSafePointSvc(safepoint), req).await)
                    }),
                    "/pdpb.PD/GetExternalTimestamp" => Box::pin(async move {
                        let mut grpc =
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                        Ok(grpc.unary(GetExternalTimestampSvc(ext_ts_calls), req).await)
                    }),
                    _ => Box::pin(async {
                        Ok(tonic::Status::unimplemented("unhandled").into_http())
                    }),
                }
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let get_store_calls = Arc::new(AtomicUsize::new(0));
        let safepoint = Arc::new(std::sync::atomic::AtomicU64::new(1000));
        let svc = TestPd {
            addr: endpoint.clone(),
            get_store_calls: get_store_calls.clone(),
            safepoint,
            ext_ts_calls: Arc::new(AtomicUsize::new(0)),
        };
        let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
        let server = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(svc)
                .serve_with_incoming(incoming)
                .await;
        });

        let security_mgr = Arc::new(SecurityManager::default());
        let client = Arc::new(
            RetryClient::connect_with_retry_and_max_decoding_message_size(
                std::slice::from_ref(&endpoint),
                security_mgr.clone(),
                Duration::from_secs(2),
                1,
                Duration::from_millis(10),
                crate::Config::default().grpc_max_decoding_message_size,
            )
            .await
            .unwrap(),
        );

        // 1. >4 MiB PD response decodes cleanly with default max_decoding_message_size.
        let regions = client
            .clone()
            .scan_regions(Vec::new(), Vec::new(), 10)
            .await
            .unwrap();
        assert_eq!(regions.len(), 1);
        assert_eq!(regions[0].region.start_key.len(), 4 * 1024 * 1024 + 65536);

        // Smaller explicit limit rejects the same >4 MiB response with ResourceExhausted.
        let small_limit_cluster = Connection::new(security_mgr)
            .with_max_decoding_message_size(1024 * 1024)
            .connect_cluster_with_retry(
                std::slice::from_ref(&endpoint),
                Duration::from_secs(2),
                1,
                Duration::from_millis(10),
            )
            .await
            .unwrap();
        let limit_err = small_limit_cluster
            .scan_regions(Vec::new(), Vec::new(), 10, Duration::from_secs(2))
            .await
            .unwrap_err();
        assert!(
            matches!(
                limit_err,
                Error::GrpcAPI(ref s)
                    if (s.code() == tonic::Code::OutOfRange
                        || s.code() == tonic::Code::ResourceExhausted)
                        && s.message().contains("decoded message length too large")
            ),
            "expected decoded-message-length limit error, got {limit_err:?}"
        );

        // 2. PD header.error maps to Error::PdClientError and is_pd_rpc_error() == true.
        let header_err = small_limit_cluster
            .get_region(b"k".to_vec(), Duration::from_secs(2))
            .await
            .unwrap_err();
        assert!(
            matches!(header_err, Error::PdClientError(ref msg) if msg == "not leader"),
            "expected PdClientError(\"not leader\"), got {header_err:?}"
        );
        assert!(header_err.is_pd_rpc_error());

        // 3. GetStore: Serving -> Ok(Some), NodeState::Removed -> Ok(None), not-found -> fast Err in 1 call.
        assert_eq!(client.clone().get_store(1).await.unwrap().unwrap().id, 1);
        assert!(client.clone().get_store(2).await.unwrap().is_none());
        let calls_before_missing = get_store_calls.load(Ordering::SeqCst);
        let missing_err = client.clone().get_store(3).await.unwrap_err();
        assert!(is_store_not_found_error(&missing_err));
        assert_eq!(
            get_store_calls.load(Ordering::SeqCst),
            calls_before_missing + 1,
            "store-not-found must fail fast in 1 RPC without retrying/reconnecting"
        );

        // 4. UpdateGCSafePoint returns u64 new_safe_point (0 queries current safepoint).
        assert_eq!(client.clone().update_safepoint(0).await.unwrap(), 1000);
        assert_eq!(client.clone().update_safepoint(500).await.unwrap(), 1000);
        assert_eq!(client.clone().update_safepoint(2500).await.unwrap(), 2500);
        assert_eq!(client.clone().update_safepoint(0).await.unwrap(), 2500);

        // 5. GetExternalTimestamp returns PD's u64 timestamp; a header error maps to
        // Error::PdClientError.
        assert_eq!(client.clone().get_external_timestamp().await.unwrap(), 4242);
        let ext_ts_err = small_limit_cluster
            .get_external_timestamp(Duration::from_secs(2))
            .await
            .unwrap_err();
        assert!(
            matches!(ext_ts_err, Error::PdClientError(ref msg) if msg == "external timestamp unavailable"),
            "expected PdClientError(\"external timestamp unavailable\"), got {ext_ts_err:?}"
        );

        // 6. Intercepted PD RPCs (get_store, scan_regions) record WaitPDRespDuration in the
        // scoped ExecDetails, while non-intercepted calls (update_safepoint, batch_scan_regions)
        // do not (matching client-go's `InterceptedPDClient`).
        let pd_details = Arc::new(crate::ExecDetails::default());
        crate::with_exec_details(Arc::clone(&pd_details), async {
            assert_eq!(client.clone().get_store(1).await.unwrap().unwrap().id, 1);
            let regions = client
                .clone()
                .scan_regions(Vec::new(), Vec::new(), 10)
                .await
                .unwrap();
            assert!(!regions.is_empty());
        })
        .await;
        let pd_snap = pd_details.snapshot();
        assert!(
            pd_snap.wait_pd_resp_duration > 0,
            "expected positive wait_pd_resp_duration, got {pd_snap:?}"
        );
        assert_eq!(pd_snap.wait_kv_resp_duration, 0);

        let non_intercepted = Arc::new(crate::ExecDetails::default());
        crate::with_exec_details(Arc::clone(&non_intercepted), async {
            assert_eq!(client.clone().update_safepoint(0).await.unwrap(), 2500);
            let regions = client
                .clone()
                .batch_scan_regions(
                    vec![pdpb::KeyRange {
                        start_key: Vec::new(),
                        end_key: Vec::new(),
                    }],
                    10,
                    false,
                    false,
                )
                .await
                .unwrap();
            assert_eq!(regions.len(), 1);
        })
        .await;
        assert_eq!(non_intercepted.snapshot().wait_pd_resp_duration, 0);

        server.abort();
    }
}
