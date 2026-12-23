// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Read-only cluster diagnostic facade ([`DiagClient`]) exposed via
//! [`TransactionClient::diag_client`](crate::TransactionClient::diag_client).
//!
//! All methods are strictly read-only and additive; HTTP diagnostic calls use an independent
//! per-address [`DiagHttpClient`] that never shares connection slots or TLS cache state with
//! `SafeTsCache`'s `PdHttpClient`.

use std::sync::Arc;
use std::time::Duration;

use crate::backoff::Backoff;
use crate::internal_err;
use crate::metrics::BackoffType;
use crate::pd::DiagHttpClient;
use crate::pd::PdClient;
use crate::pd::PdRpcClient;
use crate::pd::RetryClientTrait;
use crate::proto::kvrpcpb;
use crate::proto::metapb;
use crate::proto::pdpb;
use crate::proto::resource_manager;
use crate::region::RegionWithLeader;
use crate::request::keyspace::decode_key_checked;
use crate::request::keyspace::decode_range_checked;
use crate::request::keyspace::encode_range_bytes;
use crate::request::keyspace::EncodeKeyspace;
use crate::request::keyspace::KeyMode;
use crate::request::keyspace::Keyspace;
use crate::store::Request as StoreRequest;
use crate::store::StoreType;
use crate::transaction::requests::new_mvcc_get_by_start_ts_request;
use crate::transaction::ResolvingLock;
use crate::Error;
use crate::Key;
use crate::Result;

/// Default connect timeout for [`DiagClient::connect_grpc`], matching `grpc-go`'s
/// `defaultConnectParams.MinConnectTimeout` (`20s`, `google.golang.org/grpc/dialoptions.go`).
pub const DEFAULT_GRPC_CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

/// Read-only diagnostic facade for querying PD, TiKV, TiFlash, and cluster nodes.
///
/// Obtained via [`TransactionClient::diag_client`](crate::TransactionClient::diag_client).
/// Cheap to clone (`Arc`-backed).
#[derive(Clone)]
pub struct DiagClient {
    pd: Arc<PdRpcClient>,
    diag_http: Arc<DiagHttpClient>,
    keyspace: Keyspace,
}

impl DiagClient {
    pub(crate) fn new(pd: Arc<PdRpcClient>, keyspace: Keyspace) -> Self {
        let diag_http = pd.diag_http_client();
        Self {
            pd,
            diag_http,
            keyspace,
        }
    }

    /// Fetch all stores from PD (`GetAllStores` RPC).
    ///
    /// When `exclude_tombstone` is `true`, sets `exclude_tombstone_stores = true` on the PD
    /// request and filters out any tombstone/removed stores from the response.
    // go: pd/client pd.client.GetAllStores L2
    pub async fn get_all_stores(&self, exclude_tombstone: bool) -> Result<Vec<metapb::Store>> {
        let stores = self
            .pd
            .pd_retry_client()
            .clone()
            .get_all_stores_with_options(exclude_tombstone)
            .await?;
        if exclude_tombstone {
            Ok(stores
                .into_iter()
                .filter(|s| {
                    s.state != metapb::StoreState::Tombstone as i32
                        && s.node_state != metapb::NodeState::Removed as i32
                })
                .collect())
        } else {
            Ok(stores)
        }
    }

    /// Return all non-tombstone TiKV stores currently cached in `RegionCache`'s in-memory store
    /// cache (0 PD RPCs), sorted by `store.id`.
    ///
    /// ### Exact membership vs. `client-go` `RegionCache.GetStoresByType(TiKV)`
    ///
    /// `client-go` (`internal/locate/region_cache.go:2061-2065`) checks
    /// `s.getResolveState() == resolved && s.StoreType() == TiKV`. Because `client-rust`'s
    /// `RegionCache` does not record a separate 4-state `resolveState` (`unresolved` / `resolved`
    /// / `needCheck` / `tombstone`), this method returns every entry currently in `store_cache`
    /// that:
    /// 1. is a TiKV store (excludes `engine=tiflash` and `engine=tiflash_compute` labels),
    /// 2. is not tombstone/removed (`StoreState::Tombstone` and `NodeState::Removed` are excluded;
    ///    both `StoreState::Up` and `StoreState::Offline` are included, matching `client-go`), and
    /// 3. has a non-empty `address` (`unresolved` placeholders never enter `store_cache`, and
    ///    invalidated stores are removed by `invalidate_store_cache` — matching `client-go`'s
    ///    exclusion of `unresolved` and `needCheck` entries).
    ///
    /// Returns an empty `Vec` if `store_cache` has not been populated yet.
    // go: client-go locate.RegionCache.GetStoresByType L2
    pub async fn get_cached_tikv_stores(&self) -> Vec<metapb::Store> {
        self.pd.get_cached_tikv_stores().await
    }

    /// Fetch a single store's metadata by ID from PD (`GetStore` RPC).
    // go: pd/client pd.client.GetStore L2
    pub async fn get_store(&self, store_id: u64) -> Result<metapb::Store> {
        match self
            .pd
            .pd_retry_client()
            .clone()
            .get_store(store_id)
            .await?
        {
            Some(store) => Ok(store),
            None => Err(Error::PdClientError(format!(
                "store {store_id} has been removed"
            ))),
        }
    }

    /// Look up a region by ID through `RegionCache` (reading through to PD on cache miss).
    ///
    /// Returns `Ok(None)` if PD reports the region does not exist (e.g. merged away).
    // go: client-go locate.RegionCache.LocateRegionByID L2
    pub async fn get_region_by_id(&self, region_id: u64) -> Result<Option<RegionWithLeader>> {
        match self.pd.region_for_id(region_id).await {
            Ok(region) => Ok(Some(region)),
            Err(Error::RegionNotFoundInResponse { .. }) => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// Fetch the current PD cluster membership (`GetMembers` RPC).
    // go: pd/client pd.client.GetAllMembers L2
    pub async fn get_members(&self) -> Result<pdpb::GetMembersResponse> {
        self.pd.pd_retry_client().clone().get_members().await
    }

    /// Return PD member HTTP client URLs ordered with the current leader first, followed by
    /// other cluster members (deduplicated, 0 network RPCs).
    pub async fn pd_http_urls(&self) -> Vec<String> {
        self.pd.pd_retry_client().http_urls().await
    }

    /// Issue an HTTP/1.1 `GET` against PD endpoints (leader first, failing over to followers on
    /// transport/timeout errors or 5xx responses; stopping immediately on any `< 500` HTTP
    /// response such as `200`, `400`, `403`, or `404`).
    ///
    /// Uses an independent per-address diagnostic HTTP client with no 16 MiB body cap, isolated
    /// from `SafeTsCache`'s `PdHttpClient`.
    pub async fn pd_http_get(
        &self,
        path: &str,
        headers: &[(&str, &str)],
        body: Option<&[u8]>,
        timeout: Duration,
    ) -> Result<(u16, Vec<u8>)> {
        let urls = self.pd_http_urls().await;
        self.diag_http
            .pd_http_get(
                &urls,
                path,
                headers,
                body,
                self.pd.security_mgr().as_ref(),
                timeout,
            )
            .await
    }

    /// Issue an HTTP/1.1 `GET` directly against a single node address (`host:port` or
    /// `http(s)://host:port`) without failing over to other hosts.
    ///
    /// Uses an independent per-address diagnostic HTTP client with no 16 MiB body cap and cluster
    /// TLS settings from [`SecurityManager`](crate::SecurityManager).
    pub async fn http_get_node(
        &self,
        addr: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: Option<&[u8]>,
        timeout: Duration,
    ) -> Result<(u16, Vec<u8>)> {
        self.diag_http
            .http_get_node(
                addr,
                path,
                headers,
                body,
                self.pd.security_mgr().as_ref(),
                timeout,
            )
            .await
    }

    /// List all resource groups from PD's `ResourceManager` gRPC service (`WithRUStats = false`).
    // go: pd/client pd.client.ListResourceGroups L2
    pub async fn list_resource_groups(&self) -> Result<Vec<resource_manager::ResourceGroup>> {
        self.pd
            .pd_retry_client()
            .clone()
            .list_resource_groups()
            .await
    }

    /// Send a `GetLockWaitInfo` RPC directly to a TiKV store at `store_addr` with the given
    /// `timeout` (enforced across both connection establishment and RPC execution).
    // go: client-go tikvrpc.Request.LockWaitInfo L2
    pub async fn get_lock_wait_info(
        &self,
        store_addr: &str,
        timeout: Duration,
    ) -> Result<kvrpcpb::GetLockWaitInfoResponse> {
        let deadline = tokio::time::Instant::now() + timeout;
        let client = tokio::time::timeout(
            timeout,
            self.pd.kv_client_of_type(store_addr, StoreType::TiKV),
        )
        .await
        .map_err(|_| {
            Error::StringError(format!(
                "connect to TiKV store '{store_addr}' for GetLockWaitInfo timed out after {timeout:?}"
            ))
        })??;
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let req = kvrpcpb::GetLockWaitInfoRequest::default();
        let resp = client.dispatch_with_timeout(&req, remaining).await?;
        resp.downcast::<kvrpcpb::GetLockWaitInfoResponse>()
            .map(|b| *b)
            .map_err(|_| internal_err!("unexpected response type for GetLockWaitInfo"))
    }

    /// Send a `GetTiFlashSystemTable` RPC directly to a TiFlash store at `store_addr` with the
    /// given `timeout` (enforced across both connection establishment and RPC execution).
    // go: client-go tikvrpc.Request.TiFlashSystemTable L2
    pub async fn get_ti_flash_system_table(
        &self,
        store_addr: &str,
        req: kvrpcpb::TiFlashSystemTableRequest,
        timeout: Duration,
    ) -> Result<kvrpcpb::TiFlashSystemTableResponse> {
        let deadline = tokio::time::Instant::now() + timeout;
        let client = tokio::time::timeout(
            timeout,
            self.pd.kv_client_of_type(store_addr, StoreType::TiFlash),
        )
        .await
        .map_err(|_| {
            Error::StringError(format!(
                "connect to TiFlash store '{store_addr}' for GetTiFlashSystemTable timed out after {timeout:?}"
            ))
        })??;
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let resp = client.dispatch_with_timeout(&req, remaining).await?;
        resp.downcast::<kvrpcpb::TiFlashSystemTableResponse>()
            .map(|b| *b)
            .map_err(|_| internal_err!("unexpected response type for GetTiFlashSystemTable"))
    }

    /// Open a gRPC [`tonic::transport::Channel`] to `addr` using the cluster's
    /// [`SecurityManager`](crate::SecurityManager) (TLS, HTTP/2 keepalive, and a default
    /// [`DEFAULT_GRPC_CONNECT_TIMEOUT`] `Endpoint::connect_timeout` matching `grpc-go`'s 20 s
    /// `minConnectTimeout` on both initial dial and reconnects).
    ///
    /// Note: exposing `tonic::transport::Channel` ties this method to the crate's `tonic` major
    /// version (`0.12`).
    pub async fn connect_grpc(&self, addr: &str) -> Result<tonic::transport::Channel> {
        self.connect_grpc_with_timeout(addr, DEFAULT_GRPC_CONNECT_TIMEOUT)
            .await
    }

    /// Open a gRPC [`tonic::transport::Channel`] to `addr` using the cluster's
    /// [`SecurityManager`](crate::SecurityManager) with an explicit `Endpoint::connect_timeout`
    /// applied to both the initial dial and any subsequent reconnects on the returned channel.
    pub async fn connect_grpc_with_timeout(
        &self,
        addr: &str,
        timeout: Duration,
    ) -> Result<tonic::transport::Channel> {
        self.pd
            .security_mgr()
            .connect_with_timeout(addr, timeout, |ch| ch)
            .await
    }

    /// Return a point-in-time snapshot of all locks currently being resolved on snapshot read
    /// paths (`get`, `batch_get`, `scan`) for this client.
    // go: client-go txnlock.LockResolver.Resolving L1
    pub fn resolving_locks(&self) -> Vec<ResolvingLock> {
        self.pd
            .lock_resolver_state()
            .map(crate::transaction::LockResolverState::resolving)
            .unwrap_or_default()
    }

    /// Fetch the active scheduling operator (if any) for `region_id` from PD (`GetOperator` RPC).
    ///
    /// Matches Go `pd/client` (`client.go:1345-1364`): returns the raw
    /// [`pdpb::GetOperatorResponse`] without converting `header.error` (such as
    /// `"operator not found"`) into an `Err`.
    // go: pd/client pd.client.GetOperator L2
    pub async fn get_operator(&self, region_id: u64) -> Result<pdpb::GetOperatorResponse> {
        self.pd
            .pd_retry_client()
            .clone()
            .get_operator(region_id)
            .await
    }

    /// Check whether `region_id` currently has a running `scatter-region` operator on PD.
    ///
    /// Matches `client-go` `KVStore.CheckRegionInScattering` (`tikv/split_region.go:320-338`):
    /// returns `Ok(true)` iff PD reports `desc == b"scatter-region"` and
    /// `status == pdpb::OperatorStatus::Running`, `Ok(false)` for any other response (including
    /// `"operator not found"`), and retries transport errors using `BackoffType::RegionMiss`
    /// within a 20 s time budget.
    // go: client-go tikv.KVStore.CheckRegionInScattering L2
    pub async fn check_region_in_scattering(&self, region_id: u64) -> Result<bool> {
        let mut bo = Backoff::time_budget(20_000).start();
        self.check_region_in_scattering_with_backoff(region_id, &mut bo)
            .await
    }

    pub(crate) async fn check_region_in_scattering_with_backoff(
        &self,
        region_id: u64,
        bo: &mut Backoff,
    ) -> Result<bool> {
        loop {
            match self.get_operator(region_id).await {
                Ok(resp) => {
                    return Ok(resp.desc == b"scatter-region"
                        && resp.status == pdpb::OperatorStatus::Running as i32);
                }
                Err(err) => {
                    bo.backoff(BackoffType::RegionMiss, err).await?;
                }
            }
        }
    }

    /// Load and cache all regions overlapping `[start_key, end_key)` (empty `end_key` = `+inf`)
    /// directly from PD, preserving each region's full [`metapb::Region`] metadata (`peers`,
    /// epoch) and leader peer.
    ///
    /// Handles API v2 keyspace encoding/decoding for `[start_key, end_key)` and returned region
    /// bounds when the client is configured with a keyspace.
    // go: client-go locate.RegionCache.LoadRegionsInKeyRange L2
    pub async fn load_regions_in_key_range(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        max_sleep_ms: u64,
    ) -> Result<Vec<RegionWithLeader>> {
        let (start, end) = if matches!(self.keyspace, Keyspace::Enable { .. }) {
            encode_range_bytes(start_key, end_key, self.keyspace, KeyMode::Txn)
        } else {
            (start_key.to_vec(), end_key.to_vec())
        };
        let mut bo = Backoff::time_budget(max_sleep_ms).start();
        let regions = self
            .pd
            .load_regions_in_key_range(&mut bo, start, end)
            .await?;
        if !matches!(self.keyspace, Keyspace::Enable { .. }) {
            return Ok(regions);
        }
        regions
            .into_iter()
            .map(|region| decode_region_keyspace(region, self.keyspace))
            .collect()
    }

    /// Locate the region containing `key` through `RegionCache` (reading through to PD on cache
    /// miss), handling API v2 keyspace encoding/decoding when enabled.
    // go: client-go locate.RegionCache.LocateKey L2
    pub async fn locate_key(&self, key: &[u8]) -> Result<RegionWithLeader> {
        locate_key_with_pd(self.pd.as_ref(), self.keyspace, key).await
    }

    /// Issue a single-region `MvccGetByStartTs` RPC (`CommandPri::Low`, 3600 s execution
    /// deadline matching Go `pkg/store/helper/helper.go:242`) against the region containing `key`,
    /// retrying region and transport errors within `retry_backoff`.
    ///
    /// Returns the resolved [`RegionWithLeader`] (with decoded keyspace bounds when enabled)
    /// alongside the raw [`kvrpcpb::MvccGetByStartTsResponse`] (with `key` decoded from keyspace
    /// prefix when non-empty and `error` / `info` preserved intact for the caller).
    // go: client-go tikvrpc.CmdMvccGetByStartTs L2
    pub async fn mvcc_get_by_start_ts_in_region(
        &self,
        key: &[u8],
        start_ts: u64,
        retry_backoff: Backoff,
    ) -> Result<(RegionWithLeader, kvrpcpb::MvccGetByStartTsResponse)> {
        mvcc_get_by_start_ts_in_region_with_pd(
            self.pd.clone(),
            self.keyspace,
            key,
            start_ts,
            retry_backoff,
        )
        .await
    }
}

fn decode_region_keyspace(
    region: RegionWithLeader,
    keyspace: Keyspace,
) -> Result<RegionWithLeader> {
    if !matches!(keyspace, Keyspace::Enable { .. }) {
        return Ok(region);
    }
    let (decoded_start, decoded_end) = decode_range_checked(
        &region.region.start_key,
        &region.region.end_key,
        keyspace,
        KeyMode::Txn,
    )?;
    let mut meta = (*region.region).clone();
    meta.start_key = decoded_start;
    meta.end_key = decoded_end;
    let has_down_peers = region.has_down_peers();
    let mut decoded = RegionWithLeader::new(meta, region.leader).with_down_peers(has_down_peers);
    decoded.buckets = region.buckets;
    Ok(decoded)
}

pub(crate) async fn locate_key_with_pd(
    pd: &impl PdClient,
    keyspace: Keyspace,
    key: &[u8],
) -> Result<RegionWithLeader> {
    let encoded_key = Key::from(key.to_vec()).encode_keyspace(keyspace, KeyMode::Txn);
    let region = pd.region_for_key(&encoded_key).await?;
    decode_region_keyspace(region, keyspace)
}

/// Per-RPC execution deadline for `MvccGetByStartTs` (matching Go `pkg/store/helper/helper.go:242`
/// `SendReq(..., time.Hour)` and `client-go` `region_request.go:1395`).
const MVCC_GET_BY_START_TS_TIMEOUT: Duration = Duration::from_secs(3600);

pub(crate) async fn mvcc_get_by_start_ts_in_region_with_pd(
    pd: Arc<impl PdClient>,
    keyspace: Keyspace,
    key: &[u8],
    start_ts: u64,
    mut retry_backoff: Backoff,
) -> Result<(RegionWithLeader, kvrpcpb::MvccGetByStartTsResponse)> {
    if retry_backoff.is_unstarted_time_budget() {
        retry_backoff = retry_backoff.start();
    }
    let encoded_key = Key::from(key.to_vec()).encode_keyspace(keyspace, KeyMode::Txn);

    loop {
        let region = match pd.region_for_key(&encoded_key).await {
            Ok(region) => region,
            Err(err) => {
                retry_backoff.backoff(BackoffType::PdRpc, err).await?;
                continue;
            }
        };

        let store = match pd.clone().map_region_to_store(region.clone()).await {
            Ok(store) => store,
            Err(err) => {
                pd.invalidate_region_cache(region.ver_id()).await;
                retry_backoff.backoff(BackoffType::RegionMiss, err).await?;
                continue;
            }
        };

        let mut req = new_mvcc_get_by_start_ts_request(start_ts);
        if let Err(err) = req.set_leader(&region) {
            pd.invalidate_region_cache(region.ver_id()).await;
            retry_backoff.backoff(BackoffType::RegionMiss, err).await?;
            continue;
        }
        req.set_api_version(keyspace.api_version());
        req.set_max_execution_duration(MVCC_GET_BY_START_TS_TIMEOUT);

        // Downcast synchronously before any `.await` so the non-`Send` `Box<dyn Any>` never
        // crosses a suspension point (keeping the returned future `Send`).
        let dispatch_res = store.client.dispatch(&req).await.map(|resp_any| {
            resp_any
                .downcast::<kvrpcpb::MvccGetByStartTsResponse>()
                .map(|b| *b)
                .map_err(|_| internal_err!("unexpected response type for MvccGetByStartTs"))
        });
        let mut resp = match dispatch_res {
            Ok(Ok(resp)) => resp,
            Ok(Err(err)) => return Err(err),
            Err(err) => {
                pd.invalidate_region_cache(region.ver_id()).await;
                retry_backoff.backoff(BackoffType::TikvRpc, err).await?;
                continue;
            }
        };

        if let Some(region_err) = resp.region_error.take() {
            let ver_id = region.ver_id();
            if let Some(not_leader) = region_err.not_leader.as_ref() {
                if let Some(leader) = not_leader.leader.clone() {
                    let _ = pd.update_leader(ver_id, leader).await;
                } else {
                    pd.invalidate_region_cache(ver_id).await;
                }
            } else if let Some(epoch_not_match) = region_err.epoch_not_match.as_ref() {
                let leader_hint = region.leader.as_ref().map(|p| p.store_id);
                let _ = pd
                    .on_region_epoch_not_match(
                        ver_id,
                        leader_hint,
                        epoch_not_match.current_regions.clone(),
                    )
                    .await;
            } else {
                pd.invalidate_region_cache(ver_id).await;
            }
            retry_backoff
                .backoff(
                    BackoffType::RegionMiss,
                    Error::RegionError(Box::new(region_err)),
                )
                .await?;
            continue;
        }

        if !resp.key.is_empty() && matches!(keyspace, Keyspace::Enable { .. }) {
            resp.key = decode_key_checked(&resp.key, keyspace, KeyMode::Txn)?;
        }
        let decoded_region = decode_region_keyspace(region, keyspace)?;
        return Ok((decoded_region, resp));
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::sync::atomic::AtomicU8;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::task::Context;
    use std::task::Poll;

    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tonic::codegen::http;
    use tonic::codegen::Body;
    use tonic::codegen::BoxFuture;
    use tonic::codegen::Service;
    use tonic::codegen::StdError;
    use tonic::server::NamedService;
    use tonic::server::UnaryService;
    use tonic::transport::server::TcpIncoming;
    use tonic::transport::Server;

    use super::*;
    use crate::proto::deadlock;
    use crate::proto::diagnosticspb;
    use crate::Config;
    use crate::TransactionClient;

    #[derive(Clone)]
    struct MockPdService {
        addr: String,
        http_addr: String,
        stores: Vec<metapb::Store>,
        region: metapb::Region,
        get_members_calls: Arc<AtomicUsize>,
        /// 0 = running scatter-region, 1 = finished scatter-region, 2 = running balance-leader,
        /// 3 = header.error "operator not found" with empty desc, 4 = fail once with Unavailable then running scatter-region.
        operator_mode: Arc<AtomicU8>,
        operator_calls: Arc<AtomicUsize>,
    }

    impl NamedService for MockPdService {
        const NAME: &'static str = "pdpb.PD";
    }

    impl<B> Service<http::Request<B>> for MockPdService
    where
        B: Body + Send + 'static,
        B::Error: Into<StdError> + Send + 'static,
    {
        type Response = http::Response<tonic::body::BoxBody>;
        type Error = Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(
            &mut self,
            _cx: &mut Context<'_>,
        ) -> Poll<std::result::Result<(), Infallible>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: http::Request<B>) -> Self::Future {
            let this = self.clone();
            let path = req.uri().path().to_owned();
            Box::pin(async move {
                match path.as_str() {
                    "/pdpb.PD/GetMembers" => {
                        this.get_members_calls.fetch_add(1, Ordering::SeqCst);
                        let mut grpc =
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                        struct H(MockPdService);
                        impl UnaryService<pdpb::GetMembersRequest> for H {
                            type Response = pdpb::GetMembersResponse;
                            type Future = std::future::Ready<
                                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
                            >;
                            fn call(
                                &mut self,
                                _req: tonic::Request<pdpb::GetMembersRequest>,
                            ) -> Self::Future {
                                let leader = pdpb::Member {
                                    name: "pd-1".to_owned(),
                                    member_id: 1,
                                    client_urls: vec![
                                        format!("http://{}", self.0.addr),
                                        format!("http://{}", self.0.http_addr),
                                    ],
                                    ..Default::default()
                                };
                                std::future::ready(Ok(tonic::Response::new(
                                    pdpb::GetMembersResponse {
                                        header: Some(pdpb::ResponseHeader {
                                            cluster_id: 42,
                                            ..Default::default()
                                        }),
                                        members: vec![leader.clone()],
                                        leader: Some(leader),
                                        ..Default::default()
                                    },
                                )))
                            }
                        }
                        Ok(grpc.unary(H(this), req).await)
                    }
                    "/pdpb.PD/GetAllStores" => {
                        let mut grpc =
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                        struct H(Vec<metapb::Store>);
                        impl UnaryService<pdpb::GetAllStoresRequest> for H {
                            type Response = pdpb::GetAllStoresResponse;
                            type Future = std::future::Ready<
                                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
                            >;
                            fn call(
                                &mut self,
                                req: tonic::Request<pdpb::GetAllStoresRequest>,
                            ) -> Self::Future {
                                let exclude = req.into_inner().exclude_tombstone_stores;
                                let stores = if exclude {
                                    self.0
                                        .iter()
                                        .filter(|s| s.state != metapb::StoreState::Tombstone as i32)
                                        .cloned()
                                        .collect()
                                } else {
                                    self.0.clone()
                                };
                                std::future::ready(Ok(tonic::Response::new(
                                    pdpb::GetAllStoresResponse {
                                        header: Some(pdpb::ResponseHeader {
                                            cluster_id: 42,
                                            ..Default::default()
                                        }),
                                        stores,
                                    },
                                )))
                            }
                        }
                        Ok(grpc.unary(H(this.stores), req).await)
                    }
                    "/pdpb.PD/GetStore" => {
                        let mut grpc =
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                        struct H(Vec<metapb::Store>);
                        impl UnaryService<pdpb::GetStoreRequest> for H {
                            type Response = pdpb::GetStoreResponse;
                            type Future = std::future::Ready<
                                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
                            >;
                            fn call(
                                &mut self,
                                req: tonic::Request<pdpb::GetStoreRequest>,
                            ) -> Self::Future {
                                let id = req.into_inner().store_id;
                                let store = self.0.iter().find(|s| s.id == id).cloned();
                                let header = if store.is_none() {
                                    Some(pdpb::ResponseHeader {
                                        cluster_id: 42,
                                        error: Some(pdpb::Error {
                                            message: format!("invalid store ID {id}, not found"),
                                            ..Default::default()
                                        }),
                                    })
                                } else {
                                    Some(pdpb::ResponseHeader {
                                        cluster_id: 42,
                                        ..Default::default()
                                    })
                                };
                                std::future::ready(Ok(tonic::Response::new(
                                    pdpb::GetStoreResponse {
                                        header,
                                        store,
                                        ..Default::default()
                                    },
                                )))
                            }
                        }
                        Ok(grpc.unary(H(this.stores), req).await)
                    }
                    "/pdpb.PD/GetRegionByID" => {
                        let mut grpc =
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                        struct H(metapb::Region);
                        impl UnaryService<pdpb::GetRegionByIdRequest> for H {
                            type Response = pdpb::GetRegionResponse;
                            type Future = std::future::Ready<
                                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
                            >;
                            fn call(
                                &mut self,
                                req: tonic::Request<pdpb::GetRegionByIdRequest>,
                            ) -> Self::Future {
                                let id = req.into_inner().region_id;
                                let region = (id == self.0.id).then(|| self.0.clone());
                                let leader = region.as_ref().and_then(|r| r.peers.first().cloned());
                                std::future::ready(Ok(tonic::Response::new(
                                    pdpb::GetRegionResponse {
                                        header: Some(pdpb::ResponseHeader {
                                            cluster_id: 42,
                                            ..Default::default()
                                        }),
                                        region,
                                        leader,
                                        ..Default::default()
                                    },
                                )))
                            }
                        }
                        Ok(grpc.unary(H(this.region), req).await)
                    }
                    "/pdpb.PD/ScanRegions" => {
                        let mut grpc =
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                        struct H(metapb::Region);
                        impl UnaryService<pdpb::ScanRegionsRequest> for H {
                            type Response = pdpb::ScanRegionsResponse;
                            type Future = std::future::Ready<
                                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
                            >;
                            fn call(
                                &mut self,
                                _req: tonic::Request<pdpb::ScanRegionsRequest>,
                            ) -> Self::Future {
                                let leader = self.0.peers.first().cloned();
                                std::future::ready(Ok(tonic::Response::new(
                                    pdpb::ScanRegionsResponse {
                                        header: Some(pdpb::ResponseHeader {
                                            cluster_id: 42,
                                            ..Default::default()
                                        }),
                                        regions: vec![pdpb::Region {
                                            region: Some(self.0.clone()),
                                            leader,
                                            ..Default::default()
                                        }],
                                        ..Default::default()
                                    },
                                )))
                            }
                        }
                        Ok(grpc.unary(H(this.region), req).await)
                    }
                    "/pdpb.PD/GetOperator" => {
                        let mut grpc =
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                        let mode = this.operator_mode.load(Ordering::SeqCst);
                        let call_idx = this.operator_calls.fetch_add(1, Ordering::SeqCst);
                        struct H(u8, usize);
                        impl UnaryService<pdpb::GetOperatorRequest> for H {
                            type Response = pdpb::GetOperatorResponse;
                            type Future = std::future::Ready<
                                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
                            >;
                            fn call(
                                &mut self,
                                req: tonic::Request<pdpb::GetOperatorRequest>,
                            ) -> Self::Future {
                                let region_id = req.into_inner().region_id;
                                match self.0 {
                                    0 => std::future::ready(Ok(tonic::Response::new(
                                        pdpb::GetOperatorResponse {
                                            header: Some(pdpb::ResponseHeader {
                                                cluster_id: 42,
                                                ..Default::default()
                                            }),
                                            region_id,
                                            desc: b"scatter-region".to_vec(),
                                            status: pdpb::OperatorStatus::Running as i32,
                                            ..Default::default()
                                        },
                                    ))),
                                    1 => std::future::ready(Ok(tonic::Response::new(
                                        pdpb::GetOperatorResponse {
                                            header: Some(pdpb::ResponseHeader {
                                                cluster_id: 42,
                                                ..Default::default()
                                            }),
                                            region_id,
                                            desc: b"scatter-region".to_vec(),
                                            status: pdpb::OperatorStatus::Success as i32,
                                            ..Default::default()
                                        },
                                    ))),
                                    2 => std::future::ready(Ok(tonic::Response::new(
                                        pdpb::GetOperatorResponse {
                                            header: Some(pdpb::ResponseHeader {
                                                cluster_id: 42,
                                                ..Default::default()
                                            }),
                                            region_id,
                                            desc: b"balance-leader".to_vec(),
                                            status: pdpb::OperatorStatus::Running as i32,
                                            ..Default::default()
                                        },
                                    ))),
                                    3 => std::future::ready(Ok(tonic::Response::new(
                                        pdpb::GetOperatorResponse {
                                            header: Some(pdpb::ResponseHeader {
                                                cluster_id: 42,
                                                error: Some(pdpb::Error {
                                                    message: "operator not found".to_owned(),
                                                    ..Default::default()
                                                }),
                                            }),
                                            region_id,
                                            desc: Vec::new(),
                                            status: 0,
                                            ..Default::default()
                                        },
                                    ))),
                                    _ => {
                                        if self.1 == 0 {
                                            std::future::ready(Err(tonic::Status::unavailable(
                                                "transient pd operator error",
                                            )))
                                        } else {
                                            std::future::ready(Ok(tonic::Response::new(
                                                pdpb::GetOperatorResponse {
                                                    header: Some(pdpb::ResponseHeader {
                                                        cluster_id: 42,
                                                        ..Default::default()
                                                    }),
                                                    region_id,
                                                    desc: b"scatter-region".to_vec(),
                                                    status: pdpb::OperatorStatus::Running as i32,
                                                    ..Default::default()
                                                },
                                            )))
                                        }
                                    }
                                }
                            }
                        }
                        Ok(grpc.unary(H(mode, call_idx), req).await)
                    }
                    _ => Ok(http::Response::builder()
                        .status(200)
                        .header("grpc-status", "12")
                        .body(tonic::body::empty_body())
                        .unwrap()),
                }
            })
        }
    }

    #[derive(Clone)]
    struct MockResourceManagerService {
        groups: Vec<resource_manager::ResourceGroup>,
        /// 0 = ok, 1 = resp.error, 2 = gRPC Unavailable.
        mode: Arc<AtomicU8>,
        calls: Arc<AtomicUsize>,
    }

    impl NamedService for MockResourceManagerService {
        const NAME: &'static str = "resource_manager.ResourceManager";
    }

    impl<B> Service<http::Request<B>> for MockResourceManagerService
    where
        B: Body + Send + 'static,
        B::Error: Into<StdError> + Send + 'static,
    {
        type Response = http::Response<tonic::body::BoxBody>;
        type Error = Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(
            &mut self,
            _cx: &mut Context<'_>,
        ) -> Poll<std::result::Result<(), Infallible>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: http::Request<B>) -> Self::Future {
            let groups = self.groups.clone();
            let mode = self.mode.load(Ordering::SeqCst);
            self.calls.fetch_add(1, Ordering::SeqCst);
            let path = req.uri().path().to_owned();
            Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                if path == "/resource_manager.ResourceManager/ListResourceGroups" {
                    struct H(Vec<resource_manager::ResourceGroup>, u8);
                    impl UnaryService<resource_manager::ListResourceGroupsRequest> for H {
                        type Response = resource_manager::ListResourceGroupsResponse;
                        type Future = std::future::Ready<
                            std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
                        >;
                        fn call(
                            &mut self,
                            req: tonic::Request<resource_manager::ListResourceGroupsRequest>,
                        ) -> Self::Future {
                            assert!(!req.into_inner().with_ru_stats);
                            match self.1 {
                                1 => std::future::ready(Ok(tonic::Response::new(
                                    resource_manager::ListResourceGroupsResponse {
                                        error: Some(resource_manager::Error {
                                            message: "rm unavailable".to_owned(),
                                        }),
                                        groups: Vec::new(),
                                    },
                                ))),
                                2 => std::future::ready(Err(tonic::Status::unavailable(
                                    "rm transport error",
                                ))),
                                _ => std::future::ready(Ok(tonic::Response::new(
                                    resource_manager::ListResourceGroupsResponse {
                                        error: None,
                                        groups: self.0.clone(),
                                    },
                                ))),
                            }
                        }
                    }
                    return Ok(grpc.unary(H(groups, mode), req).await);
                }
                Ok(http::Response::builder()
                    .status(200)
                    .header("grpc-status", "12")
                    .body(tonic::body::empty_body())
                    .unwrap())
            })
        }
    }

    #[derive(Clone)]
    struct MockStoreGrpcService;

    impl NamedService for MockStoreGrpcService {
        const NAME: &'static str = "tikvpb.Tikv";
    }

    impl<B> Service<http::Request<B>> for MockStoreGrpcService
    where
        B: Body + Send + 'static,
        B::Error: Into<StdError> + Send + 'static,
    {
        type Response = http::Response<tonic::body::BoxBody>;
        type Error = Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(
            &mut self,
            _cx: &mut Context<'_>,
        ) -> Poll<std::result::Result<(), Infallible>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: http::Request<B>) -> Self::Future {
            let path = req.uri().path().to_owned();
            Box::pin(async move {
                match path.as_str() {
                    "/tikvpb.Tikv/GetLockWaitInfo" => {
                        let mut grpc =
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                        struct H;
                        impl UnaryService<kvrpcpb::GetLockWaitInfoRequest> for H {
                            type Response = kvrpcpb::GetLockWaitInfoResponse;
                            type Future = std::future::Ready<
                                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
                            >;
                            fn call(
                                &mut self,
                                _req: tonic::Request<kvrpcpb::GetLockWaitInfoRequest>,
                            ) -> Self::Future {
                                std::future::ready(Ok(tonic::Response::new(
                                    kvrpcpb::GetLockWaitInfoResponse {
                                        entries: vec![deadlock::WaitForEntry {
                                            txn: 100,
                                            wait_for_txn: 200,
                                            key_hash: 300,
                                            key: b"k1".to_vec(),
                                            ..Default::default()
                                        }],
                                        ..Default::default()
                                    },
                                )))
                            }
                        }
                        Ok(grpc.unary(H, req).await)
                    }
                    "/tikvpb.Tikv/GetTiFlashSystemTable" => {
                        let mut grpc =
                            tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                        struct H;
                        impl UnaryService<kvrpcpb::TiFlashSystemTableRequest> for H {
                            type Response = kvrpcpb::TiFlashSystemTableResponse;
                            type Future = std::future::Ready<
                                std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
                            >;
                            fn call(
                                &mut self,
                                req: tonic::Request<kvrpcpb::TiFlashSystemTableRequest>,
                            ) -> Self::Future {
                                let sql = req.into_inner().sql;
                                let payload = format!(r#"{{"sql":"{sql}"}}"#).into_bytes();
                                std::future::ready(Ok(tonic::Response::new(
                                    kvrpcpb::TiFlashSystemTableResponse { data: payload },
                                )))
                            }
                        }
                        Ok(grpc.unary(H, req).await)
                    }
                    _ => Ok(http::Response::builder()
                        .status(200)
                        .header("grpc-status", "12")
                        .body(tonic::body::empty_body())
                        .unwrap()),
                }
            })
        }
    }

    #[derive(Clone)]
    struct MockDiagnosticsService;

    impl NamedService for MockDiagnosticsService {
        const NAME: &'static str = "diagnosticspb.Diagnostics";
    }

    impl<B> Service<http::Request<B>> for MockDiagnosticsService
    where
        B: Body + Send + 'static,
        B::Error: Into<StdError> + Send + 'static,
    {
        type Response = http::Response<tonic::body::BoxBody>;
        type Error = Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(
            &mut self,
            _cx: &mut Context<'_>,
        ) -> Poll<std::result::Result<(), Infallible>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: http::Request<B>) -> Self::Future {
            let path = req.uri().path().to_owned();
            Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                if path == "/diagnosticspb.Diagnostics/server_info" {
                    struct H;
                    impl UnaryService<diagnosticspb::ServerInfoRequest> for H {
                        type Response = diagnosticspb::ServerInfoResponse;
                        type Future = std::future::Ready<
                            std::result::Result<tonic::Response<Self::Response>, tonic::Status>,
                        >;
                        fn call(
                            &mut self,
                            _req: tonic::Request<diagnosticspb::ServerInfoRequest>,
                        ) -> Self::Future {
                            std::future::ready(Ok(tonic::Response::new(
                                diagnosticspb::ServerInfoResponse {
                                    items: vec![diagnosticspb::ServerInfoItem {
                                        tp: "cpu".to_owned(),
                                        name: "cpu-logical-cores".to_owned(),
                                        pairs: vec![diagnosticspb::ServerInfoPair {
                                            key: "cores".to_owned(),
                                            value: "8".to_owned(),
                                        }],
                                    }],
                                },
                            )))
                        }
                    }
                    return Ok(grpc.unary(H, req).await);
                }
                Ok(http::Response::builder()
                    .status(200)
                    .header("grpc-status", "12")
                    .body(tonic::body::empty_body())
                    .unwrap())
            })
        }
    }

    #[tokio::test]
    async fn diag_client_end_to_end_pd_http_and_store_rpcs() {
        // 1. Start mock HTTP server for PD HTTP & node HTTP.
        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = http_listener.local_addr().unwrap().to_string();
        let http_srv = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = http_listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let (status, body) = match path {
                        "/pd/api/v1/stores" => ("200 OK", r#"{"count":2}"#),
                        "/pd/api/v2/ms/members/tso" => ("404 Not Found", "not found"),
                        _ => ("200 OK", "ok"),
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                });
            }
        });

        // 2. Start mock TiKV + Diagnostics gRPC server.
        let kv_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let kv_addr = kv_listener.local_addr().unwrap().to_string();
        let kv_incoming = TcpIncoming::from_listener(kv_listener, true, None).unwrap();
        let kv_srv = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(MockStoreGrpcService)
                .add_service(MockDiagnosticsService)
                .serve_with_incoming(kv_incoming)
                .await;
        });

        // 3. Start mock PD + ResourceManager gRPC server.
        let pd_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pd_addr = pd_listener.local_addr().unwrap().to_string();
        let pd_incoming = TcpIncoming::from_listener(pd_listener, true, None).unwrap();
        let stores = vec![
            metapb::Store {
                id: 1,
                address: kv_addr.clone(),
                state: metapb::StoreState::Up as i32,
                ..Default::default()
            },
            metapb::Store {
                id: 2,
                address: "127.0.0.1:3930".to_owned(),
                state: metapb::StoreState::Up as i32,
                labels: vec![metapb::StoreLabel {
                    key: "engine".to_owned(),
                    value: "tiflash".to_owned(),
                }],
                ..Default::default()
            },
            metapb::Store {
                id: 3,
                address: "127.0.0.1:20162".to_owned(),
                state: metapb::StoreState::Tombstone as i32,
                ..Default::default()
            },
        ];
        let region = metapb::Region {
            id: 77,
            start_key: Vec::new(),
            end_key: Vec::new(),
            region_epoch: Some(metapb::RegionEpoch {
                conf_ver: 1,
                version: 1,
            }),
            peers: vec![metapb::Peer {
                id: 78,
                store_id: 1,
                ..Default::default()
            }],
            ..Default::default()
        };
        let get_members_calls = Arc::new(AtomicUsize::new(0));
        let operator_mode = Arc::new(AtomicU8::new(0));
        let operator_calls = Arc::new(AtomicUsize::new(0));
        let rm_mode = Arc::new(AtomicU8::new(0));
        let rm_calls = Arc::new(AtomicUsize::new(0));
        let pd_service = MockPdService {
            addr: pd_addr.clone(),
            http_addr: http_addr.clone(),
            stores: stores.clone(),
            region,
            get_members_calls: get_members_calls.clone(),
            operator_mode: operator_mode.clone(),
            operator_calls: operator_calls.clone(),
        };
        let rm_service = MockResourceManagerService {
            groups: vec![resource_manager::ResourceGroup {
                name: "default".to_owned(),
                priority: 8,
                ..Default::default()
            }],
            mode: rm_mode.clone(),
            calls: rm_calls.clone(),
        };
        let pd_srv = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(pd_service)
                .add_service(rm_service)
                .serve_with_incoming(pd_incoming)
                .await;
        });

        let client = TransactionClient::new_with_config(
            vec![pd_addr.clone()],
            Config::default().with_timeout(Duration::from_secs(2)),
        )
        .await
        .unwrap();
        let diag = client.diag_client();

        // get_members & pd_http_urls
        let members = diag.get_members().await.unwrap();
        assert_eq!(members.members.len(), 1);
        assert_eq!(members.members[0].name, "pd-1");
        let urls = diag.pd_http_urls().await;
        assert_eq!(urls.len(), 2);
        assert_eq!(urls[1], format!("http://{http_addr}"));

        // get_all_stores (exclude_tombstone = false vs true)
        let all = diag.get_all_stores(false).await.unwrap();
        assert_eq!(all.len(), 3);
        let active = diag.get_all_stores(true).await.unwrap();
        assert_eq!(active.len(), 2);
        assert!(active
            .iter()
            .all(|s| s.state != metapb::StoreState::Tombstone as i32));

        // get_store (found & missing)
        let s1 = diag.get_store(1).await.unwrap();
        assert_eq!(s1.address, kv_addr);
        assert!(diag.get_store(999).await.is_err());

        // get_cached_tikv_stores: empty before store cache population, populated after read-through
        assert!(diag.get_cached_tikv_stores().await.is_empty());
        let _ = diag.pd.read_through_all_stores_for_test().await.unwrap();
        let cached_tikv = diag.get_cached_tikv_stores().await;
        assert_eq!(cached_tikv.len(), 1);
        assert_eq!(cached_tikv[0].id, 1);

        // get_region_by_id (found & not-found -> Ok(None))
        let r77 = diag.get_region_by_id(77).await.unwrap();
        assert_eq!(r77.as_ref().map(|r| r.id()), Some(77));
        assert!(diag.get_region_by_id(888).await.unwrap().is_none());

        // http_get_node (200 & 404)
        let (st, body) = diag
            .http_get_node(
                &http_addr,
                "/pd/api/v1/stores",
                &[],
                None,
                Duration::from_secs(2),
            )
            .await
            .unwrap();
        assert_eq!(st, 200);
        assert_eq!(body, br#"{"count":2}"#);
        let (st404, body404) = diag
            .http_get_node(
                &http_addr,
                "/pd/api/v2/ms/members/tso",
                &[],
                None,
                Duration::from_secs(2),
            )
            .await
            .unwrap();
        assert_eq!(st404, 404);
        assert_eq!(body404, b"not found");

        // pd_http_get fails over from gRPC-only URL[0] to HTTP URL[1]
        let (st, body) = diag
            .pd_http_get("/pd/api/v1/stores", &[], None, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(st, 200);
        assert_eq!(body, br#"{"count":2}"#);

        // list_resource_groups (success, PD resp.error, and gRPC error all make 1 call with 0 reconnects)
        let groups = diag.list_resource_groups().await.unwrap();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].name, "default");
        assert_eq!(rm_calls.load(Ordering::SeqCst), 1);

        let members_before_rm_err = get_members_calls.load(Ordering::SeqCst);
        rm_mode.store(1, Ordering::SeqCst);
        let rm_err = diag.list_resource_groups().await.unwrap_err();
        assert!(rm_err.to_string().contains("rm unavailable"));
        assert_eq!(
            rm_calls.load(Ordering::SeqCst),
            2,
            "resp.error must fail fast on a single RPC without retrying"
        );
        assert_eq!(
            get_members_calls.load(Ordering::SeqCst),
            members_before_rm_err,
            "resp.error must not trigger PD reconnect"
        );

        rm_mode.store(2, Ordering::SeqCst);
        let grpc_err = diag.list_resource_groups().await.unwrap_err();
        assert!(grpc_err.to_string().contains("rm transport error"));
        assert_eq!(
            rm_calls.load(Ordering::SeqCst),
            3,
            "gRPC error must fail fast on a single RPC without retrying"
        );
        assert_eq!(
            get_members_calls.load(Ordering::SeqCst),
            members_before_rm_err,
            "gRPC error must not trigger PD reconnect"
        );

        // get_lock_wait_info & get_ti_flash_system_table
        let lock_waits = diag
            .get_lock_wait_info(&kv_addr, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(lock_waits.entries.len(), 1);
        assert_eq!(lock_waits.entries[0].txn, 100);
        assert_eq!(lock_waits.entries[0].wait_for_txn, 200);

        let tf_resp = diag
            .get_ti_flash_system_table(
                &kv_addr,
                kvrpcpb::TiFlashSystemTableRequest {
                    sql: "SELECT * FROM system.dt_tables".to_owned(),
                },
                Duration::from_secs(2),
            )
            .await
            .unwrap();
        assert_eq!(tf_resp.data, br#"{"sql":"SELECT * FROM system.dt_tables"}"#);

        // connect_grpc works for DiagnosticsClient
        let ch = diag.connect_grpc(&kv_addr).await.unwrap();
        let mut diag_grpc = diagnosticspb::diagnostics_client::DiagnosticsClient::new(ch);
        let info = diag_grpc
            .server_info(diagnosticspb::ServerInfoRequest::default())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(info.items.len(), 1);
        assert_eq!(info.items[0].name, "cpu-logical-cores");

        // resolving_locks exposes LockResolverState snapshot
        assert!(diag.resolving_locks().is_empty());
        let tok = diag
            .pd
            .lock_resolver_state()
            .unwrap()
            .record_resolving_locks(
                &[kvrpcpb::LockInfo {
                    key: b"lk".to_vec(),
                    primary_lock: b"lp".to_vec(),
                    lock_version: 321,
                    ..Default::default()
                }],
                654,
            );
        assert_eq!(
            diag.resolving_locks(),
            vec![ResolvingLock {
                txn_id: 654,
                lock_txn_id: 321,
                key: b"lk".to_vec(),
                primary: b"lp".to_vec(),
            }]
        );
        diag.pd
            .lock_resolver_state()
            .unwrap()
            .resolve_locks_done(654, tok);
        assert!(diag.resolving_locks().is_empty());

        // get_operator & check_region_in_scattering (running, finished, non-scatter,
        // header.error "operator not found", and transient gRPC retry)
        operator_mode.store(0, Ordering::SeqCst);
        let op = diag.get_operator(77).await.unwrap();
        assert_eq!(op.desc, b"scatter-region");
        assert_eq!(op.status, pdpb::OperatorStatus::Running as i32);
        assert!(diag.check_region_in_scattering(77).await.unwrap());

        operator_mode.store(1, Ordering::SeqCst);
        assert!(!diag.check_region_in_scattering(77).await.unwrap());

        operator_mode.store(2, Ordering::SeqCst);
        assert!(!diag.check_region_in_scattering(77).await.unwrap());

        operator_mode.store(3, Ordering::SeqCst);
        let not_found_op = diag.get_operator(77).await.unwrap();
        assert!(not_found_op
            .header
            .as_ref()
            .and_then(|h| h.error.as_ref())
            .is_some());
        assert!(
            !diag.check_region_in_scattering(77).await.unwrap(),
            "PD 'operator not found' header error must return Ok(false) immediately"
        );

        operator_calls.store(0, Ordering::SeqCst);
        operator_mode.store(4, Ordering::SeqCst);
        assert!(diag.check_region_in_scattering(77).await.unwrap());
        assert!(operator_calls.load(Ordering::SeqCst) >= 2);

        // load_regions_in_key_range preserves metapb::Region peers and leader
        let loaded = diag
            .load_regions_in_key_range(b"", b"", 5_000)
            .await
            .unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].id(), 77);
        assert_eq!(loaded[0].region.peers.len(), 1);
        assert_eq!(loaded[0].region.peers[0].id, 78);
        assert_eq!(loaded[0].leader.as_ref().map(|p| p.store_id), Some(1));

        http_srv.abort();
        kv_srv.abort();
        pd_srv.abort();
    }

    #[tokio::test]
    async fn locate_key_and_mvcc_get_by_start_ts_in_region_retry_and_keyspace() {
        use std::any::Any;
        use std::sync::atomic::AtomicUsize;

        use crate::mock::MockKvClient;
        use crate::mock::MockPdClient;
        use crate::proto::errorpb;

        let calls = Arc::new(AtomicUsize::new(0));
        let calls_hook = calls.clone();
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                let r = req
                    .downcast_ref::<kvrpcpb::MvccGetByStartTsRequest>()
                    .expect("expected MvccGetByStartTsRequest");
                assert_eq!(r.start_ts, 424242);
                assert_eq!(
                    r.context.as_ref().map(|c| c.priority),
                    Some(kvrpcpb::CommandPri::Low as i32),
                    "MvccGetByStartTs must use CommandPri::Low"
                );
                assert_eq!(
                    r.context.as_ref().map(|c| c.max_execution_duration_ms),
                    Some(3_600_000),
                    "MvccGetByStartTs must carry 3600 s execution deadline"
                );
                let n = calls_hook.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    return Ok(Box::new(kvrpcpb::MvccGetByStartTsResponse {
                        region_error: Some(errorpb::Error {
                            epoch_not_match: Some(errorpb::EpochNotMatch::default()),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                Ok(Box::new(kvrpcpb::MvccGetByStartTsResponse {
                    key: b"found_key".to_vec(),
                    info: Some(kvrpcpb::MvccInfo::default()),
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));

        // Ensure the futures returned by locate_key and mvcc_get_by_start_ts_in_region are Send
        // (required by async trait callers such as tidb-rs).
        fn assert_send<T: Send>(_: &T) {}
        let locate_fut = locate_key_with_pd(pd.as_ref(), Keyspace::Disable, b"a");
        assert_send(&locate_fut);
        let region = locate_fut.await.unwrap();
        assert_eq!(region.id(), 2);

        // Retry on EpochNotMatch then succeed on attempt #2
        let mvcc_fut = mvcc_get_by_start_ts_in_region_with_pd(
            pd.clone(),
            Keyspace::Disable,
            b"a",
            424242,
            Backoff::no_jitter_backoff(1, 5, 3),
        );
        assert_send(&mvcc_fut);
        let (resolved_region, resp) = mvcc_fut.await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(resolved_region.id(), 2);
        assert_eq!(resp.key, b"found_key");
        assert!(resp.info.is_some());

        // Error string in response is preserved intact (not converted to Err)
        let pd_err = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                assert!(req.is::<kvrpcpb::MvccGetByStartTsRequest>());
                Ok(Box::new(kvrpcpb::MvccGetByStartTsResponse {
                    error: "mock tikv mvcc error".to_owned(),
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let (_, err_resp) = mvcc_get_by_start_ts_in_region_with_pd(
            pd_err,
            Keyspace::Disable,
            b"a",
            424242,
            Backoff::no_backoff(),
        )
        .await
        .unwrap();
        assert_eq!(err_resp.error, "mock tikv mvcc error");

        // Exhausted backoff on persistent RegionError terminates cleanly
        let pd_stuck = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                assert!(req.is::<kvrpcpb::MvccGetByStartTsRequest>());
                Ok(Box::new(kvrpcpb::MvccGetByStartTsResponse {
                    region_error: Some(errorpb::Error {
                        region_not_found: Some(errorpb::RegionNotFound { region_id: 1 }),
                        ..Default::default()
                    }),
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let exhausted = mvcc_get_by_start_ts_in_region_with_pd(
            pd_stuck,
            Keyspace::Disable,
            b"a",
            424242,
            Backoff::no_backoff(),
        )
        .await;
        assert!(exhausted.is_err());

        // API v2 keyspace decoding strips prefix on returned key
        let ks = Keyspace::Enable { keyspace_id: 7 };
        let encoded_found: Vec<u8> = Key::from(b"user_key".to_vec())
            .encode_keyspace(ks, KeyMode::Txn)
            .into();
        let pd_ks = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                let r = req
                    .downcast_ref::<kvrpcpb::MvccGetByStartTsRequest>()
                    .expect("expected MvccGetByStartTsRequest");
                assert_eq!(
                    r.context.as_ref().map(|c| c.api_version),
                    Some(kvrpcpb::ApiVersion::V2 as i32)
                );
                Ok(Box::new(kvrpcpb::MvccGetByStartTsResponse {
                    key: encoded_found.clone(),
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let (_, ks_resp) = mvcc_get_by_start_ts_in_region_with_pd(
            pd_ks,
            ks,
            b"user_key",
            100,
            Backoff::no_backoff(),
        )
        .await
        .unwrap();
        assert_eq!(ks_resp.key, b"user_key");
    }

    #[tokio::test]
    async fn test_connect_grpc_with_timeout_bounds_initial_dial_and_reconnect() {
        use std::io::Write;
        use tokio::sync::oneshot;
        use tonic::transport::Identity;
        use tonic::transport::ServerTlsConfig;

        use crate::common::security::tests::{
            TEST_CA_CERT_PEM, TEST_SERVER_CERT_PEM, TEST_SERVER_KEY_PEM,
        };

        assert_eq!(DEFAULT_GRPC_CONNECT_TIMEOUT, Duration::from_secs(20));

        let dir = tempfile::tempdir().unwrap();
        let ca_path = dir.path().join("ca.pem");
        std::fs::File::create(&ca_path)
            .unwrap()
            .write_all(TEST_CA_CERT_PEM.as_bytes())
            .unwrap();

        let server_tls = || {
            ServerTlsConfig::new().identity(Identity::from_pem(
                TEST_SERVER_CERT_PEM,
                TEST_SERVER_KEY_PEM,
            ))
        };

        // 1. Start a TLS mock Diagnostics gRPC server on an ephemeral port we can later rebind.
        let diag_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let diag_sock_addr = diag_listener.local_addr().unwrap();
        let diag_addr = diag_sock_addr.to_string();
        let diag_incoming = TcpIncoming::from_listener(diag_listener, true, None).unwrap();
        let (diag_shutdown_tx, diag_shutdown_rx) = oneshot::channel::<()>();
        let diag_srv = tokio::spawn(async move {
            let _ = Server::builder()
                .tls_config(server_tls())
                .unwrap()
                .add_service(MockDiagnosticsService)
                .serve_with_incoming_shutdown(diag_incoming, async move {
                    let _ = diag_shutdown_rx.await;
                })
                .await;
        });

        // 2. Start a TLS mock PD gRPC server so TransactionClient boots with TLS SecurityManager.
        let pd_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pd_addr = pd_listener.local_addr().unwrap().to_string();
        let pd_incoming = TcpIncoming::from_listener(pd_listener, true, None).unwrap();
        let pd_service = MockPdService {
            addr: pd_addr.clone(),
            http_addr: pd_addr.clone(),
            stores: Vec::new(),
            region: metapb::Region::default(),
            get_members_calls: Arc::new(AtomicUsize::new(0)),
            operator_mode: Arc::new(AtomicU8::new(0)),
            operator_calls: Arc::new(AtomicUsize::new(0)),
        };
        let pd_srv = tokio::spawn(async move {
            let _ = Server::builder()
                .tls_config(server_tls())
                .unwrap()
                .add_service(pd_service)
                .serve_with_incoming(pd_incoming)
                .await;
        });

        // 3. Start a stalled TCP listener that accepts sockets and never completes the TLS handshake.
        let stalled_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stalled_addr = stalled_listener.local_addr().unwrap().to_string();
        let stalled_srv = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = stalled_listener.accept().await {
                held.push(stream);
            }
        });

        let client = TransactionClient::new_with_config(
            vec![pd_addr.clone()],
            Config::default()
                .with_timeout(Duration::from_secs(2))
                .with_security(ca_path.to_str().unwrap(), "", ""),
        )
        .await
        .unwrap();
        let diag = client.diag_client();

        // Initial dial to stalled peer must fail cleanly at the configured connect timeout (not hang).
        let start = tokio::time::Instant::now();
        let err = tokio::time::timeout(
            Duration::from_secs(3),
            diag.connect_grpc_with_timeout(&stalled_addr, Duration::from_millis(200)),
        )
        .await
        .expect("initial stalled dial must not hang past 3s")
        .expect_err("stalled handshake must time out");
        let elapsed = start.elapsed();
        assert!(
            elapsed >= Duration::from_millis(150) && elapsed < Duration::from_secs(3),
            "expected connect timeout near 200ms, got elapsed={elapsed:?}, err={err:?}"
        );

        // Cached channel connected via connect_grpc_with_timeout must also bound subsequent reconnects.
        let ch = diag
            .connect_grpc_with_timeout(&diag_addr, Duration::from_millis(250))
            .await
            .unwrap();
        let mut diag_grpc = diagnosticspb::diagnostics_client::DiagnosticsClient::new(ch.clone());
        let info = diag_grpc
            .server_info(diagnosticspb::ServerInfoRequest::default())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(info.items.len(), 1);

        // Shut down the healthy TLS server and rebind the exact same port to a stalled listener.
        let _ = diag_shutdown_tx.send(());
        let _ = diag_srv.await;
        let rebound_listener = TcpListener::bind(diag_sock_addr).await.unwrap();
        let rebound_srv = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = rebound_listener.accept().await {
                held.push(stream);
            }
        });

        // Issue RPCs on the cached channel without any per-request timeout: the first call may
        // observe the old connection closing immediately, and the reconnect attempt against the
        // stalled listener must fail within the baked-in 250ms connect_timeout rather than hanging.
        let mut saw_bounded_reconnect_err = false;
        for _ in 0..3 {
            let call_start = tokio::time::Instant::now();
            let res = tokio::time::timeout(
                Duration::from_secs(3),
                diag_grpc.server_info(diagnosticspb::ServerInfoRequest::default()),
            )
            .await
            .expect("cached channel reconnect must not hang past 3s");
            assert!(res.is_err(), "RPC to stalled rebound server must fail");
            if call_start.elapsed() >= Duration::from_millis(150) {
                saw_bounded_reconnect_err = true;
                break;
            }
        }
        assert!(
            saw_bounded_reconnect_err,
            "expected cached channel reconnect to hit the 250ms Endpoint::connect_timeout"
        );

        rebound_srv.abort();
        stalled_srv.abort();
        pd_srv.abort();
    }
}
