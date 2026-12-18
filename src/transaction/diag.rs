// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Read-only cluster diagnostic facade ([`DiagClient`]) exposed via
//! [`TransactionClient::diag_client`](crate::TransactionClient::diag_client).
//!
//! All methods are strictly read-only and additive; HTTP diagnostic calls use an independent
//! per-address [`DiagHttpClient`] that never shares connection slots or TLS cache state with
//! `SafeTsCache`'s `PdHttpClient`.

use std::sync::Arc;
use std::time::Duration;

use crate::internal_err;
use crate::pd::DiagHttpClient;
use crate::pd::PdClient;
use crate::pd::PdRpcClient;
use crate::pd::RetryClientTrait;
use crate::proto::kvrpcpb;
use crate::proto::metapb;
use crate::proto::pdpb;
use crate::proto::resource_manager;
use crate::region::RegionWithLeader;
use crate::store::StoreType;
use crate::Error;
use crate::Result;

/// Read-only diagnostic facade for querying PD, TiKV, TiFlash, and cluster nodes.
///
/// Obtained via [`TransactionClient::diag_client`](crate::TransactionClient::diag_client).
/// Cheap to clone (`Arc`-backed).
#[derive(Clone)]
pub struct DiagClient {
    pd: Arc<PdRpcClient>,
    diag_http: Arc<DiagHttpClient>,
}

impl DiagClient {
    pub(crate) fn new(pd: Arc<PdRpcClient>) -> Self {
        let diag_http = pd.diag_http_client();
        Self { pd, diag_http }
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
    /// [`SecurityManager`](crate::SecurityManager) (TLS and HTTP/2 keepalive settings).
    ///
    /// Note: exposing `tonic::transport::Channel` ties this method to the crate's `tonic` major
    /// version (`0.12`).
    pub async fn connect_grpc(&self, addr: &str) -> Result<tonic::transport::Channel> {
        self.pd.security_mgr().connect(addr, |ch| ch).await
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
        let rm_mode = Arc::new(AtomicU8::new(0));
        let rm_calls = Arc::new(AtomicUsize::new(0));
        let pd_service = MockPdService {
            addr: pd_addr.clone(),
            http_addr: http_addr.clone(),
            stores: stores.clone(),
            region,
            get_members_calls: get_members_calls.clone(),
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

        http_srv.abort();
        kv_srv.abort();
        pd_srv.abort();
    }
}
