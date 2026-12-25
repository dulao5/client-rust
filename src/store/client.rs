// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

use std::any::Any;
use std::cell::Cell;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;

use async_trait::async_trait;
use derive_new::new;
use log::info;
use tonic::codec::CompressionEncoding;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::Channel;

use super::liveness;
use super::liveness::Liveness;
use super::BatchConfig;
use super::BatchConn;
use super::BatchGrpc;
use super::Request;
use crate::proto::metapb;
use crate::proto::tikvpb::tikv_client::TikvClient;
use crate::Result;
use crate::SecurityManager;

/// A trait for connecting to TiKV stores.
#[async_trait]
pub trait KvConnect: Sized + Send + Sync + 'static {
    type KvClient: KvClient + Clone + Send + Sync + 'static;

    async fn connect(&self, address: &str) -> Result<Self::KvClient>;

    /// Connect to a store of the given engine. client-go batches requests only to TiKV
    /// stores (`RPCClient.sendRequest`, internal/client/client.go:586-589); the default
    /// ignores the engine.
    async fn connect_store(&self, address: &str, _store_type: StoreType) -> Result<Self::KvClient> {
        self.connect(address).await
    }

    /// Ask the store at `address` whether it is alive, after a connection-level failure
    /// (client-go `invokeKVStatusAPI`). The caller bounds the call with
    /// [`liveness::STORE_LIVENESS_TIMEOUT`]. The default says reachable: a connector that
    /// cannot tell never makes a store be skipped.
    async fn check_liveness(&self, _address: &str) -> Liveness {
        Liveness::Reachable
    }

    /// Divide the connections to each store among `runtimes` (see
    /// [`TransactionClient::with_request_runtimes`](crate::TransactionClient::with_request_runtimes)).
    /// Returns `false` if that was done before, or if the connector does not support it (the
    /// default).
    fn set_request_runtimes(&self, _runtimes: Vec<tokio::runtime::Handle>) -> bool {
        false
    }
}

// go: client-go tikv.NewRPCClient L3
// go: client-go client.NewRPCClient L3
#[derive(new, Clone)]
pub struct TikvConnect {
    security_mgr: Arc<SecurityManager>,
    timeout: Duration,
    grpc_max_decoding_message_size: usize,
    #[new(value = "1")]
    connection_count: usize,
    #[new(default)]
    batch: BatchConfig,
    #[new(default)]
    request_runtimes: Arc<OnceLock<RequestRuntimes>>,
}

/// The runtimes that share the connections to each store, in order: neighbours share one.
struct RequestRuntimes(Vec<tokio::runtime::Handle>);

thread_local! {
    /// The runtime of this thread, looked up at its first request: the lookup copies a reference
    /// count that all threads of the runtime share. A thread that changes its runtime later only
    /// uses a connection that is not the best one.
    static THREAD_RUNTIME: Cell<Option<tokio::runtime::Id>> = const { Cell::new(None) };
}

impl RequestRuntimes {
    /// The connection (of `connections`) of runtime `index`: runtimes are spread evenly over the
    /// connections, or each has its own when there are enough.
    fn connection_of(&self, index: usize, connections: usize) -> usize {
        let runtimes = self.0.len();
        if runtimes >= connections {
            index * connections / runtimes
        } else {
            // The first connection whose home is this runtime.
            (index * connections).div_ceil(runtimes)
        }
    }

    /// The runtime that opens `connection` and so runs its background tasks: the first one that
    /// uses it.
    fn home_of(&self, connection: usize, connections: usize) -> &tokio::runtime::Handle {
        let runtimes = self.0.len();
        if runtimes >= connections {
            &self.0[(connection * runtimes).div_ceil(connections)]
        } else {
            &self.0[connection * runtimes / connections]
        }
    }

    /// The calling thread's runtime among these.
    fn current(&self) -> Option<usize> {
        let id = THREAD_RUNTIME.with(|cell| {
            cell.get().or_else(|| {
                let id = tokio::runtime::Handle::try_current().ok()?.id();
                cell.set(Some(id));
                Some(id)
            })
        })?;
        self.0.iter().position(|runtime| runtime.id() == id)
    }
}

impl TikvConnect {
    /// Open `count` connections (at least one) to each store.
    #[must_use]
    pub fn with_connection_count(mut self, count: usize) -> Self {
        self.connection_count = count.max(1);
        self
    }

    /// Batch requests over `BatchCommands` streams as configured (client-go's
    /// `max-batch-size` and related knobs; `max_batch_size == 0` sends unary RPCs only).
    #[must_use]
    pub fn with_batch_config(mut self, batch: BatchConfig) -> Self {
        self.batch = batch;
        self
    }

    /// One connection to the store at `address`: its unary client and its batch stream's client.
    async fn connect_one(&self, address: &str) -> Result<(TikvClient<Channel>, BatchGrpc)> {
        let max_decoding = self.grpc_max_decoding_message_size;
        self.security_mgr
            .connect_with_timeout(address, self.timeout, move |channel| {
                // The batch stream's client: the same connection and settings.
                let batch_grpc = BatchGrpc::new(channel.clone())
                    .max_decoding_message_size(max_decoding)
                    .accept_compressed(CompressionEncoding::Gzip);
                let client = TikvClient::new(channel)
                    .max_decoding_message_size(max_decoding)
                    .accept_compressed(CompressionEncoding::Gzip);
                (client, batch_grpc)
            })
            .await
    }
}

/// Run `task` on `runtime` and wait for it; a panic continues here.
async fn on_runtime<T: Send + 'static>(
    runtime: &tokio::runtime::Handle,
    task: impl std::future::Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    match runtime.spawn(task).await {
        Ok(res) => res,
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        Err(e) => Err(crate::Error::JoinError(e)),
    }
}

// go: client-go locate.Store.StoreType L1
/// The engine of a store (client-go `tikvrpc.EndpointType`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreType {
    TiKV,
    TiFlash,
    TiFlashCompute,
}

impl StoreType {
    // go: client-go tikv.GetStoreTypeByMeta L1
    // go: client-go tikvrpc.GetStoreTypeByMeta L1
    /// client-go `tikvrpc.GetStoreTypeByMeta` (tikvrpc/endpoint.go:81-91): by the store's
    /// `engine` label.
    pub fn of_store(store: &metapb::Store) -> StoreType {
        for label in &store.labels {
            if label.key == "engine" && label.value == "tiflash" {
                return StoreType::TiFlash;
            }
            if label.key == "engine" && label.value == "tiflash_compute" {
                return StoreType::TiFlashCompute;
            }
        }
        StoreType::TiKV
    }
}

#[async_trait]
impl KvConnect for TikvConnect {
    type KvClient = KvRpcClient;

    async fn connect(&self, address: &str) -> Result<KvRpcClient> {
        self.connect_store(address, StoreType::TiKV).await
    }

    // go: client-go client.connArray.Init L3
    // go: client-go client.newConnArray L3
    async fn connect_store(&self, address: &str, store_type: StoreType) -> Result<KvRpcClient> {
        let connections = self.connection_count.max(1);
        let runtimes = self.request_runtimes.get();
        let mut clients = Vec::with_capacity(connections);
        let mut batch_grpcs = Vec::with_capacity(connections);
        for i in 0..connections {
            let (client, batch_grpc) = match runtimes {
                Some(runtimes) => {
                    // The connection's background tasks run where it is opened.
                    let (connect, target) = (self.clone(), address.to_owned());
                    on_runtime(runtimes.home_of(i, connections), async move {
                        connect.connect_one(&target).await
                    })
                    .await?
                }
                None => self.connect_one(address).await?,
            };
            clients.push(client);
            batch_grpcs.push(batch_grpc);
        }
        let mut client = KvRpcClient::with_clients(clients);
        // client-go `connArray.Init` (internal/client/client.go:309-311, :386-388): the batch
        // client runs over the same connections when `max-batch-size > 0`, for TiKV stores
        // only (`enableBatch := req.StoreTp == tikvrpc.TiKV`, :588).
        if self.batch.max_batch_size > 0 && store_type == StoreType::TiKV {
            client.batch = Some(Arc::new(BatchConn::start(
                address,
                &batch_grpcs,
                self.batch.clone(),
            )));
            if let Some(runtimes) = runtimes {
                let mut own_batches = Vec::with_capacity(connections);
                for (i, grpc) in batch_grpcs.into_iter().enumerate() {
                    let (target, cfg) = (address.to_owned(), self.batch.clone());
                    let batch = on_runtime(runtimes.home_of(i, connections), async move {
                        Ok(BatchConn::start(&target, &[grpc], cfg))
                    })
                    .await?;
                    own_batches.push(batch);
                }
                client.own_batches = Some(Arc::new(OwnBatches {
                    runtimes: self.request_runtimes.clone(),
                    batches: own_batches,
                }));
            }
        }
        Ok(client)
    }

    fn set_request_runtimes(&self, runtimes: Vec<tokio::runtime::Handle>) -> bool {
        !runtimes.is_empty() && self.request_runtimes.set(RequestRuntimes(runtimes)).is_ok()
    }

    // go: client-go locate.invokeKVStatusAPI L2
    /// client-go `invokeKVStatusAPI` (internal/locate/store_cache.go): a new connection (not
    /// the request pool) and one `grpc.health.v1.Health/Check` for the whole server.
    async fn check_liveness(&self, address: &str) -> Liveness {
        let timeout = liveness::STORE_LIVENESS_TIMEOUT;
        // go: client-go locate.createKVHealthClient L2
        let mut grpc = match self
            .security_mgr
            .connect_with_timeout(address, timeout, tonic::client::Grpc::new)
            .await
        {
            Ok(grpc) => grpc,
            Err(e) => {
                info!(store = address, error:% = e; "[health check] create grpc connection failed");
                return Liveness::Unreachable;
            }
        };
        if let Err(e) = grpc.ready().await {
            info!(store = address, error:% = e; "[health check] create grpc connection failed");
            return Liveness::Unreachable;
        }
        let mut request = tonic::Request::new(liveness::HealthCheckRequest::default());
        request.set_timeout(timeout);
        let response = grpc
            .unary::<_, liveness::HealthCheckResponse, _>(
                request,
                PathAndQuery::from_static(liveness::HEALTH_CHECK_PATH),
                tonic::codec::ProstCodec::default(),
            )
            .await;
        match response {
            Ok(response) => {
                let status = response.into_inner().status;
                let liveness = liveness::liveness_of_status(status);
                if liveness == Liveness::Unknown {
                    info!(store = address; "[health check] check health returns unknown");
                } else if liveness != Liveness::Reachable {
                    info!(
                        status:% = liveness::ServingStatusDisplay(status);
                        "[health check] service not serving"
                    );
                }
                liveness
            }
            Err(status) => {
                info!(store = address, error:% = status; "[health check] check health error");
                Liveness::Unreachable
            }
        }
    }
}

#[async_trait]
pub trait KvClient {
    async fn dispatch(&self, req: &dyn Request) -> Result<Box<dyn Any>>;
}

// go: client-go client.connArray.Close L3
/// This client handles requests for a single TiKV node. It converts the data
/// types and abstractions of the client program into the grpc data types.
/// Like client-go (`RPCClient.sendRequest`, internal/client/client.go:619-627), a request that
/// has a `BatchCommands` form ([`Request::batch_cmd`]) goes through the node's batch client
/// when batching is on; any other is a unary RPC, spread round-robin over one or more
/// connections to the node. Each request is sent with client-go's RPC timeout for its kind
/// ([`Request::default_timeout`]) or its own deadline.
#[derive(Clone)]
pub struct KvRpcClient {
    rpc_clients: Arc<[TikvClient<Channel>]>,
    next: Arc<AtomicUsize>,
    pub(super) batch: Option<Arc<BatchConn>>,
    /// With request runtimes: the batch transports of single connections.
    own_batches: Option<Arc<OwnBatches>>,
}

/// One batch transport per connection, for the runtimes that share the connection.
struct OwnBatches {
    runtimes: Arc<OnceLock<RequestRuntimes>>,
    batches: Vec<BatchConn>,
}

impl OwnBatches {
    /// The transport of the calling thread's runtime.
    fn of_caller(&self) -> Option<&BatchConn> {
        let runtimes = self.runtimes.get()?;
        let connection = runtimes.connection_of(runtimes.current()?, self.batches.len());
        self.batches.get(connection)
    }
}

impl KvRpcClient {
    pub fn new(rpc_client: TikvClient<Channel>) -> Self {
        Self::with_clients(vec![rpc_client])
    }

    /// A client over several connections to the same node (`rpc_clients` must not be empty).
    pub fn with_clients(rpc_clients: Vec<TikvClient<Channel>>) -> Self {
        assert!(!rpc_clients.is_empty(), "at least one connection");
        KvRpcClient {
            rpc_clients: rpc_clients.into(),
            next: Arc::new(AtomicUsize::new(0)),
            batch: None,
            own_batches: None,
        }
    }

    // go: client-go client.connArray.Get L2
    fn pick(&self) -> &TikvClient<Channel> {
        let n = self.rpc_clients.len();
        if n == 1 {
            return &self.rpc_clients[0];
        }
        &self.rpc_clients[self.next.fetch_add(1, Ordering::Relaxed) % n]
    }

    /// Dispatch a unary request with an explicit RPC timeout (used by diagnostic store RPCs such
    /// as `GetLockWaitInfo` and `GetTiFlashSystemTable`).
    pub(crate) async fn dispatch_with_timeout(
        &self,
        request: &dyn Request,
        timeout: Duration,
    ) -> Result<Box<dyn Any>> {
        let _kv_wait = crate::util::exec_details::KvWaitGuard::new();
        request.dispatch(self.pick(), timeout).await
    }
}

// go: client-go tikvrpc.CallRPC L2
#[async_trait]
impl KvClient for KvRpcClient {
    // go: client-go client.RPCClient.sendRequest L3
    async fn dispatch(&self, request: &dyn Request) -> Result<Box<dyn Any>> {
        // `KvRpcClient` is already connected before `dispatch` runs, so this window excludes
        // connection dialing just like client-go `sendRequest` (`internal/client/client.go:597`).
        let _kv_wait = crate::util::exec_details::KvWaitGuard::new();
        let own = self.own_batches.as_ref().and_then(|own| own.of_caller());
        if let Some(batch) = own.or(self.batch.as_deref()) {
            if let Some((cmd, timeout)) = request.encoded_batch_cmd(request.default_timeout()) {
                let start = std::time::Instant::now();
                let result =
                    batch
                        .send_with_batch_len(cmd, timeout)
                        .await
                        .map(|(resp_cmd, batch_len)| {
                            crate::util::exec_details::record_batch_receive_cmd(
                                &resp_cmd, batch_len,
                            );
                            resp_cmd
                        });
                return request.batch_response(result, start.elapsed());
            }
        }
        request
            .dispatch(self.pick(), request.default_timeout())
            .await
    }
}

#[cfg(test)]
mod tests {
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

    use super::*;
    use crate::proto::kvrpcpb;
    use crate::Config;

    /// Whatever the numbers, a connection's home is the first runtime that uses it, every
    /// runtime has a connection, and the runtimes are spread evenly.
    #[test]
    fn runtimes_share_connections_evenly() {
        for count in 1..=17 {
            let runtimes: Vec<_> = (0..count)
                .map(|_| {
                    tokio::runtime::Builder::new_current_thread()
                        .build()
                        .unwrap()
                })
                .collect();
            let shared = RequestRuntimes(runtimes.iter().map(|rt| rt.handle().clone()).collect());
            for connections in 1..=9 {
                let mut users = vec![Vec::new(); connections];
                for index in 0..count {
                    users[shared.connection_of(index, connections)].push(index);
                }
                for (connection, users) in users.iter().enumerate() {
                    let home = shared.home_of(connection, connections).id();
                    if let Some(first) = users.first() {
                        assert_eq!(home, shared.0[*first].id(), "{count} {connections}");
                    }
                }
                let used = users.iter().map(Vec::len);
                let (min, max) = (used.clone().min().unwrap(), used.max().unwrap());
                assert!(max - min <= 1, "{count} {connections}: {users:?}");
            }
        }
    }

    /// What the fake TiKV saw of one request: its method, `Context.max_execution_duration_ms`
    /// and its `grpc-timeout` header.
    type Seen = Arc<std::sync::Mutex<Vec<(String, u64, Option<String>)>>>;

    /// A TiKV that answers every `KvGet` with a value of `value_len` bytes (and `KvBatchGet`
    /// with nothing), recording what it saw.
    #[derive(Clone)]
    struct BigGetTikv {
        value_len: usize,
        seen: Seen,
    }

    struct KvBatchGet {
        seen: Seen,
    }

    impl UnaryService<kvrpcpb::BatchGetRequest> for KvBatchGet {
        type Response = kvrpcpb::BatchGetResponse;
        type Future =
            std::future::Ready<std::result::Result<tonic::Response<Self::Response>, tonic::Status>>;

        fn call(&mut self, req: tonic::Request<kvrpcpb::BatchGetRequest>) -> Self::Future {
            let ms = req
                .get_ref()
                .context
                .as_ref()
                .map_or(0, |c| c.max_execution_duration_ms);
            self.seen
                .lock()
                .unwrap()
                .push(("KvBatchGet".to_owned(), ms, None));
            std::future::ready(Ok(tonic::Response::new(Default::default())))
        }
    }

    impl NamedService for BigGetTikv {
        const NAME: &'static str = "tikvpb.Tikv";
    }

    struct KvGet {
        value_len: usize,
        seen: Seen,
    }

    impl UnaryService<kvrpcpb::GetRequest> for KvGet {
        type Response = kvrpcpb::GetResponse;
        type Future =
            std::future::Ready<std::result::Result<tonic::Response<Self::Response>, tonic::Status>>;

        fn call(&mut self, req: tonic::Request<kvrpcpb::GetRequest>) -> Self::Future {
            let ms = req
                .get_ref()
                .context
                .as_ref()
                .map_or(0, |c| c.max_execution_duration_ms);
            self.seen
                .lock()
                .unwrap()
                .push(("KvGet".to_owned(), ms, None));
            std::future::ready(Ok(tonic::Response::new(kvrpcpb::GetResponse {
                value: vec![7; self.value_len],
                ..Default::default()
            })))
        }
    }

    struct MvccGetByKeySvc {
        seen: Seen,
    }

    impl UnaryService<kvrpcpb::MvccGetByKeyRequest> for MvccGetByKeySvc {
        type Response = kvrpcpb::MvccGetByKeyResponse;
        type Future =
            std::future::Ready<std::result::Result<tonic::Response<Self::Response>, tonic::Status>>;

        fn call(&mut self, req: tonic::Request<kvrpcpb::MvccGetByKeyRequest>) -> Self::Future {
            let ms = req
                .get_ref()
                .context
                .as_ref()
                .map_or(0, |c| c.max_execution_duration_ms);
            self.seen
                .lock()
                .unwrap()
                .push(("MvccGetByKey".to_owned(), ms, None));
            std::future::ready(Ok(tonic::Response::new(kvrpcpb::MvccGetByKeyResponse {
                info: Some(kvrpcpb::MvccInfo {
                    writes: vec![kvrpcpb::MvccWrite {
                        start_ts: 11,
                        commit_ts: 22,
                        short_value: req.get_ref().key.clone(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            })))
        }
    }

    struct GetStoreSafeTsSvc {
        seen: Seen,
    }

    impl UnaryService<kvrpcpb::StoreSafeTsRequest> for GetStoreSafeTsSvc {
        type Response = kvrpcpb::StoreSafeTsResponse;
        type Future =
            std::future::Ready<std::result::Result<tonic::Response<Self::Response>, tonic::Status>>;

        fn call(&mut self, req: tonic::Request<kvrpcpb::StoreSafeTsRequest>) -> Self::Future {
            let kr = req.get_ref().key_range.as_ref();
            assert!(kr.is_some_and(|r| r.start_key.is_empty() && r.end_key.is_empty()));
            self.seen
                .lock()
                .unwrap()
                .push(("GetStoreSafeTS".to_owned(), 0, None));
            std::future::ready(Ok(tonic::Response::new(kvrpcpb::StoreSafeTsResponse {
                safe_ts: 123_456,
            })))
        }
    }

    impl<B> Service<http::Request<B>> for BigGetTikv
    where
        B: Body + Send + 'static,
        B::Error: Into<StdError> + Send + 'static,
    {
        type Response = http::Response<tonic::body::BoxBody>;
        type Error = Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::result::Result<(), Infallible>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: http::Request<B>) -> Self::Future {
            let timeout = req
                .headers()
                .get("grpc-timeout")
                .map(|v| v.to_str().unwrap().to_owned());
            let path = req.uri().path().to_owned();
            let seen = self.seen.clone();
            let value_len = self.value_len;
            Box::pin(async move {
                let resp = match path.as_str() {
                    "/tikvpb.Tikv/KvGet" => {
                        let svc = KvGet {
                            value_len,
                            seen: seen.clone(),
                        };
                        tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                            .unary(svc, req)
                            .await
                    }
                    "/tikvpb.Tikv/KvBatchGet" => {
                        tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                            .unary(KvBatchGet { seen: seen.clone() }, req)
                            .await
                    }
                    "/tikvpb.Tikv/MvccGetByKey" => {
                        tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                            .unary(MvccGetByKeySvc { seen: seen.clone() }, req)
                            .await
                    }
                    "/tikvpb.Tikv/GetStoreSafeTS" => {
                        tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                            .unary(GetStoreSafeTsSvc { seen: seen.clone() }, req)
                            .await
                    }
                    other => panic!("unexpected method {other}"),
                };
                // The header of the request just recorded.
                if let Some(last) = seen.lock().unwrap().last_mut() {
                    last.2 = timeout;
                }
                Ok(resp)
            })
        }
    }

    /// No batching: these tests check the unary RPC (the batch path is tested in `batch.rs`).
    fn unary_only() -> BatchConfig {
        BatchConfig {
            max_batch_size: 0,
            ..Default::default()
        }
    }

    /// Starts the fake TiKV and returns its address.
    async fn start_big_get_tikv(value_len: usize) -> String {
        start_tikv(value_len, Seen::default()).await
    }

    async fn start_tikv(value_len: usize, seen: Seen) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
        tokio::spawn(
            Server::builder()
                .add_service(BigGetTikv { value_len, seen })
                .serve_with_incoming(incoming),
        );
        format!("127.0.0.1:{}", addr.port())
    }

    async fn kv_get(config: &Config, addr: &str) -> Result<kvrpcpb::GetResponse> {
        let connect = TikvConnect::new(
            Arc::new(SecurityManager::default()),
            Duration::from_secs(10),
            config.grpc_max_decoding_message_size,
        )
        .with_batch_config(unary_only());
        let client = connect.connect(addr).await?;
        let resp = client.dispatch(&kvrpcpb::GetRequest::default()).await?;
        Ok(*resp.downcast::<kvrpcpb::GetResponse>().unwrap())
    }

    /// P0-3: like client-go (`MaxRecvMsgSize = math.MaxInt64 - 1`), the default config accepts
    /// responses over tonic's 4 MiB default (a coprocessor response over wide rows is ~6 MiB).
    #[tokio::test]
    async fn default_config_receives_responses_over_4_mib() {
        let value_len = 6 * 1024 * 1024;
        let addr = start_big_get_tikv(value_len).await;

        let resp = kv_get(&Config::default(), &addr).await.unwrap();
        assert_eq!(resp.value.len(), value_len);

        // An explicit limit is still honoured.
        let limited = Config::default().with_grpc_max_decoding_message_size(4 * 1024 * 1024);
        let err = kv_get(&limited, &addr).await.unwrap_err();
        assert!(
            format!("{err:?}").contains("OutOfRange"),
            "unexpected error: {err:?}"
        );
    }

    /// tonic's `grpc-timeout` header (a number and a unit) in milliseconds.
    fn header_ms(header: &str) -> u64 {
        let (n, unit) = header.split_at(header.len() - 1);
        let n: u64 = n.parse().unwrap();
        match unit {
            "H" => n * 3_600_000,
            "M" => n * 60_000,
            "S" => n * 1000,
            "m" => n,
            "u" => n / 1000,
            "n" => n / 1_000_000,
            _ => panic!("unit {unit}"),
        }
    }

    /// P0-2: TiKV requests are sent with client-go's RPC timeouts (`ReadTimeoutShort` 30 s for
    /// a Get, `ReadTimeoutMedium` 60 s for a BatchGet; internal/client/client.go:87-88), not
    /// `Config::timeout` (2 s), and carry the timeout to TiKV as
    /// `Context.max_execution_duration_ms` (region_request.go:1393-1397). A request with its
    /// own deadline is sent with that deadline as its timeout.
    #[tokio::test]
    async fn requests_use_client_go_timeouts_and_send_the_deadline() {
        let seen = Seen::default();
        let addr = start_tikv(1, seen.clone()).await;
        let connect = TikvConnect::new(
            Arc::new(SecurityManager::default()),
            Duration::from_secs(2),
            usize::MAX,
        )
        .with_batch_config(unary_only());
        let client = connect.connect(&addr).await.unwrap();
        client
            .dispatch(&kvrpcpb::GetRequest::default())
            .await
            .unwrap();
        client
            .dispatch(&kvrpcpb::BatchGetRequest::default())
            .await
            .unwrap();
        let mut with_deadline = kvrpcpb::GetRequest::default();
        with_deadline.set_max_execution_duration(Duration::from_millis(150));
        client.dispatch(&with_deadline).await.unwrap();

        let seen = seen.lock().unwrap().clone();
        let got: Vec<(&str, u64)> = seen.iter().map(|(m, ms, _)| (m.as_str(), *ms)).collect();
        assert_eq!(
            got,
            [("KvGet", 30_000), ("KvBatchGet", 60_000), ("KvGet", 150)]
        );
        let timeouts: Vec<u64> = seen
            .iter()
            .map(|(_, _, t)| header_ms(t.as_deref().expect("grpc-timeout")))
            .collect();
        assert_eq!(timeouts, [30_000, 60_000, 150]);
    }

    #[tokio::test]
    async fn mvcc_get_by_key_dispatches_and_records_metrics() {
        let seen = Seen::default();
        let addr = start_tikv(1, seen.clone()).await;
        let connect = TikvConnect::new(
            Arc::new(SecurityManager::default()),
            Duration::from_secs(2),
            usize::MAX,
        )
        .with_batch_config(unary_only());
        let client = connect.connect(&addr).await.unwrap();

        let mut req = kvrpcpb::MvccGetByKeyRequest {
            key: b"mvcc-k".to_vec(),
            ..Default::default()
        };
        let region = crate::region::RegionWithLeader::new(
            metapb::Region {
                id: 99,
                region_epoch: Some(Default::default()),
                ..Default::default()
            },
            Some(metapb::Peer {
                id: 7,
                store_id: 4242,
                ..Default::default()
            }),
        );
        req.set_leader(&region).unwrap();

        let resp = client.dispatch(&req).await.unwrap();
        let resp = *resp.downcast::<kvrpcpb::MvccGetByKeyResponse>().unwrap();
        let writes = resp.info.unwrap().writes;
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[0].commit_ts, 22);
        assert_eq!(writes[0].short_value, b"mvcc-k");

        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].0, "MvccGetByKey");
        assert_eq!(seen[0].1, 30_000);

        #[cfg(feature = "client-go-metrics")]
        {
            let families = prometheus::gather();
            let req_hist = families
                .iter()
                .find(|f| f.get_name() == "tidb_tikvclient_request_seconds")
                .expect("tidb_tikvclient_request_seconds registered");
            let observed = req_hist.get_metric().iter().any(|m| {
                m.get_label()
                    .iter()
                    .any(|l| l.get_name() == "type" && l.get_value() == "MvccGetByKey")
                    && m.get_label()
                        .iter()
                        .any(|l| l.get_name() == "store" && l.get_value() == "4242")
                    && m.get_histogram().get_sample_count() >= 1
            });
            assert!(
                observed,
                "expected MvccGetByKey sample on store 4242 in tidb_tikvclient_request_seconds"
            );
        }
    }

    #[tokio::test]
    async fn get_store_safe_ts_dispatches_and_records_metrics() {
        let seen = Seen::default();
        let addr = start_tikv(1, seen.clone()).await;
        let connect = TikvConnect::new(
            Arc::new(SecurityManager::default()),
            Duration::from_secs(2),
            usize::MAX,
        )
        .with_batch_config(unary_only());
        let client = connect.connect(&addr).await.unwrap();

        let req = crate::transaction::new_store_safe_ts_request(Vec::new(), Vec::new());
        let resp = client.dispatch(&req).await.unwrap();
        let resp = *resp.downcast::<kvrpcpb::StoreSafeTsResponse>().unwrap();
        assert_eq!(resp.safe_ts, 123_456);

        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].0, "GetStoreSafeTS");
        assert_eq!(
            header_ms(seen[0].2.as_deref().expect("grpc-timeout")),
            30_000
        );

        #[cfg(feature = "client-go-metrics")]
        {
            let families = prometheus::gather();
            let req_hist = families
                .iter()
                .find(|f| f.get_name() == "tidb_tikvclient_request_seconds")
                .expect("tidb_tikvclient_request_seconds registered");
            let observed = req_hist.get_metric().iter().any(|m| {
                m.get_label()
                    .iter()
                    .any(|l| l.get_name() == "type" && l.get_value() == "StoreSafeTS")
                    && m.get_histogram().get_sample_count() >= 1
            });
            assert!(
                observed,
                "expected StoreSafeTS sample in tidb_tikvclient_request_seconds"
            );
        }
    }

    /// A server with only the gRPC health service, answering `status`.
    #[derive(Clone)]
    struct HealthOnly {
        status: i32,
    }

    impl NamedService for HealthOnly {
        const NAME: &'static str = "grpc.health.v1.Health";
    }

    struct Check {
        status: i32,
    }

    impl UnaryService<liveness::HealthCheckRequest> for Check {
        type Response = liveness::HealthCheckResponse;
        type Future =
            std::future::Ready<std::result::Result<tonic::Response<Self::Response>, tonic::Status>>;

        fn call(&mut self, _: tonic::Request<liveness::HealthCheckRequest>) -> Self::Future {
            std::future::ready(Ok(tonic::Response::new(liveness::HealthCheckResponse {
                status: self.status,
            })))
        }
    }

    impl<B> Service<http::Request<B>> for HealthOnly
    where
        B: Body + Send + 'static,
        B::Error: Into<StdError> + Send + 'static,
    {
        type Response = http::Response<tonic::body::BoxBody>;
        type Error = Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::result::Result<(), Infallible>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: http::Request<B>) -> Self::Future {
            assert_eq!(req.uri().path(), liveness::HEALTH_CHECK_PATH);
            let status = self.status;
            Box::pin(async move {
                Ok(
                    tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                        .unary(Check { status }, req)
                        .await,
                )
            })
        }
    }

    async fn start_health_server(status: i32) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
        tokio::spawn(
            Server::builder()
                .add_service(HealthOnly { status })
                .serve_with_incoming(incoming),
        );
        format!("127.0.0.1:{}", addr.port())
    }

    /// The liveness check is client-go's `invokeKVStatusAPI`: `grpc.health.v1.Health/Check`,
    /// SERVING → reachable, UNKNOWN / SERVICE_UNKNOWN → unknown, anything else or no answer →
    /// unreachable.
    #[tokio::test]
    async fn check_liveness_uses_the_grpc_health_service() {
        let connect = TikvConnect::new(
            Arc::new(SecurityManager::default()),
            Duration::from_secs(2),
            usize::MAX,
        );
        for (status, expected) in [
            (1, Liveness::Reachable),
            (2, Liveness::Unreachable),
            (0, Liveness::Unknown),
            (3, Liveness::Unknown),
        ] {
            let addr = start_health_server(status).await;
            assert_eq!(connect.check_liveness(&addr).await, expected, "{status}");
        }

        // Nothing listens on a port just released.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("127.0.0.1:{}", listener.local_addr().unwrap().port());
        drop(listener);
        assert_eq!(connect.check_liveness(&addr).await, Liveness::Unreachable);
    }

    #[tokio::test]
    async fn dispatch_records_wait_kv_resp_duration_in_exec_details() {
        let addr = start_big_get_tikv(64).await;
        let details = Arc::new(crate::ExecDetails::default());
        let resp =
            crate::with_exec_details(Arc::clone(&details), kv_get(&Config::default(), &addr))
                .await
                .unwrap();
        assert_eq!(resp.value.len(), 64);

        let snap = details.snapshot();
        assert!(
            snap.wait_kv_resp_duration > 0,
            "expected positive wait_kv_resp_duration, got {snap:?}"
        );
        assert_eq!(snap.wait_pd_resp_duration, 0);
        assert_eq!(snap.backoff_count, 0);
        assert_eq!(snap.backoff_duration, 0);
    }
}
