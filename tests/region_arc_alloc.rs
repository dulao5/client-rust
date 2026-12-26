// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};

use tikv_client::proto::{kvrpcpb, metapb, pdpb};
use tikv_client::{
    BatchConfig, Config, Key, Timestamp, TimestampExt, TransactionClient, TransactionOptions,
};
use tonic::codegen::{http, Body, BoxFuture, Service, StdError};
use tonic::server::{NamedService, UnaryService};
use tonic::transport::server::TcpIncoming;
use tonic::transport::Server;

struct CountingAlloc;

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
struct AllocStats {
    allocs: usize,
    bytes: usize,
}

thread_local! {
    static TRACKING: Cell<bool> = const { Cell::new(false) };
    static ALLOCS: Cell<usize> = const { Cell::new(0) };
    static BYTES: Cell<usize> = const { Cell::new(0) };
}

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = TRACKING.try_with(|tracking| {
            if tracking.get() {
                let _ = ALLOCS.try_with(|c| c.set(c.get() + 1));
                let _ = BYTES.try_with(|b| b.set(b.get() + layout.size()));
            }
        });
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if new_size > layout.size() {
            let _ = TRACKING.try_with(|tracking| {
                if tracking.get() {
                    let _ = ALLOCS.try_with(|c| c.set(c.get() + 1));
                    let _ = BYTES.try_with(|b| b.set(b.get() + (new_size - layout.size())));
                }
            });
        }
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

struct TrackGuard;

impl TrackGuard {
    fn start() -> Self {
        ALLOCS.with(|c| c.set(0));
        BYTES.with(|b| b.set(0));
        TRACKING.with(|t| t.set(true));
        Self
    }

    fn finish(self) -> AllocStats {
        TRACKING.with(|t| t.set(false));
        AllocStats {
            allocs: ALLOCS.with(|c| c.get()),
            bytes: BYTES.with(|b| b.get()),
        }
    }
}

impl Drop for TrackGuard {
    fn drop(&mut self) {
        TRACKING.with(|t| t.set(false));
    }
}

struct FnUnary<F, Req, Resp>(F, std::marker::PhantomData<(Req, Resp)>);

impl<F, Req, Resp> UnaryService<Req> for FnUnary<F, Req, Resp>
where
    F: FnMut(tonic::Request<Req>) -> std::result::Result<tonic::Response<Resp>, tonic::Status>
        + Send,
{
    type Response = Resp;
    type Future = futures::future::Ready<std::result::Result<tonic::Response<Resp>, tonic::Status>>;

    fn call(&mut self, req: tonic::Request<Req>) -> Self::Future {
        futures::future::ready((self.0)(req))
    }
}

struct PendingStreamingSvc;

impl tonic::server::StreamingService<pdpb::TsoRequest> for PendingStreamingSvc {
    type Response = pdpb::TsoResponse;
    type ResponseStream =
        futures::stream::Pending<std::result::Result<Self::Response, tonic::Status>>;
    type Future = futures::future::Ready<
        std::result::Result<tonic::Response<Self::ResponseStream>, tonic::Status>,
    >;

    fn call(&mut self, _req: tonic::Request<tonic::Streaming<pdpb::TsoRequest>>) -> Self::Future {
        futures::future::ready(Ok(tonic::Response::new(futures::stream::pending())))
    }
}

#[derive(Clone)]
struct FakePd {
    addr: String,
    region: metapb::Region,
    leader: metapb::Peer,
    store: metapb::Store,
    get_region_calls: Arc<AtomicUsize>,
    get_store_calls: Arc<AtomicUsize>,
}

impl NamedService for FakePd {
    const NAME: &'static str = "pdpb.PD";
}

impl<B> Service<http::Request<B>> for FakePd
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
        let path = req.uri().path().to_owned();
        let pd = self.clone();
        Box::pin(async move {
            let hdr = || {
                Some(pdpb::ResponseHeader {
                    cluster_id: 99,
                    ..Default::default()
                })
            };
            let resp = match path.as_str() {
                "/pdpb.PD/GetMembers" => {
                    let addr = pd.addr.clone();
                    let svc = FnUnary(
                        move |_req: tonic::Request<pdpb::GetMembersRequest>| {
                            let member = pdpb::Member {
                                member_id: 1,
                                client_urls: vec![addr.clone()],
                                ..Default::default()
                            };
                            Ok(tonic::Response::new(pdpb::GetMembersResponse {
                                header: hdr(),
                                members: vec![member.clone()],
                                leader: Some(member),
                                ..Default::default()
                            }))
                        },
                        std::marker::PhantomData,
                    );
                    tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                        .unary(svc, req)
                        .await
                }
                "/pdpb.PD/GetRegion" => {
                    let svc = FnUnary(
                        move |_req: tonic::Request<pdpb::GetRegionRequest>| {
                            pd.get_region_calls.fetch_add(1, Ordering::SeqCst);
                            Ok(tonic::Response::new(pdpb::GetRegionResponse {
                                header: hdr(),
                                region: Some(pd.region.clone()),
                                leader: Some(pd.leader.clone()),
                                ..Default::default()
                            }))
                        },
                        std::marker::PhantomData,
                    );
                    tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                        .unary(svc, req)
                        .await
                }
                "/pdpb.PD/GetStore" => {
                    let svc = FnUnary(
                        move |_req: tonic::Request<pdpb::GetStoreRequest>| {
                            pd.get_store_calls.fetch_add(1, Ordering::SeqCst);
                            Ok(tonic::Response::new(pdpb::GetStoreResponse {
                                header: hdr(),
                                store: Some(pd.store.clone()),
                                ..Default::default()
                            }))
                        },
                        std::marker::PhantomData,
                    );
                    tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                        .unary(svc, req)
                        .await
                }
                "/pdpb.PD/Tso" => {
                    tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                        .streaming(PendingStreamingSvc, req)
                        .await
                }
                other => panic!("unexpected PD path: {other}"),
            };
            Ok(resp)
        })
    }
}

#[derive(Clone)]
struct FakeTikv {
    kv_get_calls: Arc<AtomicUsize>,
}

impl NamedService for FakeTikv {
    const NAME: &'static str = "tikvpb.Tikv";
}

impl<B> Service<http::Request<B>> for FakeTikv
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
        let path = req.uri().path().to_owned();
        let state = self.clone();
        Box::pin(async move {
            let resp = match path.as_str() {
                "/tikvpb.Tikv/KvGet" => {
                    let svc = FnUnary(
                        move |_req: tonic::Request<kvrpcpb::GetRequest>| {
                            state.kv_get_calls.fetch_add(1, Ordering::SeqCst);
                            Ok(tonic::Response::new(kvrpcpb::GetResponse {
                                value: b"v".to_vec(),
                                ..Default::default()
                            }))
                        },
                        std::marker::PhantomData,
                    );
                    tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                        .unary(svc, req)
                        .await
                }
                other => panic!("unexpected TiKV path: {other}"),
            };
            Ok(resp)
        })
    }
}

struct ServerHandle {
    pd_addr: String,
    get_region_calls: Arc<AtomicUsize>,
    get_store_calls: Arc<AtomicUsize>,
    kv_get_calls: Arc<AtomicUsize>,
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
    join: Option<std::thread::JoinHandle<()>>,
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

fn spawn_test_cluster(heavy_metadata: bool) -> ServerHandle {
    let (ready_tx, ready_rx) = std::sync::mpsc::channel::<String>();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let get_region_calls = Arc::new(AtomicUsize::new(0));
    let get_store_calls = Arc::new(AtomicUsize::new(0));
    let kv_get_calls = Arc::new(AtomicUsize::new(0));

    let reg_calls = get_region_calls.clone();
    let store_calls = get_store_calls.clone();
    let get_calls = kv_get_calls.clone();

    let join = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let tikv_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let tikv_addr = tikv_listener.local_addr().unwrap().to_string();
            let tikv_incoming = TcpIncoming::from_listener(tikv_listener, true, None).unwrap();

            let pd_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let pd_addr = pd_listener.local_addr().unwrap().to_string();
            let pd_incoming = TcpIncoming::from_listener(pd_listener, true, None).unwrap();

            let leader = metapb::Peer {
                id: 101,
                store_id: 41,
                ..Default::default()
            };
            let (raw_start, raw_end, peers, labels, extra_str) = if heavy_metadata {
                let peers = (0..16u64)
                    .map(|i| metapb::Peer {
                        id: 101 + i,
                        store_id: 41 + i,
                        ..Default::default()
                    })
                    .collect();
                let labels = (0..32)
                    .map(|i| metapb::StoreLabel {
                        key: format!("label-key-{i:04}-{}", "x".repeat(48)),
                        value: format!("label-val-{i:04}-{}", "y".repeat(48)),
                    })
                    .collect();
                (
                    vec![b'a'; 256],
                    vec![b'z'; 256],
                    peers,
                    labels,
                    "m".repeat(128),
                )
            } else {
                (
                    b"a".to_vec(),
                    b"z".to_vec(),
                    vec![leader.clone()],
                    vec![],
                    String::new(),
                )
            };

            let enc_start: Vec<u8> = Key::from(raw_start).to_encoded().into();
            let enc_end: Vec<u8> = Key::from(raw_end).to_encoded().into();
            let region = metapb::Region {
                id: 1,
                start_key: enc_start,
                end_key: enc_end,
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 1,
                    version: 1,
                }),
                peers,
                ..Default::default()
            };
            let store = metapb::Store {
                id: 41,
                address: tikv_addr,
                labels,
                version: extra_str.clone(),
                peer_address: extra_str.clone(),
                status_address: extra_str.clone(),
                git_hash: extra_str.clone(),
                deploy_path: extra_str,
                ..Default::default()
            };

            let tikv_task = tokio::spawn(
                Server::builder()
                    .add_service(FakeTikv {
                        kv_get_calls: get_calls,
                    })
                    .serve_with_incoming(tikv_incoming),
            );
            let pd_task = tokio::spawn(
                Server::builder()
                    .add_service(FakePd {
                        addr: pd_addr.clone(),
                        region,
                        leader,
                        store,
                        get_region_calls: reg_calls,
                        get_store_calls: store_calls,
                    })
                    .serve_with_incoming(pd_incoming),
            );

            ready_tx.send(pd_addr).unwrap();
            let _ = shutdown_rx.await;
            tikv_task.abort();
            pd_task.abort();
        });
    });

    let pd_addr = ready_rx.recv().unwrap();
    ServerHandle {
        pd_addr,
        get_region_calls,
        get_store_calls,
        kv_get_calls,
        shutdown_tx: Some(shutdown_tx),
        join: Some(join),
    }
}

async fn measure_warm_point_gets(heavy_metadata: bool) -> AllocStats {
    let cluster = spawn_test_cluster(heavy_metadata);
    let config = Config::default().with_batch(BatchConfig {
        max_batch_size: 0,
        ..Default::default()
    });
    let client = TransactionClient::new_with_config(vec![cluster.pd_addr.clone()], config)
        .await
        .unwrap();
    let ts = Timestamp::from_version(50);

    // Warm PD region/store caches and the TiKV HTTP/2 channel before measuring.
    const WARMUP: usize = 16;
    const ITERS: usize = 32;
    for _ in 0..WARMUP {
        let mut snap =
            client.snapshot(ts.clone(), TransactionOptions::new_optimistic().read_only());
        let val = snap.get(b"m".to_vec()).await.unwrap();
        assert_eq!(val.as_deref(), Some(b"v".as_slice()));
    }
    assert_eq!(cluster.get_region_calls.load(Ordering::SeqCst), 1);
    assert_eq!(cluster.get_store_calls.load(Ordering::SeqCst), 1);
    assert_eq!(cluster.kv_get_calls.load(Ordering::SeqCst), WARMUP);

    // Keep the per-call loop identical in both runs so only metadata scaling can differ.
    let guard = TrackGuard::start();
    for _ in 0..ITERS {
        let mut snap =
            client.snapshot(ts.clone(), TransactionOptions::new_optimistic().read_only());
        let val = snap.get(b"m".to_vec()).await.unwrap();
        assert_eq!(val.as_deref(), Some(b"v".as_slice()));
    }
    let stats = guard.finish();

    assert_eq!(cluster.get_region_calls.load(Ordering::SeqCst), 1);
    assert_eq!(cluster.get_store_calls.load(Ordering::SeqCst), 1);
    assert_eq!(cluster.kv_get_calls.load(Ordering::SeqCst), WARMUP + ITERS);
    stats
}

#[tokio::test(flavor = "current_thread")]
async fn warm_point_get_allocations_are_independent_of_region_and_store_metadata_size() {
    let small = measure_warm_point_gets(false).await;
    let heavy = measure_warm_point_gets(true).await;

    const ITERS: usize = 32;
    eprintln!(
        "warm Snapshot::get ({ITERS} iters): small={{allocs={}, bytes={}}} ({} allocs / {} B per get), heavy={{allocs={}, bytes={}}} ({} allocs / {} B per get)",
        small.allocs,
        small.bytes,
        small.allocs / ITERS,
        small.bytes / ITERS,
        heavy.allocs,
        heavy.bytes,
        heavy.allocs / ITERS,
        heavy.bytes / ITERS,
    );

    // `heavy` adds 15 extra peers (~360 B), 510 B extra region bounds, 32 store labels (64 heap
    // `String`s), and 5x128 B store strings (~5+ KB and ~70+ heap allocs if cloned once per get).
    // Allow only minor loopback HTTP/2 buffering noise (<< 1 metadata clone across 32 gets), and
    // what a get keeps about each replica it may be sent to, which is one allocation for all.
    const REPLICA_STATE: usize = 15 * 80;
    let extra_allocs = heavy.allocs.saturating_sub(small.allocs);
    let extra_bytes = heavy.bytes.saturating_sub(small.bytes);
    assert!(
        extra_allocs <= ITERS && extra_bytes <= (256 + REPLICA_STATE) * ITERS,
        "warm PointGet scaled allocations/bytes with cached Region/Store metadata: small={small:?}, heavy={heavy:?}, extra_allocs={extra_allocs}, extra_bytes={extra_bytes}"
    );
}
