// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Retries of point gets, batch gets and scans on a fake cluster. Which replica a request goes to for
//! each kind of error is covered by the coprocessor's `send_sequence` tests: the sender is the
//! same.

use std::any::Any;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use rstest::rstest;
use tokio::time::Instant;

use crate::mock::MockKvClient;
use crate::mock::MockPdClient;
use crate::proto::errorpb;
use crate::proto::kvrpcpb;
use crate::proto::metapb;
use crate::region::RegionWithLeader;
use crate::region::StoreId;
use crate::request::Keyspace;
use crate::store::Liveness;
use crate::store::StoreLiveness;
use crate::timestamp::TimestampExt;
use crate::transaction::ScanOptions;
use crate::transaction::TransactionOptions;
use crate::Backoff;
use crate::Error;
use crate::Result;
use crate::RetryOptions;
use crate::Timestamp;
use crate::Transaction;

#[derive(Clone, Copy, Debug)]
enum Read {
    Get,
    BatchGet,
    Scan,
}

/// A read that a store got. `keys` of a scan are its two bounds.
#[derive(Clone, Debug)]
struct Sent {
    keys: Vec<Vec<u8>>,
    region_id: u64,
    store_id: StoreId,
    replica_read: bool,
    timeout_ms: u64,
}

enum Reply {
    /// Every key has the value `v`.
    Values,
    /// As `Values`, but this key is locked by a transaction that committed before the read.
    Locked(&'static str),
    RegionError(Box<errorpb::Error>),
    Failed(tonic::Code),
}

/// The regions of the cluster, as PD knows them.
type Regions = Arc<Mutex<Vec<RegionWithLeader>>>;

struct Cluster {
    regions: Regions,
    dead_stores: Arc<Mutex<HashSet<StoreId>>>,
    sent: Arc<Mutex<Vec<Sent>>>,
    invalidated: Arc<Mutex<usize>>,
    pd: Arc<MockPdClient>,
}

/// A region on stores 41, 42 and 43.
fn region(id: u64, start: &str, end: &str, leader: StoreId) -> RegionWithLeader {
    let peers: Vec<_> = [41, 42, 43]
        .map(|store_id| metapb::Peer {
            id: id * 100 + store_id,
            store_id,
            ..Default::default()
        })
        .to_vec();
    let leader = peers.iter().find(|p| p.store_id == leader).cloned();
    let region = metapb::Region {
        id,
        start_key: start.into(),
        end_key: end.into(),
        region_epoch: Some(metapb::RegionEpoch {
            conf_ver: 1,
            version: id,
        }),
        peers,
        ..Default::default()
    };
    RegionWithLeader::new(region, leader)
}

impl Cluster {
    /// `reply` gets the requests with their number, from 0. All keys are in one region first.
    fn new(reply: impl Fn(usize, &Sent, &Regions) -> Reply + Send + Sync + 'static) -> Cluster {
        let regions: Regions = Arc::new(Mutex::new(vec![region(1, "", "", 41)]));
        let sent = Arc::new(Mutex::new(Vec::new()));
        let dead_stores = Arc::new(Mutex::new(HashSet::new()));
        let invalidated = Arc::new(Mutex::new(0));

        let kv = {
            let (sent, regions) = (sent.clone(), regions.clone());
            MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
                let reply = |context: &Option<kvrpcpb::Context>, keys: Vec<Vec<u8>>| {
                    let context = context.as_ref().unwrap();
                    let request = Sent {
                        keys,
                        region_id: context.region_id,
                        store_id: context.peer.as_ref().unwrap().store_id,
                        replica_read: context.replica_read,
                        timeout_ms: context.max_execution_duration_ms,
                    };
                    let mut sent = sent.lock().unwrap();
                    sent.push(request.clone());
                    reply(sent.len() - 1, &request, &regions)
                };
                if let Some(get) = request.downcast_ref::<kvrpcpb::GetRequest>() {
                    let reply = reply(&get.context, vec![get.key.clone()]);
                    return get_response(reply).map(|r| Box::new(r) as Box<dyn Any>);
                }
                if let Some(get) = request.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                    let reply = reply(&get.context, get.keys.clone());
                    let response = batch_get_response(reply, &get.keys);
                    return response.map(|r| Box::new(r) as Box<dyn Any>);
                }
                if let Some(scan) = request.downcast_ref::<kvrpcpb::ScanRequest>() {
                    let bounds = vec![scan.start_key.clone(), scan.end_key.clone()];
                    let reply = reply(&scan.context, bounds);
                    return scan_response(reply, scan).map(|r| Box::new(r) as Box<dyn Any>);
                }
                if request.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 60,
                        ..Default::default()
                    }));
                }
                assert!(request.is::<kvrpcpb::ResolveLockRequest>());
                Ok(Box::<kvrpcpb::ResolveLockResponse>::default())
            })
        };
        let liveness = {
            let dead_stores = dead_stores.clone();
            StoreLiveness::new(Arc::new(move |store_id| {
                let dead = dead_stores.lock().unwrap().contains(&store_id);
                Box::pin(async move {
                    Some(if dead {
                        Liveness::Unreachable
                    } else {
                        Liveness::Reachable
                    })
                })
            }))
        };
        let pd = MockPdClient::new(kv)
            .with_store_liveness(liveness)
            .with_region_for_key_hook({
                let regions = regions.clone();
                move |key| {
                    let regions = regions.lock().unwrap();
                    Ok(regions.iter().find(|r| r.contains(key)).unwrap().clone())
                }
            })
            .with_invalidate_region_hook({
                let invalidated = invalidated.clone();
                move |_| *invalidated.lock().unwrap() += 1
            })
            .with_update_leader_hook(|_, _| Ok(()));
        Cluster {
            regions,
            dead_stores,
            sent,
            invalidated,
            pd: Arc::new(pd),
        }
    }

    /// Reads `keys` on a budget of 20 s, as TiDB does. All of them exist.
    async fn read(&self, read: Read, keys: &[&str]) -> Result<()> {
        self.read_with_timeout(read, keys, None).await
    }

    async fn read_with_timeout(
        &self,
        read: Read,
        keys: &[&str],
        read_timeout: Option<Duration>,
    ) -> Result<()> {
        let budget = Backoff::time_budget(20_000);
        let options = TransactionOptions::new_optimistic()
            .retry_options(RetryOptions::new(budget.clone(), budget))
            .read_timeout(read_timeout)
            .read_only();
        let timestamp = Timestamp::from_version(100);
        let mut txn = Transaction::new(timestamp, self.pd.clone(), options, Keyspace::Disable);
        match read {
            Read::Get => {
                assert_eq!(txn.get(keys[0].to_owned()).await?, Some(b"v".to_vec()));
            }
            Read::BatchGet => {
                let pairs = txn.batch_get(keys.iter().map(|k| k.to_string())).await?;
                let mut found: Vec<Vec<u8>> = pairs.map(|pair| pair.0.into()).collect();
                found.sort();
                assert_eq!(found, bytes(keys));
            }
            Read::Scan => {
                let options = ScanOptions::new().read_timeout(read_timeout).batch_size(2);
                let last = format!("{}\0", keys[keys.len() - 1]);
                let mut scanner = txn.owned_scanner((keys[0].to_owned()..last).into(), options);
                let mut found: Vec<Vec<u8>> = Vec::new();
                while let Some(pair) = scanner.next().await? {
                    assert_eq!(pair.1, b"v");
                    found.push(pair.0.into());
                }
                assert_eq!(found, bytes(keys));
            }
        }
        Ok(())
    }

    fn stores(&self) -> Vec<StoreId> {
        self.sent().iter().map(|s| s.store_id).collect()
    }

    fn sent(&self) -> Vec<Sent> {
        self.sent.lock().unwrap().clone()
    }

    fn invalidated(&self) -> usize {
        *self.invalidated.lock().unwrap()
    }
}

fn bytes(keys: &[&str]) -> Vec<Vec<u8>> {
    keys.iter().map(|k| k.as_bytes().to_vec()).collect()
}

fn locked(key: &str) -> Option<Box<kvrpcpb::KeyError>> {
    Some(Box::new(kvrpcpb::KeyError {
        locked: Some(kvrpcpb::LockInfo {
            key: key.into(),
            primary_lock: key.into(),
            lock_version: 50,
            lock_ttl: 3000,
            ..Default::default()
        }),
        ..Default::default()
    }))
}

fn get_response(reply: Reply) -> Result<kvrpcpb::GetResponse> {
    let mut response = kvrpcpb::GetResponse::default();
    match reply {
        Reply::Values => response.value = b"v".to_vec(),
        Reply::Locked(key) => response.error = locked(key),
        Reply::RegionError(error) => response.region_error = Some(error),
        Reply::Failed(code) => return Err(Error::GrpcAPI(tonic::Status::new(code, "failed"))),
    }
    Ok(response)
}

fn batch_get_response(reply: Reply, keys: &[Vec<u8>]) -> Result<kvrpcpb::BatchGetResponse> {
    let mut response = kvrpcpb::BatchGetResponse::default();
    let locked_key = match reply {
        Reply::Values => None,
        Reply::Locked(key) => Some(key),
        Reply::RegionError(error) => {
            response.region_error = Some(error);
            return Ok(response);
        }
        Reply::Failed(code) => return Err(Error::GrpcAPI(tonic::Status::new(code, "failed"))),
    };
    for key in keys {
        let mut pair = kvrpcpb::KvPair {
            key: key.clone(),
            ..Default::default()
        };
        match locked_key {
            Some(locked_key) if key == locked_key.as_bytes() => pair.error = locked(locked_key),
            _ => pair.value = b"v".to_vec(),
        }
        response.pairs.push(pair);
    }
    Ok(response)
}

/// The keys `a` to `z` exist.
fn scan_response(reply: Reply, scan: &kvrpcpb::ScanRequest) -> Result<kvrpcpb::ScanResponse> {
    let limit = scan.limit as usize;
    let keys: Vec<_> = (b'a'..=b'z')
        .map(|key| vec![key])
        .filter(|key| *key >= scan.start_key)
        .filter(|key| scan.end_key.is_empty() || *key < scan.end_key)
        .take(limit)
        .collect();
    let response = batch_get_response(reply, &keys)?;
    Ok(kvrpcpb::ScanResponse {
        region_error: response.region_error,
        pairs: response.pairs,
        ..Default::default()
    })
}

fn region_not_found() -> Reply {
    Reply::RegionError(Box::new(errorpb::Error {
        region_not_found: Some(Default::default()),
        ..Default::default()
    }))
}

/// A connection can break while the leader is fine. A follower would only say who the leader is,
/// and PD knows nothing new.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_send_error_is_retried_at_a_reachable_leader(
    #[values(Read::Get, Read::BatchGet, Read::Scan)] read: Read,
    #[values(
        tonic::Code::Unavailable,
        tonic::Code::DeadlineExceeded,
        tonic::Code::ResourceExhausted,
        tonic::Code::InvalidArgument
    )]
    code: tonic::Code,
) {
    let cluster = Cluster::new(move |n, _, _| match n {
        0..3 => Reply::Failed(code),
        _ => Reply::Values,
    });
    let start = Instant::now();
    cluster.read(read, &["a", "b"]).await.unwrap();
    assert_eq!(cluster.stores(), [41; 4]);
    assert_eq!(cluster.invalidated(), 0);
    assert!(start.elapsed() > Duration::ZERO);
}

/// A store that does not answer in time may be down.
#[rstest]
#[tokio::test(start_paused = true)]
async fn after_a_timeout_a_dead_leader_is_left(
    #[values(Read::Get, Read::BatchGet, Read::Scan)] read: Read,
) {
    let cluster = Cluster::new(|_, sent, _| match sent.store_id {
        41 => Reply::Failed(tonic::Code::DeadlineExceeded),
        _ => Reply::Values,
    });
    cluster.dead_stores.lock().unwrap().insert(41);
    cluster.read(read, &["a", "b"]).await.unwrap();
    cluster.read(read, &["a", "b"]).await.unwrap();
    let stores = cluster.stores();
    assert_eq!(stores[0], 41);
    assert!(!stores[1..].contains(&41), "{stores:?}");
}

#[rstest]
#[tokio::test(start_paused = true)]
async fn a_leader_that_stays_busy_is_left_after_ten_attempts(
    #[values(Read::Get, Read::BatchGet, Read::Scan)] read: Read,
) {
    let cluster = Cluster::new(|_, sent, _| match sent.store_id {
        41 => Reply::RegionError(Box::new(errorpb::Error {
            server_is_busy: Some(Default::default()),
            ..Default::default()
        })),
        _ => Reply::Values,
    });
    cluster.read(read, &["a", "b"]).await.unwrap();
    let stores = cluster.stores();
    assert_eq!(stores[..10], [41; 10]);
    assert_eq!(stores.len(), 11);
}

/// While the read waits for a lock, its key can move to another region.
#[tokio::test(start_paused = true)]
async fn a_point_get_locates_its_key_again_after_a_lock() {
    let cluster = Cluster::new(|n, _, regions| match n {
        0 => {
            *regions.lock().unwrap() = vec![region(2, "", "b", 43), region(3, "b", "", 42)];
            Reply::Locked("a")
        }
        _ => Reply::Values,
    });
    cluster.read(Read::Get, &["a"]).await.unwrap();
    let sent: Vec<_> = cluster
        .sent()
        .iter()
        .map(|s| (s.region_id, s.store_id))
        .collect();
    assert_eq!(sent, [(1, 41), (2, 43)]);
}

/// Keys that were read before a lock or a region error are not read again.
#[tokio::test(start_paused = true)]
async fn a_batch_get_reads_only_what_is_missing_after_a_lock_and_a_split() {
    let cluster = Cluster::new(|n, _, regions| match n {
        0 => Reply::Locked("c"),
        1 => {
            *regions.lock().unwrap() = vec![region(2, "", "b", 43), region(3, "b", "", 42)];
            region_not_found()
        }
        _ => Reply::Values,
    });
    let keys = ["a", "b", "c", "d"];
    cluster.read(Read::BatchGet, &keys).await.unwrap();
    let sent = cluster.sent();
    let keys_of = |i: usize| (sent[i].region_id, sent[i].store_id, sent[i].keys.clone());
    assert_eq!(keys_of(0), (1, 41, bytes(&keys)));
    assert_eq!(keys_of(1), (1, 41, bytes(&["c"])));
    // The leader has not been told of the split, the region is gone: no other peer is asked.
    assert_eq!(keys_of(2), (3, 42, bytes(&["c"])));
    assert_eq!(sent.len(), 3);
}

/// After a lock and a region change, the read goes on with what it had as long as all keys of the
/// batch are in one region, also those already read. Otherwise the missing keys are a new batch,
/// whose first request has the configured timeout again.
#[rstest]
#[case::still_together("e", 60_000)]
#[case::apart("b", 3_000)]
#[tokio::test(start_paused = true)]
async fn a_batch_get_starts_anew_when_its_keys_part(
    #[case] split: &'static str,
    #[case] timeout_ms: u64,
) {
    let cluster = Cluster::new(move |n, _, regions| match n {
        0 => Reply::Locked("c"),
        1 => {
            *regions.lock().unwrap() = vec![region(2, "", split, 43), region(3, split, "", 42)];
            region_not_found()
        }
        _ => Reply::Values,
    });
    let timeout = Some(Duration::from_secs(3));
    let keys = ["a", "b", "c", "d"];
    let read = cluster.read_with_timeout(Read::BatchGet, &keys, timeout);
    read.await.unwrap();
    let sent = cluster.sent();
    let timeouts: Vec<_> = sent.iter().map(|s| s.timeout_ms).collect();
    assert_eq!(timeouts, [3_000, 60_000, timeout_ms]);
    assert_eq!(sent[2].keys, bytes(&["c"]));
}

/// The keys of a region that was split are grouped again, those of other regions are not read
/// twice.
#[tokio::test(start_paused = true)]
async fn a_batch_get_follows_a_split() {
    let cluster = Cluster::new(|_, sent, regions| {
        if sent.region_id != 1 {
            return Reply::Values;
        }
        *regions.lock().unwrap() = vec![
            region(2, "", "b", 43),
            region(3, "b", "k", 42),
            region(4, "k", "", 41),
        ];
        region_not_found()
    });
    *cluster.regions.lock().unwrap() = vec![region(1, "", "k", 41), region(4, "k", "", 41)];
    let keys = ["a", "b", "c", "x"];
    cluster.read(Read::BatchGet, &keys).await.unwrap();
    let mut sent: Vec<_> = cluster
        .sent()
        .into_iter()
        .map(|s| (s.region_id, s.keys))
        .collect();
    sent.sort();
    assert_eq!(
        sent,
        [
            (1, bytes(&["a", "b", "c"])),
            (2, bytes(&["a"])),
            (3, bytes(&["b", "c"])),
            (4, bytes(&["x"])),
        ]
    );
}

/// TiKV must not go on with a request nobody waits for.
#[rstest]
#[case(Read::Get, 30_000)]
#[case(Read::BatchGet, 60_000)]
#[case(Read::Scan, 60_000)]
#[tokio::test(start_paused = true)]
async fn a_request_has_a_deadline(#[case] read: Read, #[case] timeout_ms: u64) {
    let cluster = Cluster::new(|_, _, _| Reply::Values);
    cluster.read(read, &["a"]).await.unwrap();
    let sent = cluster.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].timeout_ms, timeout_ms);
    assert!(!sent[0].replica_read);
}

/// A page ends with its region; after a split the scan goes on with the new regions.
#[tokio::test(start_paused = true)]
async fn a_scan_follows_a_split() {
    let cluster = Cluster::new(|n, _, regions| match n {
        1 => {
            *regions.lock().unwrap() = vec![region(2, "", "d", 43), region(3, "d", "", 42)];
            region_not_found()
        }
        _ => Reply::Values,
    });
    cluster
        .read(Read::Scan, &["a", "b", "c", "d", "e"])
        .await
        .unwrap();
    let sent: Vec<_> = cluster
        .sent()
        .into_iter()
        .map(|s| (s.region_id, s.store_id, s.keys))
        .collect();
    assert_eq!(
        sent,
        [
            (1, 41, bytes(&["a", "e\0"])),
            (1, 41, bytes(&["b\0", "e\0"])),
            (2, 43, bytes(&["b\0", "d"])),
            (3, 42, bytes(&["d", "e\0"])),
        ]
    );
}

/// A locked pair is read by a point get; the page is not read again.
#[tokio::test(start_paused = true)]
async fn a_scan_reads_a_locked_key_alone() {
    let cluster = Cluster::new(|n, _, _| match n {
        0 => Reply::Locked("a"),
        _ => Reply::Values,
    });
    cluster.read(Read::Scan, &["a", "b", "c"]).await.unwrap();
    let keys: Vec<_> = cluster.sent().into_iter().map(|s| s.keys).collect();
    assert_eq!(
        keys,
        [bytes(&["a", "c\0"]), bytes(&["a"]), bytes(&["b\0", "c\0"])]
    );
}

/// The budget is for one `next`: a long scan with an error on each page does not run out of it.
#[tokio::test(start_paused = true)]
async fn each_pair_of_a_scan_has_its_own_budget() {
    let busy = || {
        Reply::RegionError(Box::new(errorpb::Error {
            read_index_not_ready: Some(Default::default()),
            ..Default::default()
        }))
    };
    // Eight errors before each page take about a second.
    let cluster = Cluster::new(move |n, _, _| if n % 9 < 8 { busy() } else { Reply::Values });
    let options = TransactionOptions::new_optimistic()
        .retry_options(RetryOptions::new(
            Backoff::time_budget(1_500),
            Backoff::time_budget(1_500),
        ))
        .read_only();
    let timestamp = Timestamp::from_version(100);
    let txn = Transaction::new(timestamp, cluster.pd.clone(), options, Keyspace::Disable);
    let start = Instant::now();
    let range = "a".to_owned().."k".to_owned();
    let mut scanner = txn.owned_scanner(range.into(), ScanOptions::new().batch_size(2));
    let mut pairs = 0;
    while scanner.next().await.unwrap().is_some() {
        pairs += 1;
    }
    assert_eq!(pairs, 10);
    assert!(start.elapsed() > Duration::from_millis(1_500));
}
