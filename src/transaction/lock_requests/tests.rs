// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Where the requests that resolve a lock go, on a fake cluster. What is decided about a lock is
//! tested in `lock.rs`.

use std::any::Any;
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
use crate::transaction::lock::resolve_locks_with_expiry;
use crate::transaction::lock::ReadLocks;
use crate::Backoff;
use crate::Error;
use crate::Result;
use crate::Timestamp;

/// The locks are those of this transaction. It has expired: the clock of the mock PD stands at 0,
/// and the physical time of this start timestamp is -1.
const TXN: u64 = u64::MAX;
const COMMIT_TS: u64 = 70;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    CheckTxnStatus,
    CheckSecondaries,
    Resolve,
    PessimisticRollback,
}

#[derive(Clone, Debug)]
struct Sent {
    kind: Kind,
    /// Empty: all locks of the transaction in the region.
    keys: Vec<String>,
    region_id: u64,
    store_id: StoreId,
    deadline_ms: u64,
}

enum Reply {
    Done,
    RegionError,
    Failed(tonic::Code),
}

type Regions = Arc<Mutex<Vec<RegionWithLeader>>>;

struct Cluster {
    regions: Regions,
    sent: Arc<Mutex<Vec<Sent>>>,
    pd: Arc<MockPdClient>,
}

/// A region on stores 41 and 42 with its leader on 41.
fn region(id: u64, start: &str, end: &str) -> RegionWithLeader {
    let peers = [41, 42].map(|store_id| metapb::Peer {
        id: id * 100 + store_id,
        store_id,
        ..Default::default()
    });
    let leader = peers[0].clone();
    let region = metapb::Region {
        id,
        start_key: start.into(),
        end_key: end.into(),
        region_epoch: Some(metapb::RegionEpoch {
            conf_ver: 1,
            version: id,
        }),
        peers: peers.to_vec(),
        ..Default::default()
    };
    RegionWithLeader::new(region, Some(leader))
}

fn strings(keys: &[Vec<u8>]) -> Vec<String> {
    keys.iter()
        .map(|k| String::from_utf8(k.clone()).unwrap())
        .collect()
}

impl Cluster {
    /// `secondaries`: of an async-commit transaction with the primary `a1`. Without any, the
    /// transaction has committed. `reply` gets the requests with their number, from 0. Store 41
    /// can not be reached if a send to it fails.
    fn new(
        regions: Vec<RegionWithLeader>,
        secondaries: &'static [&'static str],
        reply: impl Fn(usize, &Sent, &Regions) -> Reply + Send + Sync + 'static,
    ) -> Cluster {
        let regions: Regions = Arc::new(Mutex::new(regions));
        let sent = Arc::new(Mutex::new(Vec::new()));
        let kv = {
            let (sent, regions) = (sent.clone(), regions.clone());
            MockKvClient::with_dispatch_hook(move |request: &dyn Any| {
                let reply = |context: &Option<kvrpcpb::Context>, kind, keys: &[Vec<u8>]| {
                    let context = context.as_ref().unwrap();
                    let request = Sent {
                        kind,
                        keys: strings(keys),
                        region_id: context.region_id,
                        store_id: context.peer.as_ref().unwrap().store_id,
                        deadline_ms: context.max_execution_duration_ms,
                    };
                    let mut sent = sent.lock().unwrap();
                    sent.push(request.clone());
                    match reply(sent.len() - 1, &request, &regions) {
                        Reply::Done => Ok(None),
                        Reply::RegionError => Ok(Some(Box::new(errorpb::Error {
                            epoch_not_match: Some(Default::default()),
                            ..Default::default()
                        }))),
                        Reply::Failed(code) => {
                            Err(Error::GrpcAPI(tonic::Status::new(code, "injected")))
                        }
                    }
                };
                if let Some(r) = request.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    let primary = std::slice::from_ref(&r.primary_key);
                    let mut response = kvrpcpb::CheckTxnStatusResponse {
                        region_error: reply(&r.context, Kind::CheckTxnStatus, primary)?,
                        ..Default::default()
                    };
                    if secondaries.is_empty() {
                        response.commit_version = COMMIT_TS;
                    } else {
                        response.lock_ttl = 1;
                        response.lock_info = Some(kvrpcpb::LockInfo {
                            secondaries: secondaries.iter().map(|&k| k.into()).collect(),
                            ..lock("a1")
                        });
                    }
                    return Ok(Box::new(response) as Box<dyn Any>);
                }
                if let Some(r) = request.downcast_ref::<kvrpcpb::CheckSecondaryLocksRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckSecondaryLocksResponse {
                        region_error: reply(&r.context, Kind::CheckSecondaries, &r.keys)?,
                        locks: strings(&r.keys).iter().map(|k| lock(k)).collect(),
                        ..Default::default()
                    }));
                }
                if let Some(r) = request.downcast_ref::<kvrpcpb::ResolveLockRequest>() {
                    assert_eq!(r.commit_version, COMMIT_TS);
                    return Ok(Box::new(kvrpcpb::ResolveLockResponse {
                        region_error: reply(&r.context, Kind::Resolve, &r.keys)?,
                        ..Default::default()
                    }));
                }
                let r = request
                    .downcast_ref::<kvrpcpb::PessimisticRollbackRequest>()
                    .unwrap();
                Ok(Box::new(kvrpcpb::PessimisticRollbackResponse {
                    region_error: reply(&r.context, Kind::PessimisticRollback, &r.keys)?,
                    ..Default::default()
                }))
            })
        };
        let liveness = StoreLiveness::new(Arc::new(|store_id| {
            Box::pin(async move {
                Some(match store_id {
                    41 => Liveness::Unreachable,
                    _ => Liveness::Reachable,
                })
            })
        }));
        let pd = MockPdClient::new(kv)
            .with_store_liveness(liveness)
            .with_region_for_key_hook({
                let regions = regions.clone();
                move |key| {
                    let regions = regions.lock().unwrap();
                    Ok(regions.iter().find(|r| r.contains(key)).unwrap().clone())
                }
            })
            .with_update_leader_hook(|_, _| Ok(()));
        Cluster {
            regions,
            sent,
            pd: Arc::new(pd),
        }
    }

    /// Resolves `locks` as a write does, on a budget of 20 s.
    async fn resolve(&self, locks: Vec<kvrpcpb::LockInfo>) -> Result<ReadLocks> {
        resolve_locks_with_expiry(
            locks,
            Timestamp::from_version(100),
            self.pd.clone(),
            Keyspace::Disable,
            Backoff::time_budget(20_000).start(),
            None,
            None,
            None,
        )
        .await
    }

    fn sent(&self) -> Vec<Sent> {
        self.sent.lock().unwrap().clone()
    }

    /// The region and the keys of all requests of this kind, in the order of the regions.
    fn sent_of(&self, kind: Kind) -> Vec<(u64, String)> {
        let sent = self.sent().into_iter().filter(|s| s.kind == kind);
        let mut sent: Vec<_> = sent.map(|s| (s.region_id, s.keys.join(" "))).collect();
        sent.sort();
        sent
    }
}

/// An async-commit lock of [`TXN`]. It is not a small transaction, all locks of which are
/// resolved one by one.
fn lock(key: &str) -> kvrpcpb::LockInfo {
    kvrpcpb::LockInfo {
        key: key.into(),
        primary_lock: "a1".into(),
        lock_version: TXN,
        lock_ttl: 1,
        txn_size: 100,
        use_async_commit: true,
        min_commit_ts: COMMIT_TS,
        ..Default::default()
    }
}

fn pessimistic_lock(key: &str) -> kvrpcpb::LockInfo {
    kvrpcpb::LockInfo {
        lock_type: kvrpcpb::Op::PessimisticLock as i32,
        ..lock(key)
    }
}

fn three_regions() -> Vec<RegionWithLeader> {
    vec![region(1, "", "b"), region(2, "b", "c"), region(3, "c", "")]
}

fn owned(sent: &[(u64, &str)]) -> Vec<(u64, String)> {
    sent.iter().map(|&(r, k)| (r, k.to_owned())).collect()
}

const SECONDARIES: &[&str] = &["a2", "b1", "b2", "c1"];

/// Without the keys, TiKV would look for locks of the transaction in the whole region.
#[tokio::test(start_paused = true)]
async fn async_commit_locks_are_resolved_by_key_in_all_regions_at_once() {
    // Each region sends the first request of each kind back, which costs a wait of 2 ms.
    let cluster = Cluster::new(three_regions(), SECONDARIES, |n, _, _| match n {
        1..=3 | 7..=9 => Reply::RegionError,
        _ => Reply::Done,
    });
    let start = Instant::now();
    let locks = cluster.resolve(vec![lock("b1")]).await.unwrap();
    assert!(locks.live.is_empty());
    let checks = [(1, "a2"), (2, "b1 b2"), (3, "c1")].map(|s| [s, s]);
    assert_eq!(
        cluster.sent_of(Kind::CheckSecondaries),
        owned(&checks.concat())
    );
    let resolves = [(1, "a1 a2"), (2, "b1 b2"), (3, "c1")].map(|s| [s, s]);
    assert_eq!(cluster.sent_of(Kind::Resolve), owned(&resolves.concat()));
    assert_eq!(start.elapsed(), Duration::from_millis(4));
}

/// Only the keys of the region that has been split are sent again.
#[rstest]
#[tokio::test(start_paused = true)]
async fn async_commit_recovery_follows_a_split(
    #[values(Kind::CheckSecondaries, Kind::Resolve)] split_at: Kind,
) {
    let cluster = Cluster::new(three_regions(), SECONDARIES, move |_, sent, regions| {
        let mut regions = regions.lock().unwrap();
        if sent.kind == split_at && sent.region_id == 2 {
            regions.splice(1..2, [region(4, "b", "b2"), region(5, "b2", "c")]);
            return Reply::RegionError;
        }
        Reply::Done
    });
    cluster.resolve(vec![lock("c1")]).await.unwrap();
    let sent = cluster.sent_of(split_at);
    let in_a = match split_at {
        Kind::Resolve => "a1 a2",
        _ => "a2",
    };
    let expected = [(1, in_a), (2, "b1 b2"), (3, "c1"), (4, "b1"), (5, "b2")];
    assert_eq!(sent, owned(&expected));
    assert_eq!(cluster.regions.lock().unwrap().len(), 4);
}

/// All its locks are resolved when the first one is met.
#[tokio::test]
async fn an_async_commit_transaction_is_resolved_once() {
    let cluster = Cluster::new(three_regions(), SECONDARIES, |_, _, _| Reply::Done);
    let locks = ["a1", "b1", "c1"].map(lock).to_vec();
    cluster.resolve(locks).await.unwrap();
    let resolves = [(1, "a1 a2"), (2, "b1 b2"), (3, "c1")];
    assert_eq!(cluster.sent_of(Kind::Resolve), owned(&resolves));
}

/// The leader's store is down and PD does not know yet: another replica is the leader by now.
#[rstest]
#[case(SECONDARIES, lock("b1"), &[Kind::CheckTxnStatus, Kind::CheckSecondaries, Kind::Resolve])]
#[case(&[], lock("b1"), &[Kind::CheckTxnStatus, Kind::Resolve])]
#[case(&[], pessimistic_lock("b1"), &[Kind::CheckTxnStatus, Kind::PessimisticRollback])]
#[tokio::test(start_paused = true)]
async fn locks_are_resolved_while_the_old_leader_is_down(
    #[case] secondaries: &'static [&'static str],
    #[case] lock: kvrpcpb::LockInfo,
    #[case] kinds: &[Kind],
) {
    let cluster = Cluster::new(three_regions(), secondaries, |_, sent, _| {
        match sent.store_id {
            41 => Reply::Failed(tonic::Code::Unavailable),
            _ => Reply::Done,
        }
    });
    let start = Instant::now();
    cluster.resolve(vec![lock]).await.unwrap();
    for &kind in kinds {
        let sent = cluster.sent();
        assert!(sent.iter().any(|s| s.kind == kind && s.store_id == 42));
        assert!(sent.iter().all(|s| s.deadline_ms == 20_000), "{sent:?}");
    }
    assert!(start.elapsed() < Duration::from_secs(1));
}
