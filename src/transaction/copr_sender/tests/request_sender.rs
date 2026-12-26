// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! What the request sender does besides choosing replicas, which `send_sequence.rs` covers.

use std::collections::HashMap;
use std::sync::OnceLock;

use futures::FutureExt;

use super::*;
use crate::request::plan::retry_on_region_error;
use crate::request::region_request::ShuttingDownInTest;
use crate::SnapshotRuntimeStats;

fn stale_command() -> Result<Box<dyn Any>> {
    region_err(errorpb::Error {
        stale_command: Some(Default::default()),
        ..Default::default()
    })
}

async fn send(
    pd_client: &RegionCachePdClient,
    sender: &CopSender<RegionCachePdClient>,
    region: &crate::region::RegionWithLeader,
    backoff: &mut Backoff,
    options: CopSendOptions,
) -> Result<CopSendResult> {
    pd_client.region_for_key(&Key::from(b"k".to_vec())).await?;
    let timeout = Duration::from_secs(60);
    let ver_id = region.ver_id();
    sender
        .send_with_options(backoff, &ver_id, Default::default(), timeout, options)
        .await
}

fn stores(recorded: &Mutex<Vec<RecordedCopAttempt>>) -> Vec<StoreId> {
    let recorded = recorded.lock().unwrap();
    recorded.iter().map(|a| a.store_id).collect()
}

#[tokio::test(start_paused = true)]
async fn no_retry_while_the_process_goes_down() {
    let region = make_multi_region(1, vec![], vec![], 1, &[41, 42, 43], 41);
    let (_, pd_client, sender, recorded) =
        setup_cached_sender(vec![region.clone()], Default::default(), None, |_, _| {
            Err(Error::GrpcAPI(tonic::Status::unavailable("refused")))
        });
    let mut backoff = Backoff::time_budget(20_000).start();
    let _guard = ShuttingDownInTest::new();
    let result = send(
        &pd_client,
        &sender,
        &region,
        &mut backoff,
        Default::default(),
    )
    .await;
    let error = result.expect_err("the request cannot be sent");
    assert_eq!(error.to_string(), "tidb server shutting down");
    assert_eq!(stores(&recorded), [41]);
    assert_eq!(backoff.total_sleep_ms(), 0);
}

#[tokio::test(start_paused = true)]
async fn learners_are_tried_on_tikv_but_not_on_tiflash() {
    let region = make_multi_region(1, vec![], vec![], 1, &[41, 42, 43, 44, 45], 41);
    let mut proto = (*region.region).clone();
    for peer in &mut proto.peers {
        if peer.store_id >= 43 {
            peer.role = metapb::PeerRole::Learner as i32;
        }
    }
    let region = crate::region::RegionWithLeader::new(proto, region.leader);
    let labels = HashMap::from([
        (43, vec![store_label("engine", "tiflash")]),
        (44, vec![store_label("engine", "tiflash_compute")]),
    ]);
    let (_, pd_client, sender, recorded) =
        setup_cached_sender(vec![region.clone()], labels, None, |_, _| stale_command());
    let sent = send(&pd_client, &sender, &region, &mut bo(), Default::default())
        .await
        .unwrap();
    assert!(sent.resp.region_error.unwrap().epoch_not_match.is_some());
    let mut stores = stores(&recorded);
    assert_eq!(stores[..10], [41; 10]);
    stores[10..].sort_unstable();
    assert_eq!(stores[10..], [42, 45]);
}

#[tokio::test(start_paused = true)]
async fn a_leader_change_seen_by_another_request_is_followed() {
    let region = make_multi_region(1, vec![], vec![], 1, &[41, 42, 43], 41);
    let ver_id = region.ver_id();
    let new_leader = region.region.peers[2].clone();
    let shared = Arc::new(OnceLock::<Arc<RegionCachePdClient>>::new());
    let hook = shared.clone();
    let (_, pd_client, sender, recorded) = setup_cached_sender(
        vec![region.clone()],
        Default::default(),
        None,
        move |attempt, _| {
            if attempt.store_id == 43 {
                return ok("ok");
            }
            let pd_client = hook.get().unwrap();
            let update = pd_client.update_leader(ver_id.clone(), new_leader.clone());
            update.now_or_never().unwrap().unwrap();
            stale_command()
        },
    );
    assert!(shared.set(pd_client.clone()).is_ok());
    let sent = send(&pd_client, &sender, &region, &mut bo(), Default::default())
        .await
        .unwrap();
    assert_eq!(sent.resp.data, b"ok");
    assert_eq!(stores(&recorded), [41, 43]);
}

#[tokio::test(start_paused = true)]
async fn runtime_stats_count_rpcs_and_errors() {
    let region = make_multi_region(1, vec![], vec![], 1, &[41, 42, 43], 41);
    let replies = Arc::new(AtomicUsize::new(0));
    let (_, pd_client, sender, _) = setup_cached_sender(
        vec![region.clone()],
        Default::default(),
        None,
        move |_, _| match replies.fetch_add(1, Ordering::SeqCst) {
            0 => stale_command(),
            1 => Err(Error::GrpcAPI(tonic::Status::unavailable("refused"))),
            _ => ok("ok"),
        },
    );
    let stats = Arc::new(SnapshotRuntimeStats::new());
    let options = CopSendOptions::new().runtime_stats(Some(stats.clone()));
    let mut backoff = Backoff::time_budget(20_000).start();
    send(&pd_client, &sender, &region, &mut backoff, options)
        .await
        .unwrap();
    let snapshot = stats.snapshot();
    let rpcs: Vec<_> = snapshot
        .rpc_stats
        .rpc_stats
        .iter()
        .map(|s| (s.cmd, s.count))
        .collect();
    assert_eq!(rpcs, [("Cop", 3)]);
    let errors = snapshot.rpc_stats.err_stats;
    assert_eq!(errors.values().sum::<usize>(), 2, "{errors:?}");
    assert_eq!(errors["stale_command"], 1);
}

/// Writes still go through the older retry code. A write that is told of a dead leader must not
/// send the reads there.
#[tokio::test(start_paused = true)]
async fn a_write_does_not_bring_back_a_dead_leader() {
    let region = make_multi_region(1, vec![], vec![], 1, &[41, 42, 43], 42);
    let dead = region.region.peers[0].clone();
    let liveness = crate::store::StoreLiveness::new(Arc::new(|store_id| {
        Box::pin(async move {
            Some(match store_id {
                41 => Liveness::Unreachable,
                _ => Liveness::Reachable,
            })
        })
    }));
    let (_, pd_client, sender, recorded) = setup_cached_sender(
        vec![region.clone()],
        Default::default(),
        Some(liveness),
        |_, _| ok("ok"),
    );
    pd_client
        .region_for_key(&Key::from(b"k".to_vec()))
        .await
        .unwrap();
    let liveness = pd_client.store_liveness().unwrap();
    assert_eq!(liveness.check(41).await, Liveness::Unreachable);

    for _ in 0..3 {
        // The write meets a follower that still names the dead leader.
        let store = pd_client.clone().map_region_to_store(region.clone());
        let error = errorpb::Error {
            not_leader: Some(errorpb::NotLeader {
                region_id: 1,
                leader: Some(dead.clone()),
            }),
            ..Default::default()
        };
        let mut backoff = Backoff::time_budget(20_000).start();
        let start = tokio::time::Instant::now();
        let store = store.await.unwrap();
        retry_on_region_error(pd_client.clone(), &mut backoff, error, store, false, || {})
            .await
            .unwrap();
        assert!(backoff.total_sleep_ms() > 0);
        let waited = Duration::from_millis(backoff.total_sleep_ms());
        assert!(
            start.elapsed() >= waited,
            "charged for a wait that did not happen"
        );
        send(&pd_client, &sender, &region, &mut bo(), Default::default())
            .await
            .unwrap();
    }
    assert_eq!(stores(&recorded), [42; 3]);
    assert_eq!(liveness.get(41), Liveness::Unreachable);
}
