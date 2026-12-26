// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Replays `send_sequence.jsonl`: one `SendReqCtx` that gets a scripted row of different replies.
//! The vectors hold everything client-go did (`tools/govec/send_sequence.go`): the store, the
//! read flags and the waits of every attempt, how the call ended, and what is left in the region
//! cache. `CopSender` must do the same.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;

use serde_json::json;
use serde_json::Value;

use super::*;
use crate::SnapshotRuntimeStats;

/// How often a case with several correct traces runs: enough to see each of them (a trace that
/// comes up a quarter of the time is missed once in 10^12 runs).
const SAMPLES: usize = 100;

/// The cases in which `CopSender` does not do what client-go does. The request sender that
/// replaces its retry loop must empty this list (`specs/request-sender/spec.md`).
const KNOWN_DIFFERENT: &[&str] = &[
    "leader_connection_error_store_alive",
    "leader_connection_errors_store_alive_until_followers",
    "leader_connection_error_store_down",
    "leader_connection_error_liveness_unknown",
    "all_stores_down",
    "leader_timeout_store_alive",
    "leader_timeout_store_down",
    "leader_invalid_argument",
    "leader_resource_exhausted",
    "leader_grpc_canceled",
    "leader_down_then_follower_not_leader",
    "leader_down_then_follower_becomes_leader",
    "leader_down_then_hint_names_it_again",
    "leader_change_then_connection_error",
    "leader_change_then_new_leader_down",
    "leader_change_and_back",
    "election_no_leader_anywhere",
    "leader_hint_unknown_peer",
    "leader_busy_until_followers",
    "leader_busy_all_replicas",
    "leader_busy_then_connection_error_then_leader_change",
    "leader_stale_command_until_followers",
    "leader_stale_command_all_replicas",
    "leader_connection_error_then_epoch_not_match",
    "leader_connection_error_then_region_not_found",
    "short_timeout_then_connection_error",
    "follower_connection_error_store_alive",
    "follower_connection_error_store_down",
    "follower_connection_errors_all_replicas",
    "follower_busy_all_replicas",
    "follower_busy_then_not_leader_hint",
    "follower_region_not_found_then_leader_connection_error",
    "mixed_connection_error_store_alive",
    "mixed_busy_then_connection_error",
    "prefer_leader_connection_error_store_alive",
    "stale_read_not_ready_then_leader_connection_error",
    "stale_read_connection_error_store_down",
];

fn reply(name: &str) -> Result<Box<dyn Any>> {
    let status = |code, message: &str| Err(Error::GrpcAPI(tonic::Status::new(code, message)));
    let not_leader = |leader: Option<(u64, u64)>| {
        region_err(errorpb::Error {
            not_leader: Some(errorpb::NotLeader {
                region_id: 1,
                leader: leader.map(|(id, store_id)| metapb::Peer {
                    id,
                    store_id,
                    ..Default::default()
                }),
            }),
            ..Default::default()
        })
    };
    let busy = |reason: &str, estimated_wait_ms| {
        region_err(errorpb::Error {
            server_is_busy: Some(errorpb::ServerIsBusy {
                reason: reason.to_owned(),
                estimated_wait_ms,
                ..Default::default()
            }),
            ..Default::default()
        })
    };
    let mut e = errorpb::Error::default();
    match name {
        "ok" => return ok("ok"),
        "unavailable" => return status(tonic::Code::Unavailable, "connection refused"),
        "invalid_argument" => return status(tonic::Code::InvalidArgument, "bad request"),
        "resource_exhausted" => return status(tonic::Code::ResourceExhausted, "message too large"),
        "grpc_canceled" => return status(tonic::Code::Cancelled, "canceled by keepalive"),
        "deadline_exceeded" => return status(tonic::Code::DeadlineExceeded, "timeout"),
        "busy" => return busy("busy", 0),
        "busy_with_wait" => return busy("busy", 500),
        "busy_deadline" => return busy("deadline is exceeded", 0),
        "not_leader" => return not_leader(None),
        "not_leader_hint_41" => return not_leader(Some((101, 41))),
        "not_leader_hint_42" => return not_leader(Some((102, 42))),
        "not_leader_hint_unknown_peer" => return not_leader(Some((199, 99))),
        "region_not_found" => {
            e.region_not_found = Some(errorpb::RegionNotFound { region_id: 1 });
        }
        "stale_command" => e.stale_command = Some(errorpb::StaleCommand {}),
        "epoch_not_match" => e.epoch_not_match = Some(errorpb::EpochNotMatch::default()),
        "data_is_not_ready" => {
            e.data_is_not_ready = Some(errorpb::DataIsNotReady {
                region_id: 1,
                ..Default::default()
            });
        }
        "read_index_not_ready" => {
            e.read_index_not_ready = Some(errorpb::ReadIndexNotReady {
                region_id: 1,
                ..Default::default()
            });
        }
        "flashback_in_progress" => {
            e.flashback_in_progress = Some(errorpb::FlashbackInProgress {
                region_id: 1,
                flashback_start_ts: 50,
            });
        }
        "disk_full" => {
            e.disk_full = Some(errorpb::DiskFull {
                store_id: vec![41],
                reason: "disk full".to_owned(),
            });
        }
        other => panic!("unknown reply {other}"),
    }
    region_err(e)
}

/// The waits counted in `stats` but not in `seen`, sorted; brings `seen` up to date.
fn new_backoffs(
    seen: &mut BTreeMap<&'static str, u32>,
    stats: &SnapshotRuntimeStats,
) -> Vec<&'static str> {
    let now = stats.snapshot().backoff_times;
    let mut out = Vec::new();
    for (&kind, &count) in &now {
        let before = seen.get(kind).copied().unwrap_or(0);
        out.extend((before..count).map(|_| kind));
    }
    *seen = now;
    out
}

fn labels(v: &Value) -> Vec<metapb::StoreLabel> {
    let labels = v.as_array().map(Vec::as_slice).unwrap_or_default();
    labels
        .iter()
        .map(|l| store_label(l["key"].as_str().unwrap(), l["value"].as_str().unwrap()))
        .collect()
}

/// Sends the request of vector `v` once and returns its trace, in the vector's own form.
async fn run(v: &Value) -> Value {
    let stores = v["stores"].as_array().unwrap();
    let peers: Vec<metapb::Peer> = stores
        .iter()
        .map(|s| metapb::Peer {
            id: s["peer_id"].as_u64().unwrap(),
            store_id: s["store_id"].as_u64().unwrap(),
            ..Default::default()
        })
        .collect();
    let leader = stores
        .iter()
        .position(|s| s["is_leader"] == true)
        .map(|i| peers[i].clone());
    let region = crate::region::RegionWithLeader::new(
        metapb::Region {
            id: 1,
            region_epoch: Some(metapb::RegionEpoch {
                conf_ver: 1,
                version: 1,
            }),
            peers,
            ..Default::default()
        },
        leader,
    );
    let ver_id = region.ver_id();
    let store_labels: HashMap<StoreId, Vec<metapb::StoreLabel>> = stores
        .iter()
        .map(|s| (s["store_id"].as_u64().unwrap(), labels(&s["labels"])))
        .collect();
    let states: HashMap<StoreId, Liveness> = v["liveness"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(id, state)| {
            let state = match state.as_str().unwrap() {
                "unreachable" => Liveness::Unreachable,
                "unknown" => Liveness::Unknown,
                other => panic!("unknown liveness {other}"),
            };
            (id.parse().unwrap(), state)
        })
        .collect();
    let liveness = crate::store::StoreLiveness::new(Arc::new(move |store_id| {
        let state = states
            .get(&store_id)
            .copied()
            .unwrap_or(Liveness::Reachable);
        Box::pin(async move { Some(state) })
    }));

    let stats = Arc::new(SnapshotRuntimeStats::default());
    let seen = Arc::new(Mutex::new(BTreeMap::new()));
    let attempts = Arc::new(Mutex::new(Vec::<Value>::new()));
    let replies: Vec<String> = v["replies"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r.as_str().unwrap().to_owned())
        .collect();
    let hook = (stats.clone(), seen.clone(), attempts.clone());
    let (_mock_pd, pd_client, sender, _) =
        setup_cached_sender(vec![region], store_labels, Some(liveness), move |a, req| {
            let (stats, seen, attempts) = &hook;
            let mut attempts = attempts.lock().unwrap();
            let name = replies.get(attempts.len()).map_or("ok", String::as_str);
            attempts.push(json!({
                "backoffs": new_backoffs(&mut seen.lock().unwrap(), stats),
                "store_id": a.store_id,
                "replica_read": a.replica_read,
                "stale_read": a.stale_read,
                "is_retry": req.context.as_ref().unwrap().is_retry_request,
                "reply": name,
            }));
            reply(name)
        });
    pd_client
        .region_for_key(&Key::from(b"k".to_vec()))
        .await
        .unwrap();

    let kind = match v["replica_read_type"].as_str().unwrap() {
        "leader" => ReplicaRead::leader(),
        "follower" => ReplicaRead::follower(),
        "mixed" => ReplicaRead::mixed(),
        "prefer_leader" => ReplicaRead::prefer_leader(),
        other => panic!("unknown replica read type {other}"),
    };
    let request = coprocessor::Request {
        context: Some(kvrpcpb::Context {
            max_execution_duration_ms: v["short_timeout_ms"].as_u64().unwrap(),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut backoff = Backoff::time_budget(20_000)
        .start()
        .with_snapshot_runtime_stats(Some(stats.clone()));
    let result = sender
        .send_with_stale_read(
            &mut backoff,
            &ver_id,
            request,
            Duration::from_secs(60),
            CopSendOptions::new().replica_read(kind.with_match_labels(labels(&v["match_labels"]))),
            if v["stale_read"] == true {
                CopStaleRead::StaleWithMixed
            } else {
                CopStaleRead::Off
            },
        )
        .await;

    let attempts = attempts.lock().unwrap().clone();
    let last_reply = attempts.last().map(|a| a["reply"].clone());
    let outcome = match &result {
        Err(_) => "error",
        Ok(sent) => match &sent.resp.region_error {
            None => "ok",
            Some(e)
                if e.epoch_not_match
                    .as_ref()
                    .is_some_and(|e| e.current_regions.is_empty())
                    && last_reply != Some(json!("epoch_not_match")) =>
            {
                "pseudo_region_error"
            }
            Some(_) => "region_error",
        },
    };
    let cached = pd_client.cached_region_for_ver_id(&ver_id).await.unwrap();
    json!({
        "attempts": attempts,
        "backoffs_at_end": new_backoffs(&mut seen.lock().unwrap(), &stats),
        "outcome": outcome,
        "region_cached": cached.is_some(),
        "leader_store_id": cached.and_then(|r| r.leader).map_or(0, |l| l.store_id),
    })
}

/// One line per trace, for the failure message.
fn show(trace: &Value) -> String {
    let attempts: Vec<String> = trace["attempts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| {
            let flag = |name: &str, short| if a[name] == true { short } else { "" };
            format!(
                "{}{}{}{}{}:{}",
                a["backoffs"],
                a["store_id"],
                flag("replica_read", " replica"),
                flag("stale_read", " stale"),
                flag("is_retry", " retry"),
                a["reply"].as_str().unwrap()
            )
        })
        .collect();
    format!(
        "{} then {} {} cached={} leader={}",
        attempts.join(", "),
        trace["backoffs_at_end"],
        trace["outcome"],
        trace["region_cached"],
        trace["leader_store_id"]
    )
}

#[tokio::test(start_paused = true)]
async fn govec_replay_send_sequence_vectors() {
    let raw = include_str!("../../../../tests/vectors/client_go_v2/send_sequence.jsonl");
    let mut different = Vec::new();
    let mut report = String::new();
    let mut count = 0;
    for line in raw.lines() {
        let v: Value = serde_json::from_str(line).unwrap();
        count += 1;
        let want: BTreeSet<String> = v["traces"].as_array().unwrap().iter().map(show).collect();
        let samples = if want.len() > 1 { SAMPLES } else { 1 };
        let mut got = BTreeSet::new();
        for _ in 0..samples {
            got.insert(show(&run(&v).await));
        }
        if got != want {
            let id = v["id"].as_str().unwrap();
            different.push(id.to_owned());
            report += &format!("{id}\n  client-go:   {want:#?}\n  client-rust: {got:#?}\n");
        }
    }
    assert_eq!(count, 53, "vectors in send_sequence.jsonl");
    assert_eq!(
        different, KNOWN_DIFFERENT,
        "the cases that differ from client-go changed:\n{report}"
    );
}
