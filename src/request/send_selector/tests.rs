// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Replays `replica_selector.jsonl`: the replicas and read flags client-go's `SendReqCtx` chose
//! (`tools/govec`), attempt by attempt. Each vector holds the choices of every attempt that
//! client-go was seen to make, so both a choice it never makes and one that never comes up here
//! are failures.

use std::collections::BTreeSet;

use serde_json::Value;

use super::*;
use crate::proto::metapb::RegionEpoch;

/// How often a vector runs: enough to see each of the replicas chosen at random.
const SAMPLES: usize = 200;

/// `(store, Context.replica_read, Context.stale_read)` of an attempt.
type Choice = (StoreId, bool, bool);

fn reachable(_: StoreId) -> Liveness {
    Liveness::Reachable
}

fn labels(v: &Value) -> Vec<metapb::StoreLabel> {
    let field = |l: &Value, name| l[name].as_str().unwrap().to_owned();
    v.as_array()
        .into_iter()
        .flatten()
        .map(|l| metapb::StoreLabel {
            key: field(l, "key"),
            value: field(l, "value"),
        })
        .collect()
}

fn region(vector: &Value) -> RegionWithLeader {
    let mut peers = Vec::new();
    let mut leader = None;
    for s in vector["stores"].as_array().unwrap() {
        let mut peer = metapb::Peer {
            id: s["peer_id"].as_u64().unwrap(),
            store_id: s["store_id"].as_u64().unwrap(),
            ..Default::default()
        };
        if s["learner"] == true {
            peer.role = metapb::PeerRole::Learner as i32;
        }
        if s["is_leader"] == true {
            leader = Some(peer.clone());
        }
        peers.push(peer);
    }
    let region = metapb::Region {
        id: 1,
        region_epoch: Some(RegionEpoch {
            conf_ver: 1,
            version: 1,
        }),
        peers,
        ..Default::default()
    };
    RegionWithLeader::new(region, leader)
}

/// The choices of client-go for each attempt.
fn expected(vector: &Value) -> Vec<BTreeSet<Choice>> {
    let choice = |t: &Value| {
        (
            t["store_id"].as_u64().unwrap(),
            t["replica_read"].as_bool().unwrap(),
            t["stale_read"] == true,
        )
    };
    let choices = |v: &Value| v.as_array().unwrap().iter().map(choice).collect();
    match vector["kind"].as_str().unwrap() {
        "replica_selection" => vec![choices(&vector["allowed_targets"])],
        "replica_failover" => {
            let mut attempts = vec![
                BTreeSet::from([choice(&vector["first_attempt"])]),
                choices(&vector["second_allowed"]),
            ];
            if vector["third_attempt"].is_object() {
                attempts.push(BTreeSet::from([choice(&vector["third_attempt"])]));
            }
            attempts
        }
        "stale_read_sequence" => {
            let attempts = vector["allowed"].as_array().unwrap();
            attempts.iter().map(choices).collect()
        }
        other => panic!("unknown kind of vector: {other}"),
    }
}

/// What the sender does with the reply `error`, to try again.
fn on_error(selector: &mut SendSelector, error: &str) {
    match error {
        "not_leader_nil" => selector.on_not_leader(),
        "not_leader_hint_42" | "not_leader_hint_43" => {
            selector.on_not_leader();
            let store_id: StoreId = error.rsplit('_').next().unwrap().parse().unwrap();
            let peers = &selector.region().region.peers;
            let leader = peers.iter().find(|p| p.store_id == store_id);
            let leader = leader.unwrap().clone();
            let hint = selector.on_leader_hint(&leader, reachable);
            assert_eq!(hint, LeaderHint::Accepted);
        }
        "deadline_exceeded" => selector.on_read_timeout(),
        "region_not_found" => assert!(selector.on_region_not_found()),
        "flashback_in_progress" => assert!(selector.on_flashback_in_progress()),
        "data_is_not_ready" => selector.on_data_is_not_ready(),
        other => panic!("unknown error: {other}"),
    }
}

// go: client-go locate.replicaSelector.next L2
#[test]
fn replays_the_choices_of_client_go() {
    let raw = include_str!("../../../tests/vectors/client_go_v2/replica_selector.jsonl");
    let mut count = 0;
    for line in raw.lines().filter(|l| !l.trim().is_empty()) {
        count += 1;
        let vector: Value = serde_json::from_str(line).unwrap();
        let id = vector["id"].as_str().unwrap();
        let kind = match vector["replica_read_type"].as_str() {
            None | Some("leader") => ReplicaReadType::Leader,
            Some("follower") => ReplicaReadType::Follower,
            Some("mixed") => ReplicaReadType::Mixed,
            Some("prefer_leader") => ReplicaReadType::PreferLeader,
            Some(other) => panic!("{id}: unknown replica read type {other}"),
        };
        let mut request = RequestState::new(kind, vector["kind"] == "stale_read_sequence");
        if vector["meet_lock"] == true {
            request.disable_stale_read_meet_lock();
        }
        let is_read_req = vector["is_read_req"] != false;
        let region = region(&vector);
        let match_labels = labels(&vector["match_labels"]);
        let expected = expected(&vector);

        let mut seen = vec![BTreeSet::new(); expected.len()];
        for _ in 0..SAMPLES {
            let mut selector =
                SendSelector::new(region.clone(), &request, &match_labels, is_read_req);
            for (i, seen) in seen.iter_mut().enumerate() {
                if i > 0 {
                    let error = &vector["injected_errors"][i - 1];
                    on_error(&mut selector, error.as_str().unwrap());
                }
                if !selector.stores_to_label(reachable).is_empty() {
                    selector.set_store_labels(|store_id| {
                        let mut stores = vector["stores"].as_array().unwrap().iter();
                        let store = stores.find(|s| s["store_id"] == store_id)?;
                        Some(labels(&store["labels"]))
                    });
                }
                let peer = selector.next(reachable);
                let store_id = peer
                    .unwrap_or_else(|| panic!("{id}: no replica for attempt {i}"))
                    .store_id;
                seen.insert((store_id, selector.replica_read, selector.stale_read));
            }
        }
        assert_eq!(seen, expected, "{id}");
    }
    assert_eq!(count, 34, "vectors in replica_selector.jsonl");
}
