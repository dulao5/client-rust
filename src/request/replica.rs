// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! The replica-read policy of a read, and the replica selection of the generic request plans.
//!
//! Reads choose their replicas with [`SendSelector`](super::send_selector::SendSelector). The
//! [`ReplicaSelector`] here serves the requests that go through a
//! [`PlanBuilder`](super::PlanBuilder): writes, raw requests and lock scans, all of which want
//! the leader.

use std::time::Duration;

use crate::proto::metapb;
use crate::region::RegionWithLeader;
use crate::region::StoreId;
use crate::store::Liveness;

// go: client-go tikvrpc.NewReplicaReadRequest L3
/// Replica selection policy for transactional KV reads.
///
/// Mirrors client-go `kv.ReplicaReadType` (`kv/store_vars.go:58-71`), excluding `Learner`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ReplicaReadType {
    /// Read from the region leader (default). Falls back to followers with `replica_read = true`
    /// only after a configurable short read timeout (`tikv_client_read_timeout`).
    #[default]
    Leader,
    /// Prefer follower replicas (`replica_read = true`), falling back to the leader
    /// (`replica_read = false`) only when all followers are unavailable or exhausted.
    Follower,
    /// Read from any healthy voter replica (leader or follower), choosing uniformly at random
    /// among highest-scoring candidates.
    Mixed,
    /// Prefer the region leader when healthy (`replica_read = false`), falling back to
    /// followers (`replica_read = true`) when the leader is unavailable or busy.
    PreferLeader,
}

impl ReplicaReadType {
    // go: client-go kv.ReplicaReadType.IsFollowerRead L1
    /// Returns `true` when non-leader replicas may be selected for normal reads
    /// (client-go `ReplicaReadType.IsFollowerRead`).
    pub fn is_follower_read(self) -> bool {
        self != ReplicaReadType::Leader
    }
}

/// Replica-read configuration for transactional KV reads (`get`, `batch_get`, `scan`, `scanner`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ReplicaRead {
    /// Target replica policy.
    pub kind: ReplicaReadType,
    /// Optional store labels that preferred replicas must match (all key-value pairs required).
    pub match_labels: Vec<metapb::StoreLabel>,
}

impl Eq for ReplicaRead {}

impl ReplicaRead {
    /// Read from the region leader only (default).
    pub fn leader() -> Self {
        Self {
            kind: ReplicaReadType::Leader,
            match_labels: Vec::new(),
        }
    }

    /// Read from follower replicas (`replica_read = true`), falling back to the leader
    /// (`replica_read = false`) only when all followers are unavailable or exhausted.
    pub fn follower() -> Self {
        Self {
            kind: ReplicaReadType::Follower,
            match_labels: Vec::new(),
        }
    }

    /// Read from any healthy voter replica (leader or follower), chosen uniformly at random
    /// among highest-scoring candidates.
    pub fn mixed() -> Self {
        Self {
            kind: ReplicaReadType::Mixed,
            match_labels: Vec::new(),
        }
    }

    // go: client-go locate.WithPerferLeader L2
    /// Prefer the region leader when healthy (`replica_read = false`), falling back to
    /// followers (`replica_read = true`) when the leader is unavailable or busy.
    pub fn prefer_leader() -> Self {
        Self {
            kind: ReplicaReadType::PreferLeader,
            match_labels: Vec::new(),
        }
    }

    // go: client-go tikv.WithMatchLabels L2
    // go: client-go txnsnapshot.KVSnapshot.SetMatchStoreLabels L2
    // go: client-go locate.WithMatchLabels L2
    /// Require preferred stores to match every `(key, value)` entry in `labels`.
    #[must_use]
    pub fn with_match_labels(
        mut self,
        labels: impl IntoIterator<Item = metapb::StoreLabel>,
    ) -> Self {
        self.match_labels = labels.into_iter().collect();
        self
    }
}

/// Maximum attempts against the cached leader in [`ReplicaReadType::Leader`] mode (`client-go`
/// `maxReplicaAttempt = 10`, `internal/locate/region_request.go:709`) for errors that retry the
/// leader in place without marking `not_leader` (such as `StaleCommand`).
pub(crate) const MAX_REPLICA_ATTEMPT: u32 = 10;

/// Maximum cumulative RPC attempt duration against the cached leader in
/// [`ReplicaReadType::Leader`] mode before stepping through remaining voters (`client-go`
/// `maxReplicaAttemptTime = 50 * time.Second`, `internal/locate/region_request.go:713`).
// go: client-go locate.maxReplicaAttemptTime L1
pub(crate) const MAX_REPLICA_ATTEMPT_TIME: Duration = Duration::from_secs(50);

// go: client-go locate.regionStore.filterStoreCandidate L2
/// Returns `true` when `store_labels` contains every `(key, value)` pair in `target_labels`
/// (including trivially when `target_labels` is empty), matching client-go `Store.IsLabelsMatch`
/// (`internal/locate/store_cache.go:360-386`).
// go: client-go locate.Store.IsLabelsMatch L1
pub(crate) fn is_labels_match(
    store_labels: &[metapb::StoreLabel],
    target_labels: &[metapb::StoreLabel],
) -> bool {
    target_labels.iter().all(|target| {
        // go: client-go locate.isStoreContainLabel L2
        store_labels
            .iter()
            .any(|label| label.key == target.key && label.value == target.value)
    })
}

/// Target selected by [`ReplicaSelector::next`].
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SelectedReplica {
    pub(crate) peer: metapb::Peer,
    /// Whether this target is a non-leader voter rather than the cached leader.
    pub(crate) is_fallback: bool,
}

/// Selects the replicas of one region request across its rounds. The request always wants the
/// leader; the other voters are there to find a new one.
///
/// A round has these candidates, each tried once:
/// 1. the cached leader, if its store is [`Liveness::Reachable`] (and the round is not the
///    follower probe after `ServerIsBusy(0)`, see [`Self::begin_round`]);
/// 2. the other data-bearing voters, in the order of the region's peers, unless their store is
///    [`Liveness::Unreachable`]: a request to an unreachable leader cannot wake a cold Raft
///    group, so each voter gets a try before the region is loaded from PD again. Learners and
///    witnesses cannot campaign, so they are left out;
/// 3. the cached leader, if the liveness of its store is [`Liveness::Unknown`].
#[derive(Clone, Debug)]
pub(crate) struct ReplicaSelector {
    region: RegionWithLeader,
    /// The attempts at the leader and the time they took, over all rounds.
    leader_attempts: u32,
    leader_attempted_time: Duration,
    /// The candidates tried in this round: the leader, and the others by their index in the
    /// region's peers.
    leader_tried: bool,
    voters_tried: Vec<usize>,
    /// Whether the last selection was the leader.
    leader_selected: bool,
    /// `ServerIsBusy(0)` answers of the leader.
    busy_count: u8,
    follower_probe_done: bool,
    followers_only_round: bool,
}

impl ReplicaSelector {
    const LEADER_BUSY_PROBE_THRESHOLD: u8 = 2;

    // go: client-go locate.newReplicaSelector L2
    pub(crate) fn new(region: RegionWithLeader) -> Self {
        Self {
            region,
            leader_attempts: 0,
            leader_attempted_time: Duration::ZERO,
            leader_tried: false,
            voters_tried: Vec::new(),
            leader_selected: false,
            busy_count: 0,
            follower_probe_done: false,
            followers_only_round: false,
        }
    }

    pub(crate) fn region(&self) -> &RegionWithLeader {
        &self.region
    }

    /// Start a new round: every candidate may be tried again.
    ///
    /// Returns whether this round is the follower probe, which skips the leader: it comes once,
    /// after the leader answered `ServerIsBusy(0)` [`Self::LEADER_BUSY_PROBE_THRESHOLD`] times.
    pub(crate) fn begin_round(&mut self) -> bool {
        self.leader_tried = false;
        self.voters_tried.clear();
        self.leader_selected = false;
        self.followers_only_round =
            !self.follower_probe_done && self.busy_count >= Self::LEADER_BUSY_PROBE_THRESHOLD;
        self.follower_probe_done |= self.followers_only_round;
        self.followers_only_round
    }

    pub(crate) fn is_followers_only_round(&self) -> bool {
        self.followers_only_round
    }

    // go: client-go locate.Region.AnyStorePeer L2
    // go: client-go locate.RegionRequestSender.getRPCContext L2
    // go: client-go locate.regionStore.kvPeer L2
    // go: client-go locate.regionStore.switchNextTiKVPeer L2
    // go: client-go locate.replicaSelector.next L2
    /// The next candidate of the round, or `None` if none is left.
    ///
    /// `liveness` is asked for each selection (as client-go's `isCandidate` does), so a store
    /// that becomes unreachable during the round is skipped.
    pub(crate) fn next(
        &mut self,
        mut liveness: impl FnMut(StoreId) -> Liveness,
    ) -> Option<SelectedReplica> {
        let leader = self.region.leader.as_ref();
        let leader_liveness = leader
            .filter(|_| !self.followers_only_round && !self.leader_tried)
            .map(|leader| liveness(leader.store_id));
        if leader_liveness == Some(Liveness::Reachable) {
            return self.select_leader();
        }
        let leader_store_id = leader.map(|leader| leader.store_id);
        let voter = self.region.region.peers.iter().enumerate().find(|(i, p)| {
            leader_store_id != Some(p.store_id)
                && !p.is_witness
                && p.role != metapb::PeerRole::Learner as i32
                && !self.voters_tried.contains(i)
                && liveness(p.store_id) != Liveness::Unreachable
        });
        if let Some((i, peer)) = voter {
            self.voters_tried.push(i);
            self.leader_selected = false;
            return Some(SelectedReplica {
                peer: peer.clone(),
                is_fallback: true,
            });
        }
        if leader_liveness == Some(Liveness::Unknown) {
            return self.select_leader();
        }
        None
    }

    fn select_leader(&mut self) -> Option<SelectedReplica> {
        let peer = self.region.leader.clone()?;
        self.leader_tried = true;
        self.leader_attempts = self.leader_attempts.saturating_add(1);
        self.leader_selected = true;
        Some(SelectedReplica {
            peer,
            is_fallback: false,
        })
    }

    // go: client-go locate.replicaSelector.onServerIsBusy L2
    /// Record a `ServerIsBusy` answer of the selected replica. Those of the leader without an
    /// estimated wait lead to the follower probe of [`Self::begin_round`].
    pub(crate) fn on_server_is_busy(&mut self, estimated_wait_ms: u32) {
        if self.leader_selected && estimated_wait_ms == 0 {
            self.busy_count = self.busy_count.saturating_add(1);
        }
    }

    /// Record how long the last attempt took (client-go `replica.onAttemptCompleted`,
    /// `internal/locate/region_request.go:620-628`).
    // go: client-go locate.recordAttemptedTime L2
    pub(crate) fn record_attempt_duration(&mut self, elapsed: Duration) {
        if self.leader_selected {
            self.leader_attempted_time = self.leader_attempted_time.saturating_add(elapsed);
        }
    }

    // go: client-go locate.isLeaderCandidate L2
    // go: client-go locate.replica.isExhausted L2
    /// Record an answer after which the leader is tried again at once (`StaleCommand`,
    /// `DataIsNotReady`), until it had [`MAX_REPLICA_ATTEMPT`] attempts or
    /// [`MAX_REPLICA_ATTEMPT_TIME`] (client-go `isLeaderCandidate`,
    /// `internal/locate/replica_selector.go:233-248`). A voter is not tried twice.
    pub(crate) fn on_stale_command(&mut self) {
        if self.leader_selected
            && self.leader_attempts < MAX_REPLICA_ATTEMPT
            && self.leader_attempted_time < MAX_REPLICA_ATTEMPT_TIME
        {
            self.leader_tried = false;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::proto::metapb::RegionEpoch;

    fn peer(id: u64, store_id: u64) -> metapb::Peer {
        metapb::Peer {
            id,
            store_id,
            ..Default::default()
        }
    }

    fn region_with_peers(
        peers: Vec<metapb::Peer>,
        leader: Option<metapb::Peer>,
    ) -> RegionWithLeader {
        RegionWithLeader::new(
            metapb::Region {
                id: 1,
                region_epoch: Some(RegionEpoch {
                    conf_ver: 1,
                    version: 1,
                }),
                peers,
                ..Default::default()
            },
            leader,
        )
    }

    fn drain_round(
        selector: &mut ReplicaSelector,
        liveness: impl FnMut(StoreId) -> Liveness,
    ) -> Vec<SelectedReplica> {
        let mut liveness = liveness;
        let mut out = Vec::new();
        while let Some(target) = selector.next(&mut liveness) {
            out.push(target);
        }
        out
    }

    #[test]
    fn leader_first_then_remaining_voters_in_order() {
        let p44 = peer(2, 44);
        let p41 = peer(1, 41);
        let p45 = peer(3, 45);
        let region = region_with_peers(vec![p44.clone(), p41.clone(), p45.clone()], Some(p41));
        let mut selector = ReplicaSelector::new(region);

        assert!(!selector.begin_round());
        let selected = drain_round(&mut selector, |_| Liveness::Reachable);
        assert_eq!(
            selected
                .iter()
                .map(|s| (s.peer.store_id, s.is_fallback))
                .collect::<Vec<_>>(),
            vec![(41, false), (44, true), (45, true)]
        );
    }

    #[test]
    fn skips_learners_and_witnesses() {
        let leader = peer(1, 41);
        let mut learner = peer(2, 42);
        learner.role = metapb::PeerRole::Learner as i32;
        let mut witness = peer(3, 43);
        witness.is_witness = true;
        let voter = peer(4, 44);

        let region = region_with_peers(vec![leader.clone(), learner, witness, voter], Some(leader));
        let mut selector = ReplicaSelector::new(region);

        let selected = drain_round(&mut selector, |_| Liveness::Reachable);
        assert_eq!(
            selected
                .iter()
                .map(|s| (s.peer.store_id, s.is_fallback))
                .collect::<Vec<_>>(),
            vec![(41, false), (44, true)]
        );
    }

    #[test]
    fn handles_empty_peers_with_leader_and_missing_leader() {
        // Leader present, peers empty (common in mock fixtures).
        let leader = peer(1, 41);
        let mut selector = ReplicaSelector::new(region_with_peers(vec![], Some(leader)));
        let selected = drain_round(&mut selector, |_| Liveness::Reachable);
        assert_eq!(
            selected
                .iter()
                .map(|s| (s.peer.store_id, s.is_fallback))
                .collect::<Vec<_>>(),
            vec![(41, false)]
        );

        // No cached leader: every voter is a fallback target.
        let mut selector =
            ReplicaSelector::new(region_with_peers(vec![peer(1, 41), peer(2, 44)], None));
        let selected = drain_round(&mut selector, |_| Liveness::Reachable);
        assert_eq!(
            selected
                .iter()
                .map(|s| (s.peer.store_id, s.is_fallback))
                .collect::<Vec<_>>(),
            vec![(41, true), (44, true)]
        );

        // No leader and no voters: exhausted immediately.
        let mut selector = ReplicaSelector::new(region_with_peers(vec![], None));
        assert!(selector.next(|_| Liveness::Reachable).is_none());
    }

    #[test]
    fn store_liveness_skips_unreachable_and_defers_unknown_leader() {
        let p41 = peer(1, 41);
        let p44 = peer(2, 44);
        let p45 = peer(3, 45);
        let p46 = peer(4, 46);
        let region = region_with_peers(vec![p41.clone(), p44, p45, p46], Some(p41));
        let mut selector = ReplicaSelector::new(region);

        let mut liveness_map = HashMap::from([
            (41, Liveness::Unreachable),
            (44, Liveness::Reachable),
            (45, Liveness::Unreachable),
            (46, Liveness::Unknown),
        ]);

        assert!(!selector.begin_round());
        let selected = drain_round(&mut selector, |id| {
            liveness_map
                .get(&id)
                .copied()
                .unwrap_or(Liveness::Reachable)
        });
        assert_eq!(
            selected
                .iter()
                .map(|s| (s.peer.store_id, s.is_fallback))
                .collect::<Vec<_>>(),
            vec![(44, true), (46, true)]
        );

        // Unknown leader is tried after reachable/unknown voters.
        liveness_map.insert(41, Liveness::Unknown);
        assert!(!selector.begin_round());
        let selected = drain_round(&mut selector, |id| {
            liveness_map
                .get(&id)
                .copied()
                .unwrap_or(Liveness::Reachable)
        });
        assert_eq!(
            selected
                .iter()
                .map(|s| (s.peer.store_id, s.is_fallback))
                .collect::<Vec<_>>(),
            vec![(44, true), (46, true), (41, false)]
        );

        // Leader comes back reachable -> tried first again on the next round.
        liveness_map.insert(41, Liveness::Reachable);
        assert!(!selector.begin_round());
        let first = selector
            .next(|id| {
                liveness_map
                    .get(&id)
                    .copied()
                    .unwrap_or(Liveness::Reachable)
            })
            .unwrap();
        assert_eq!((first.peer.store_id, first.is_fallback), (41, false));

        // All stores unreachable -> exhausted immediately.
        for id in [41, 44, 45, 46] {
            liveness_map.insert(id, Liveness::Unreachable);
        }
        assert!(!selector.begin_round());
        assert!(selector
            .next(|id| liveness_map
                .get(&id)
                .copied()
                .unwrap_or(Liveness::Reachable))
            .is_none());
    }

    #[test]
    fn server_is_busy_triggers_one_shot_follower_probe_and_restores_leader() {
        let p41 = peer(1, 41);
        let p44 = peer(2, 44);
        let p45 = peer(3, 45);
        let region = region_with_peers(vec![p41.clone(), p44, p45], Some(p41));
        let mut selector = ReplicaSelector::new(region);

        // Round 1: leader answers ServerIsBusy(0).
        assert!(!selector.begin_round());
        assert!(!selector.is_followers_only_round());
        let target = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!(target.peer.store_id, 41);
        selector.on_server_is_busy(0);

        // Round 2: leader is still tried first; second ServerIsBusy(0) arms the probe.
        assert!(!selector.begin_round());
        let target = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!(target.peer.store_id, 41);
        selector.on_server_is_busy(0);

        // Round 3: one-shot follower probe skips the cached leader.
        assert!(selector.begin_round());
        assert!(selector.is_followers_only_round());
        let mut probed = Vec::new();
        while let Some(target) = selector.next(|_| Liveness::Reachable) {
            probed.push((target.peer.store_id, target.is_fallback));
        }
        assert_eq!(probed, vec![(44, true), (45, true)]);

        // Round 4: probe is one-shot; leader is restored and voters remain fallback candidates.
        assert!(!selector.begin_round());
        assert!(!selector.is_followers_only_round());
        let restored = drain_round(&mut selector, |_| Liveness::Reachable);
        assert_eq!(
            restored
                .iter()
                .map(|s| (s.peer.store_id, s.is_fallback))
                .collect::<Vec<_>>(),
            vec![(41, false), (44, true), (45, true)]
        );
    }

    #[test]
    fn an_unreachable_leader_is_skipped() {
        let p41 = peer(1, 41);
        let p44 = peer(2, 44);
        let p45 = peer(3, 45);
        let region = region_with_peers(vec![p41.clone(), p44, p45], Some(p41));
        let mut selector = ReplicaSelector::new(region);

        let selected = drain_round(&mut selector, |store_id| {
            if store_id == 41 {
                Liveness::Unreachable
            } else {
                Liveness::Reachable
            }
        });
        assert_eq!(
            selected
                .iter()
                .map(|s| (s.peer.store_id, s.is_fallback))
                .collect::<Vec<_>>(),
            vec![(44, true), (45, true)]
        );
    }

    #[test]
    fn on_stale_command_retries_leader_up_to_max_then_steps_through_voters() {
        let p41 = peer(1, 41);
        let p44 = peer(2, 44);
        let p45 = peer(3, 45);
        let region = region_with_peers(vec![p41.clone(), p44, p45], Some(p41));

        // Retries leader up to MAX_REPLICA_ATTEMPT (10) attempts, then walks
        // remaining voters once each.
        let mut leader_sel = ReplicaSelector::new(region);
        assert!(!leader_sel.begin_round());
        let mut leader_stores = Vec::new();
        while let Some(target) = leader_sel.next(|_| Liveness::Reachable) {
            leader_stores.push((target.peer.store_id, target.is_fallback));
            leader_sel.on_stale_command();
        }
        let mut expected = vec![(41, false); MAX_REPLICA_ATTEMPT as usize];
        expected.push((44, true));
        expected.push((45, true));
        assert_eq!(leader_stores, expected);
    }

    #[test]
    fn on_stale_command_stops_leader_retries_after_max_attempt_time() {
        let p41 = peer(1, 41);
        let p44 = peer(2, 44);
        let p45 = peer(3, 45);
        let region = region_with_peers(vec![p41.clone(), p44, p45], Some(p41));

        let mut sel = ReplicaSelector::new(region);
        assert!(!sel.begin_round());

        // Attempt 1: 25s (< 50s) keeps leader selectable.
        let t1 = sel.next(|_| Liveness::Reachable).unwrap();
        assert_eq!(t1.peer.store_id, 41);
        sel.record_attempt_duration(Duration::from_secs(25));
        sel.on_stale_command();

        // Attempt 2: +25s = 50s (>= MAX_REPLICA_ATTEMPT_TIME) exhausts leader despite attempts == 2 < 10.
        let t2 = sel.next(|_| Liveness::Reachable).unwrap();
        assert_eq!(t2.peer.store_id, 41);
        sel.record_attempt_duration(Duration::from_secs(25));
        sel.on_stale_command();

        // Next selections step through the remaining voters once each, then exhaust.
        let t3 = sel.next(|_| Liveness::Reachable).unwrap();
        assert_eq!((t3.peer.store_id, t3.is_fallback), (44, true));
        sel.on_stale_command();
        let t4 = sel.next(|_| Liveness::Reachable).unwrap();
        assert_eq!((t4.peer.store_id, t4.is_fallback), (45, true));
        sel.on_stale_command();
        assert!(sel.next(|_| Liveness::Reachable).is_none());
    }
}
