// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Per-region replica selection for KV requests.
//!
//! Mirrors client-go's `replicaSelector` (`internal/locate/replica_selector.go`), currently
//! implementing Leader mode (RR-2/RR-3): normal leader-first voter fallback (`replica_read = false`)
//! plus immediate follower failover with `Context.replica_read = true` when a transactional read
//! hits a configurable short read timeout (`tikv_client_read_timeout`).

use std::fmt;

use crate::proto::metapb;
use crate::region::RegionWithLeader;
use crate::region::StoreId;
use crate::store::Liveness;

/// Per-replica outcome flags accumulated over one region request.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ReplicaFlags {
    pub(crate) not_leader: bool,
    pub(crate) deadline: bool,
    pub(crate) server_is_busy: bool,
}

/// Per-peer state tracked by [`ReplicaSelector`] across retry rounds of a region request.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Replica {
    pub(crate) peer: metapb::Peer,
    pub(crate) is_leader: bool,
    pub(crate) attempts: u32,
    pub(crate) attempted_in_round: bool,
    pub(crate) flags: ReplicaFlags,
}

impl Replica {
    fn new(peer: metapb::Peer, is_leader: bool) -> Self {
        Self {
            peer,
            is_leader,
            attempts: 0,
            attempted_in_round: false,
            flags: ReplicaFlags::default(),
        }
    }
}

/// Target selected by [`ReplicaSelector::next`].
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SelectedReplica {
    pub(crate) peer: metapb::Peer,
    /// Whether this target is a fallback voter rather than the cached leader.
    pub(crate) is_fallback: bool,
    /// Whether the request should set `Context.replica_read`.
    pub(crate) replica_read: bool,
}

/// Selects target replicas across retry rounds of a single region request.
///
/// In Leader mode, each round preserves the candidate order:
/// 1. The cached leader first if its store's liveness is [`Liveness::Reachable`]
///    (and it has not been marked `deadline` or `not_leader`, nor is the round a
///    `ServerIsBusy(0)` follower probe);
/// 2. Remaining data-bearing voters (excluding learners and witnesses) whose stores
///    are not [`Liveness::Unreachable`], in region peer order (with `replica_read = true`
///    when `is_read_req` is `true` and the cached leader has `flags.deadline` set);
/// 3. The cached leader last if its store's liveness is [`Liveness::Unknown`] (and not
///    excluded by `deadline`, `not_leader`, or `followers_only_round`).
#[derive(Clone, Debug)]
pub(crate) struct ReplicaSelector {
    region: RegionWithLeader,
    is_read_req: bool,
    replicas: Vec<Replica>,
    leader_idx: Option<usize>,
    current_idx: Option<usize>,
    busy_leader_peer_id: Option<u64>,
    busy_count: u8,
    follower_probe_done: bool,
    followers_only_round: bool,
}

impl ReplicaSelector {
    const LEADER_BUSY_PROBE_THRESHOLD: u8 = 2;

    /// Build a selector for `region` in Leader mode.
    pub(crate) fn new(region: RegionWithLeader, is_read_req: bool) -> Self {
        let leader_store_id = region.leader.as_ref().map(|leader| leader.store_id);
        let mut replicas = Vec::with_capacity(region.region.peers.len() + 1);
        let mut leader_idx = None;

        // A request to an unreachable cached leader cannot wake a cold Raft
        // group. Lazily try each data-bearing voter after the cached leader
        // before invalidating it and going back to PD. Learners and witnesses
        // cannot campaign and are not useful for cold-region recovery.
        for peer in &region.region.peers {
            if leader_store_id == Some(peer.store_id) {
                if leader_idx.is_none() {
                    if let Some(leader) = &region.leader {
                        leader_idx = Some(replicas.len());
                        replicas.push(Replica::new(leader.clone(), true));
                    }
                }
                continue;
            }
            if peer.is_witness || peer.role == metapb::PeerRole::Learner as i32 {
                continue;
            }
            replicas.push(Replica::new(peer.clone(), false));
        }

        // Some test doubles construct a RegionWithLeader with `leader: Some(..)` and an empty
        // `region.peers`; keep the leader selectable in that case too.
        if leader_idx.is_none() {
            if let Some(leader) = &region.leader {
                leader_idx = Some(replicas.len());
                replicas.push(Replica::new(leader.clone(), true));
            }
        }

        Self {
            region,
            is_read_req,
            replicas,
            leader_idx,
            current_idx: None,
            busy_leader_peer_id: None,
            busy_count: 0,
            follower_probe_done: false,
            followers_only_round: false,
        }
    }

    pub(crate) fn region(&self) -> &RegionWithLeader {
        &self.region
    }

    pub(crate) fn is_read_req(&self) -> bool {
        self.is_read_req
    }

    /// Whether the cached leader has `flags.deadline` set from a configurable short read timeout.
    pub(crate) fn leader_has_deadline(&self) -> bool {
        self.leader_idx
            .is_some_and(|idx| self.replicas[idx].flags.deadline)
    }

    /// Whether any replica in this selector recorded a configurable short read timeout
    /// (`client-go` `hasDeadlineExceededError`, `replica_selector.go:310-318`).
    pub(crate) fn has_deadline_error(&self) -> bool {
        self.replicas.iter().any(|replica| replica.flags.deadline)
    }

    fn in_deadline_failover(&self) -> bool {
        self.is_read_req && self.leader_has_deadline()
    }

    /// Clear `deadline` flags and reset per-round attempt markers so the cached leader can be
    /// retried with the default timeout (`replica_read = false`) once follower failover has no
    /// remaining candidates.
    pub(crate) fn clear_deadline_for_retry(&mut self) {
        for replica in &mut self.replicas {
            replica.flags.deadline = false;
            replica.attempted_in_round = false;
        }
        self.current_idx = None;
        self.followers_only_round = false;
    }

    /// Start a new round over the region's peers.
    ///
    /// Resets per-round attempt markers (unless continuing a short read-timeout follower failover
    /// across same-region retries such as `ReadIndexNotReady`, so each follower is still tried
    /// at most once before falling back to the leader) and returns whether this round is the
    /// one-shot follower probe triggered by consecutive `ServerIsBusy(0)` responses from the
    /// cached leader.
    pub(crate) fn begin_round(&mut self) -> bool {
        self.current_idx = None;
        if self.in_deadline_failover() {
            self.followers_only_round = false;
            return false;
        }
        for replica in &mut self.replicas {
            replica.attempted_in_round = false;
        }
        let followers_only =
            !self.follower_probe_done && self.busy_count >= Self::LEADER_BUSY_PROBE_THRESHOLD;
        if followers_only {
            self.follower_probe_done = true;
        }
        self.followers_only_round = followers_only;
        followers_only
    }

    pub(crate) fn is_followers_only_round(&self) -> bool {
        self.followers_only_round
    }

    /// Select the next untried replica in the current round, given a store liveness lookup.
    ///
    /// Queries `liveness` live on each candidate selection rather than taking a single snapshot
    /// at round start (matching client-go's per-`next` `isCandidate` check). If a store
    /// transitions to [`Liveness::Unreachable`] mid-round, subsequent selections in the same
    /// round skip it immediately.
    pub(crate) fn next(
        &mut self,
        mut liveness: impl FnMut(StoreId) -> Liveness,
    ) -> Option<SelectedReplica> {
        let idx = self.select_next_idx(&mut liveness)?;
        let replica_read =
            self.is_read_req && !self.replicas[idx].is_leader && self.leader_has_deadline();
        debug_assert!(!replica_read || self.is_read_req);
        let replica = &mut self.replicas[idx];
        replica.attempted_in_round = true;
        replica.attempts = replica.attempts.saturating_add(1);
        self.current_idx = Some(idx);
        Some(SelectedReplica {
            peer: replica.peer.clone(),
            is_fallback: !replica.is_leader,
            replica_read,
        })
    }

    fn select_next_idx(&self, liveness: &mut impl FnMut(StoreId) -> Liveness) -> Option<usize> {
        let leader_liveness = if !self.followers_only_round {
            self.leader_idx
                .map(|idx| (idx, &self.replicas[idx]))
                .filter(|(_, replica)| {
                    !replica.attempted_in_round
                        && !replica.flags.deadline
                        && !replica.flags.not_leader
                })
                .map(|(idx, replica)| (idx, liveness(replica.peer.store_id)))
        } else {
            None
        };

        if let Some((idx, Liveness::Reachable)) = leader_liveness {
            return Some(idx);
        }

        for (idx, replica) in self.replicas.iter().enumerate() {
            if replica.is_leader || replica.attempted_in_round {
                continue;
            }
            if liveness(replica.peer.store_id) != Liveness::Unreachable {
                return Some(idx);
            }
        }

        if let Some((idx, Liveness::Unknown)) = leader_liveness {
            return Some(idx);
        }

        None
    }

    /// Mark the currently selected replica with `not_leader`.
    pub(crate) fn on_not_leader(&mut self) {
        if let Some(idx) = self.current_idx {
            self.replicas[idx].flags.not_leader = true;
        }
    }

    /// Mark the currently selected replica with `deadline` (configurable short read timeout).
    ///
    /// Ignored when `!self.is_read_req` (client-go `onReadReqConfigurableTimeout` / `isReadReq`).
    pub(crate) fn on_read_timeout(&mut self) {
        if !self.is_read_req {
            return;
        }
        if let Some(idx) = self.current_idx {
            self.replicas[idx].flags.deadline = true;
        }
    }

    /// Record a `ServerIsBusy` response for the currently selected replica.
    ///
    /// When the cached leader answers with `estimated_wait_ms == 0`, advances the
    /// consecutive-busy counter so the next [`Self::begin_round`] can fire the
    /// one-shot follower probe.
    pub(crate) fn on_server_is_busy(&mut self, estimated_wait_ms: u32) {
        let Some(idx) = self.current_idx else {
            return;
        };
        let (peer_id, is_leader) = {
            let replica = &mut self.replicas[idx];
            replica.flags.server_is_busy = true;
            (replica.peer.id, replica.is_leader)
        };
        if is_leader {
            self.record_leader_busy(peer_id, estimated_wait_ms);
        }
    }

    /// Record a leader `ServerIsBusy` response for `peer_id`.
    pub(crate) fn record_leader_busy(&mut self, peer_id: u64, estimated_wait_ms: u32) {
        if estimated_wait_ms != 0 || self.follower_probe_done {
            return;
        }
        if self.busy_leader_peer_id != Some(peer_id) {
            self.busy_leader_peer_id = Some(peer_id);
            self.busy_count = 0;
        }
        self.busy_count = self.busy_count.saturating_add(1);
    }
}

impl fmt::Display for ReplicaSelector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ReplicaSelector{{region_id: {}, epoch: {:?}, is_read_req: {}, followers_only_round: {}, busy_count: {}, replicas: [",
            self.region.id(),
            self.region
                .region
                .region_epoch
                .as_ref()
                .map(|epoch| (epoch.conf_ver, epoch.version)),
            self.is_read_req,
            self.followers_only_round,
            self.busy_count,
        )?;
        for (idx, replica) in self.replicas.iter().enumerate() {
            if idx > 0 {
                f.write_str(", ")?;
            }
            write!(
                f,
                "{{peer: {}, store: {}, leader: {}, attempts: {}, attempted_in_round: {}, flags: (not_leader={}, deadline={}, server_is_busy={})}}",
                replica.peer.id,
                replica.peer.store_id,
                replica.is_leader,
                replica.attempts,
                replica.attempted_in_round,
                replica.flags.not_leader,
                replica.flags.deadline,
                replica.flags.server_is_busy,
            )?;
        }
        f.write_str("]}")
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
        let mut selector = ReplicaSelector::new(region, true);

        assert!(!selector.begin_round());
        let selected = drain_round(&mut selector, |_| Liveness::Reachable);
        assert_eq!(
            selected
                .iter()
                .map(|s| (s.peer.store_id, s.is_fallback, s.replica_read))
                .collect::<Vec<_>>(),
            vec![(41, false, false), (44, true, false), (45, true, false)]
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
        let mut selector = ReplicaSelector::new(region, true);

        let selected = drain_round(&mut selector, |_| Liveness::Reachable);
        assert_eq!(
            selected
                .iter()
                .map(|s| (s.peer.store_id, s.is_fallback, s.replica_read))
                .collect::<Vec<_>>(),
            vec![(41, false, false), (44, true, false)]
        );
    }

    #[test]
    fn handles_empty_peers_with_leader_and_missing_leader() {
        // Leader present, peers empty (common in mock fixtures).
        let leader = peer(1, 41);
        let mut selector = ReplicaSelector::new(region_with_peers(vec![], Some(leader)), true);
        let selected = drain_round(&mut selector, |_| Liveness::Reachable);
        assert_eq!(
            selected
                .iter()
                .map(|s| (s.peer.store_id, s.is_fallback))
                .collect::<Vec<_>>(),
            vec![(41, false)]
        );

        // No cached leader: every voter is a fallback target.
        let mut selector = ReplicaSelector::new(
            region_with_peers(vec![peer(1, 41), peer(2, 44)], None),
            true,
        );
        let selected = drain_round(&mut selector, |_| Liveness::Reachable);
        assert_eq!(
            selected
                .iter()
                .map(|s| (s.peer.store_id, s.is_fallback))
                .collect::<Vec<_>>(),
            vec![(41, true), (44, true)]
        );

        // No leader and no voters: exhausted immediately.
        let mut selector = ReplicaSelector::new(region_with_peers(vec![], None), true);
        assert!(selector.next(|_| Liveness::Reachable).is_none());
    }

    #[test]
    fn store_liveness_skips_unreachable_and_defers_unknown_leader() {
        let p41 = peer(1, 41);
        let p44 = peer(2, 44);
        let p45 = peer(3, 45);
        let p46 = peer(4, 46);
        let region = region_with_peers(vec![p41.clone(), p44, p45, p46], Some(p41));
        let mut selector = ReplicaSelector::new(region, true);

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
        let mut selector = ReplicaSelector::new(region, true);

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
            probed.push((
                target.peer.store_id,
                target.is_fallback,
                target.replica_read,
            ));
            selector.on_not_leader();
        }
        assert_eq!(probed, vec![(44, true, false), (45, true, false)]);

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
    fn flags_attempts_and_reloaded_region_reset() {
        let p41 = peer(1, 41);
        let p44 = peer(2, 44);
        let region = region_with_peers(vec![p41.clone(), p44], Some(p41));
        let mut selector = ReplicaSelector::new(region.clone(), true);

        assert!(!selector.begin_round());
        let first = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!((first.peer.store_id, first.replica_read), (41, false));
        selector.on_read_timeout();
        let second = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!((second.peer.store_id, second.replica_read), (44, true));
        selector.on_not_leader();
        assert!(selector.next(|_| Liveness::Reachable).is_none());

        assert_eq!(selector.replicas[0].attempts, 1);
        assert!(selector.replicas[0].flags.deadline);
        assert!(!selector.replicas[0].flags.not_leader);
        assert_eq!(selector.replicas[1].attempts, 1);
        assert!(selector.replicas[1].flags.not_leader);
        assert!(!selector.replicas[1].flags.deadline);

        // Clearing deadline after follower exhaustion restores leader selection in the next round.
        selector.clear_deadline_for_retry();
        assert!(!selector.begin_round());
        let third = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!((third.peer.store_id, third.replica_read), (41, false));
        selector.on_server_is_busy(0);
        assert_eq!(selector.replicas[0].attempts, 2);
        assert!(selector.replicas[0].flags.server_is_busy);

        // Recreating the selector on a reloaded region resets all per-request state.
        let fresh = ReplicaSelector::new(region, true);
        assert_eq!(fresh.busy_count, 0);
        assert!(!fresh.follower_probe_done);
        assert!(fresh.replicas.iter().all(|r| r.attempts == 0
            && !r.attempted_in_round
            && r.flags == ReplicaFlags::default()));
        assert!(!fresh.to_string().is_empty());
    }

    #[test]
    fn short_read_timeout_failover_walks_followers_and_recovers_to_leader() {
        let p41 = peer(1, 41);
        let p44 = peer(2, 44);
        let p45 = peer(3, 45);
        let region = region_with_peers(vec![p41.clone(), p44, p45], Some(p41));
        let mut selector = ReplicaSelector::new(region, true);

        assert!(!selector.begin_round());
        let leader = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!(
            (
                leader.peer.store_id,
                leader.is_fallback,
                leader.replica_read
            ),
            (41, false, false)
        );
        selector.on_read_timeout();
        assert!(selector.leader_has_deadline());
        assert!(selector.has_deadline_error());

        // First follower gets replica_read = true.
        let f1 = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!(
            (f1.peer.store_id, f1.is_fallback, f1.replica_read),
            (44, true, true)
        );

        // Same-region retries across rounds (e.g. ReadIndexNotReady) advance to the remaining
        // untried followers instead of repeating f1 or falling back prematurely to leader.
        assert!(!selector.begin_round());
        let f2 = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!(
            (f2.peer.store_id, f2.is_fallback, f2.replica_read),
            (45, true, true)
        );
        assert!(selector.next(|_| Liveness::Reachable).is_none());

        // Once all followers are exhausted, clearing deadline restores the leader with replica_read = false.
        selector.clear_deadline_for_retry();
        assert!(!selector.has_deadline_error());
        assert!(!selector.begin_round());
        let restored = drain_round(&mut selector, |_| Liveness::Reachable);
        assert_eq!(
            restored
                .iter()
                .map(|s| (s.peer.store_id, s.is_fallback, s.replica_read))
                .collect::<Vec<_>>(),
            vec![(41, false, false), (44, true, false), (45, true, false)]
        );
    }

    #[test]
    fn short_read_timeout_on_single_replica_falls_back_to_leader_on_clear() {
        let p41 = peer(1, 41);
        let region = region_with_peers(vec![p41.clone()], Some(p41));
        let mut selector = ReplicaSelector::new(region, true);

        assert!(!selector.begin_round());
        let leader = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!((leader.peer.store_id, leader.replica_read), (41, false));
        selector.on_read_timeout();
        assert!(selector.next(|_| Liveness::Reachable).is_none());
        assert!(selector.has_deadline_error());

        selector.clear_deadline_for_retry();
        assert!(!selector.begin_round());
        let retried = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!((retried.peer.store_id, retried.replica_read), (41, false));
    }

    #[test]
    fn non_read_req_never_sets_replica_read_after_timeout() {
        let p41 = peer(1, 41);
        let p44 = peer(2, 44);
        let p45 = peer(3, 45);
        let region = region_with_peers(vec![p41.clone(), p44, p45], Some(p41));
        let mut selector = ReplicaSelector::new(region, false);

        assert!(!selector.begin_round());
        let leader = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!((leader.peer.store_id, leader.replica_read), (41, false));
        selector.on_read_timeout();
        assert!(!selector.has_deadline_error());
        assert!(!selector.leader_has_deadline());

        let rest = drain_round(&mut selector, |_| Liveness::Reachable);
        assert_eq!(
            rest.iter()
                .map(|s| (s.peer.store_id, s.is_fallback, s.replica_read))
                .collect::<Vec<_>>(),
            vec![(44, true, false), (45, true, false)]
        );
    }

    #[test]
    fn cold_region_fallback_keeps_replica_read_false() {
        let p41 = peer(1, 41);
        let p44 = peer(2, 44);
        let p45 = peer(3, 45);
        let region = region_with_peers(vec![p41.clone(), p44, p45], Some(p41));
        let mut selector = ReplicaSelector::new(region, true);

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
                .map(|s| (s.peer.store_id, s.is_fallback, s.replica_read))
                .collect::<Vec<_>>(),
            vec![(44, true, false), (45, true, false)]
        );
    }
}
