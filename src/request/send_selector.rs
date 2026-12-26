// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Which replica the next attempt of a region request goes to: client-go's `replicaSelector`
//! (`internal/locate/replica_selector.go`), used by [`RegionRequestSender`].
//!
//! One selector lives as long as one `send`. It has no rounds: each attempt asks for the next
//! replica, given what the earlier attempts met. (`super::replica::ReplicaSelector` is the
//! round-based one of the generic request plans, which want the leader.)
//!
//! Not ported, because nothing uses them yet: forwarding through a proxy store
//! (`enableForwarding`), the load-based choice (`busyThreshold`), learner reads and the
//! `leaderOnly` option.
//!
//! Different from client-go: a store that failed is remembered as stale and slow in this
//! selector only. client-go also bumps the store's epoch and its slow score, which other requests
//! see; here other requests see the store's liveness ([`StoreLiveness`](crate::store::StoreLiveness)).
//!
//! [`RegionRequestSender`]: super::region_request::RegionRequestSender

use std::time::Duration;

use rand::Rng;

use super::region_request::RequestState;
use super::replica::is_labels_match;
use super::replica::ReplicaReadType;
use super::replica::MAX_REPLICA_ATTEMPT;
use super::replica::MAX_REPLICA_ATTEMPT_TIME;
use crate::metrics;
use crate::metrics::BackoffType;
use crate::proto::metapb;
use crate::region::RegionWithLeader;
use crate::region::StoreId;
use crate::store::Liveness;
use crate::Error;

// The bits of client-go's `storeSelectionScore`, lowest first.
const NOT_ATTEMPTED: u8 = 1 << 0;
const NORMAL_PEER: u8 = 1 << 1;
const PREFER_LEADER: u8 = 1 << 2;
const LABEL_MATCHES: u8 = 1 << 3;
const NOT_SLOW: u8 = 1 << 4;

// go: client-go locate.replica L2
// go: client-go locate.replica.addFlag L3
// go: client-go locate.replica.deleteFlag L3
// go: client-go locate.replica.hasFlag L3
#[derive(Debug)]
struct Replica {
    peer: metapb::Peer,
    attempts: u32,
    attempted_time: Duration,
    /// The attempt ended at the read's own, short timeout.
    deadline: bool,
    data_is_not_ready: bool,
    not_leader: bool,
    /// client-go `isEpochStale`: the store failed and was not reachable afterwards.
    epoch_stale: bool,
    /// client-go `healthStatus.IsSlow`.
    slow: bool,
    /// The labels of the store, once [`SendSelector::set_store_labels`] gave them.
    labels: Vec<metapb::StoreLabel>,
}

impl Replica {
    // go: client-go locate.replica.isExhausted L1
    fn is_exhausted(&self, max_attempt: u32, max_time: Duration) -> bool {
        self.attempts >= max_attempt || (!max_time.is_zero() && self.attempted_time >= max_time)
    }

    // go: client-go locate.replica.onUpdateLeader L1
    fn on_update_leader(&mut self) {
        if self.is_exhausted(MAX_REPLICA_ATTEMPT, MAX_REPLICA_ATTEMPT_TIME) {
            // Give the replica one more chance and because each follower is tried only once,
            // it won't result in infinite retry.
            self.attempts = MAX_REPLICA_ATTEMPT - 1;
            self.attempted_time = Duration::ZERO;
        }
        self.not_leader = false;
    }

    // go: client-go locate.isLeaderCandidate L1
    fn is_leader_candidate(&self, liveness: Liveness) -> bool {
        // A dead leader of a hibernated region is only replaced once a follower gets a request, so
        // an unreachable leader is not worth an attempt.
        liveness == Liveness::Reachable
            && !self.is_exhausted(MAX_REPLICA_ATTEMPT, MAX_REPLICA_ATTEMPT_TIME)
            && !self.deadline
            && !self.not_leader
            && !self.epoch_stale
    }
}

/// What a `NotLeader` with the name of the leader leads to.
#[derive(Debug, PartialEq)]
pub(super) enum LeaderHint {
    /// The named peer is a replica on a reachable store: the cache must follow.
    Accepted,
    /// Its store is not known to be reachable; the hint is ignored.
    Ignored,
    /// The region has no such peer: the cached region is out of date.
    UnknownPeer,
}

// go: client-go locate.replicaSelector L2
// go: client-go locate.baseReplicaSelector.String L3
// go: client-go locate.replicaSelector.String L3
#[derive(Debug)]
pub(super) struct SendSelector {
    region: RegionWithLeader,
    replicas: Vec<Replica>,
    /// client-go `workTiKVIdx`: 0 if the leader is not known.
    leader: usize,
    /// client-go `replicaSelector.replicaReadType`, which becomes `Leader` when an error says
    /// that the leader is needed.
    kind: ReplicaReadType,
    /// client-go `Request.ReplicaReadType`.
    request_kind: ReplicaReadType,
    match_labels: Vec<metapb::StoreLabel>,
    is_stale_read: bool,
    is_read_req: bool,
    target: Option<usize>,
    attempts: u32,
    /// Whether the store labels are there, and the replicas on TiFlash are gone.
    labels_loaded: bool,
    /// The region was dropped from the cache, but this request still goes to the leader once.
    region_invalidated_for_retry: bool,
    /// Waits put off while other replicas are tried, by store.
    pending_backoffs: Vec<(StoreId, BackoffType, Error)>,
    /// `Context.replica_read` and `Context.stale_read` of the next attempt. As in client-go, a
    /// choice that says nothing about them leaves them as the last one set them.
    pub(super) replica_read: bool,
    pub(super) stale_read: bool,
}

impl SendSelector {
    // go: client-go locate.newReplicaSelector L2
    // go: client-go locate.buildTiKVReplicas L2
    pub(super) fn new(
        region: RegionWithLeader,
        request: &RequestState,
        match_labels: &[metapb::StoreLabel],
        is_read_req: bool,
    ) -> Self {
        let leader_id = region.leader.as_ref().map(|l| l.id);
        let peers = &region.region.peers;
        let mut replicas = Vec::with_capacity(peers.len());
        replicas.extend(
            peers
                .iter()
                .filter(|p| !p.is_witness || Some(p.id) == leader_id)
                .map(|p| Replica::new(p.clone())),
        );
        if let Some(l) = &region.leader {
            if !replicas.iter().any(|r| r.peer.id == l.id) {
                replicas.push(Replica::new(l.clone()));
            }
        }
        let mut selector = SendSelector {
            leader: 0,
            replicas,
            kind: request.kind,
            request_kind: request.kind,
            match_labels: match_labels.to_vec(),
            is_stale_read: request.stale_read,
            is_read_req,
            target: None,
            attempts: 0,
            labels_loaded: false,
            region_invalidated_for_retry: false,
            pending_backoffs: Vec::new(),
            replica_read: request.replica_read,
            stale_read: request.stale_read,
            region,
        };
        selector.leader = selector.cached_leader();
        selector
    }

    /// client-go's selector changes these fields of the request itself.
    pub(super) fn save_to(&self, request: &mut RequestState) {
        request.kind = self.request_kind;
        request.replica_read = self.replica_read;
        request.stale_read = self.stale_read;
    }

    pub(super) fn region(&self) -> &RegionWithLeader {
        &self.region
    }

    fn cached_leader(&self) -> usize {
        let leader_id = self.region.leader.as_ref().map(|l| l.id);
        let position = self
            .replicas
            .iter()
            .position(|r| Some(r.peer.id) == leader_id);
        position.unwrap_or(0)
    }

    /// Takes over the leader of the region as it is in the cache now, which another request may
    /// have changed. (client-go shares one region object between the cache and its selectors.)
    pub(super) fn refresh_region(&mut self, region: RegionWithLeader) {
        self.region = region;
        self.leader = self.cached_leader();
    }

    // go: client-go locate.replicaSelector.replicaType L1
    pub(super) fn target_is_leader(&self) -> bool {
        self.target == Some(self.leader)
    }

    /// Whether the next choice may use a region that is no longer in the cache; asks once.
    pub(super) fn take_invalidated_for_retry(&mut self) -> bool {
        std::mem::take(&mut self.region_invalidated_for_retry)
    }

    /// The stores whose labels the next choice needs, if it needs any: those of all replicas to
    /// match labels, those of learners to tell TiFlash from TiKV.
    pub(super) fn stores_to_label(
        &mut self,
        liveness: impl Fn(StoreId) -> Liveness,
    ) -> Vec<StoreId> {
        if self.labels_loaded
            || self.replicas.is_empty()
            || (self.kind == ReplicaReadType::Leader && self.leader_candidate(&liveness).is_some())
        {
            return Vec::new();
        }
        self.labels_loaded = true;
        let match_labels = !self.match_labels.is_empty();
        self.replicas
            .iter()
            .filter(|r| match_labels || r.is_learner())
            .map(|r| r.peer.store_id)
            .collect()
    }

    /// Takes the labels of the stores named by [`Self::stores_to_label`] (`None`: not known), and
    /// drops the replicas on TiFlash: client-go keeps only those of `accessIndex[tiKVOnly]`.
    pub(super) fn set_store_labels(
        &mut self,
        mut labels: impl FnMut(StoreId) -> Option<Vec<metapb::StoreLabel>>,
    ) {
        self.replicas.retain_mut(|r| {
            let labels = labels(r.peer.store_id);
            // A learner on an unknown store may be on TiFlash, where the request must not go.
            let keep = !r.is_learner()
                || labels.as_ref().is_some_and(|labels| {
                    !labels
                        .iter()
                        .any(|l| l.key == "engine" && l.value.starts_with("tiflash"))
                });
            r.labels = labels.unwrap_or_default();
            keep
        });
        self.leader = self.cached_leader();
    }

    fn leader_candidate(&self, liveness: &impl Fn(StoreId) -> Liveness) -> Option<usize> {
        // go: client-go locate.ReplicaSelectLeaderStrategy.next L1
        let leader = self.replicas.get(self.leader)?;
        leader
            .is_leader_candidate(liveness(leader.peer.store_id))
            .then_some(self.leader)
    }

    // go: client-go locate.replicaSelector.next L2
    // go: client-go locate.baseReplicaSelector.buildRPCContext L2
    /// Chooses the replica of the next attempt and its read flags, and counts the attempt.
    /// `None`: no replica is left.
    pub(super) fn next(&mut self, liveness: impl Fn(StoreId) -> Liveness) -> Option<&metapb::Peer> {
        self.attempts += 1;
        self.target = match self.kind {
            ReplicaReadType::Leader => self.next_for_leader(&liveness),
            _ => self.next_for_mixed(&liveness),
        };
        let Some(i) = self.target else {
            metrics::replica_selector_failure("exhausted");
            return None;
        };
        self.replicas[i].attempts += 1;
        Some(&self.replicas[i].peer)
    }

    // go: client-go locate.replicaSelector.nextForReplicaReadLeader L2
    fn next_for_leader(&mut self, liveness: &impl Fn(StoreId) -> Liveness) -> Option<usize> {
        if let Some(leader) = self.leader_candidate(liveness) {
            return Some(leader);
        }
        let target = self.best_replica(liveness, false, false, &[]);
        if target.is_some() && self.is_read_req && self.replicas[self.leader].deadline {
            self.replica_read = true;
            self.stale_read = false;
        }
        target
    }

    // go: client-go locate.replicaSelector.nextForReplicaReadMixed L2
    fn next_for_mixed(&mut self, liveness: &impl Fn(StoreId) -> Liveness) -> Option<usize> {
        if self.is_stale_read && self.attempts == 2 {
            // For stale read second retry, try leader by leader read, unless the leader was the
            // first target.
            if let Some(leader) = self.leader_candidate(liveness) {
                if self.replicas[leader].attempts == 0 {
                    self.stale_read = false;
                    self.replica_read = false;
                    return Some(leader);
                }
            }
        }
        let prefer_leader = self.request_kind == ReplicaReadType::PreferLeader;
        let try_leader = prefer_leader || self.request_kind == ReplicaReadType::Mixed;
        let target = self.best_replica(liveness, try_leader, prefer_leader, &self.match_labels)?;
        let is_leader = target == self.leader;
        if self.is_stale_read && self.attempts == 1 {
            // A follower whose labels do not match is read as a replica, for compatibility with
            // old versions.
            self.stale_read =
                is_leader || is_labels_match(&self.replicas[target].labels, &self.match_labels);
            self.replica_read = !self.stale_read;
        } else {
            self.stale_read = false;
            self.replica_read = self.is_read_req && !is_leader;
        }
        Some(target)
    }

    // go: client-go locate.ReplicaSelectMixedStrategy.next L2
    // go: client-go locate.Region.FollowerStorePeer L2
    // go: client-go locate.regionStore.follower L2
    /// One of the replicas with the highest score, at random.
    fn best_replica(
        &self,
        liveness: &impl Fn(StoreId) -> Liveness,
        try_leader: bool,
        prefer_leader: bool,
        labels: &[metapb::StoreLabel],
    ) -> Option<usize> {
        let mut best = Vec::with_capacity(self.replicas.len());
        let mut best_score = 0;
        for (i, r) in self.replicas.iter().enumerate() {
            let is_leader = i == self.leader;
            // go: client-go locate.ReplicaSelectMixedStrategy.isCandidate L2
            // A replica that had no data for a stale read is read once more as a replica; the
            // leader never lacks data.
            let max_attempt = if r.data_is_not_ready && !is_leader {
                2
            } else {
                1
            };
            if r.epoch_stale
                || liveness(r.peer.store_id) == Liveness::Unreachable
                || r.is_exhausted(max_attempt, Duration::ZERO)
                || (prefer_leader && r.slow && !is_leader)
            {
                continue;
            }
            // go: client-go locate.ReplicaSelectMixedStrategy.calculateScore L1
            let mut score = 0;
            if is_labels_match(&r.labels, labels) {
                score |= LABEL_MATCHES;
            }
            if !is_leader {
                score |= NORMAL_PEER;
            } else if prefer_leader {
                score |= if r.slow { NORMAL_PEER } else { PREFER_LEADER };
            } else if try_leader {
                // With labels to match, the leader wins among replicas that match alike.
                score |= if labels.is_empty() {
                    NORMAL_PEER
                } else {
                    PREFER_LEADER
                };
            }
            if !r.slow {
                score |= NOT_SLOW;
            }
            if r.attempts == 0 {
                score |= NOT_ATTEMPTED;
            }
            if best.is_empty() || score > best_score {
                best_score = score;
                best.clear();
                best.push(i);
            } else if score == best_score {
                best.push(i);
            }
        }
        match best.len() {
            0 => None,
            1 => Some(best[0]),
            n => Some(best[rand::thread_rng().gen_range(0..n)]),
        }
    }

    // go: client-go locate.hasDeadlineExceededError L1
    pub(super) fn has_deadline(&self) -> bool {
        self.replicas.iter().any(|r| r.deadline)
    }

    fn target_mut(&mut self) -> Option<&mut Replica> {
        self.target.map(|i| &mut self.replicas[i])
    }

    // go: client-go locate.recordAttemptedTime L2
    pub(super) fn record_attempted_time(&mut self, elapsed: Duration) {
        if let Some(r) = self.target_mut() {
            r.attempted_time += elapsed;
        }
    }

    // go: client-go locate.replicaSelector.onReadReqConfigurableTimeout L2
    pub(super) fn on_read_timeout(&mut self) {
        if let Some(r) = self.target_mut() {
            r.deadline = true;
        }
    }

    // go: client-go locate.replicaSelector.onDataIsNotReady L1
    pub(super) fn on_data_is_not_ready(&mut self) {
        if let Some(r) = self.target_mut() {
            r.data_is_not_ready = true;
        }
    }

    // go: client-go locate.baseReplicaSelector.invalidateReplicaStore L2
    pub(super) fn on_store_not_reachable(&mut self) {
        if let Some(r) = self.target_mut() {
            r.epoch_stale = true;
            r.slow = true;
        }
    }

    pub(super) fn on_not_leader(&mut self) {
        if let Some(r) = self.target_mut() {
            r.not_leader = true;
        }
    }

    // go: client-go locate.baseReplicaSelector.updateLeader L2
    // go: client-go locate.replicaSelector.onNotLeader L2
    /// The target said that `leader` is the leader.
    pub(super) fn on_leader_hint(
        &mut self,
        leader: &metapb::Peer,
        liveness: impl Fn(StoreId) -> Liveness,
    ) -> LeaderHint {
        let position = self
            .replicas
            .iter()
            .position(|r| r.peer.id == leader.id && r.peer.store_id == leader.store_id);
        let Some(i) = position else {
            return LeaderHint::UnknownPeer;
        };
        let state = liveness(leader.store_id);
        if state != Liveness::Reachable {
            return LeaderHint::Ignored;
        }
        self.replicas[i].on_update_leader();
        self.leader = i;
        if self.replicas[i].is_leader_candidate(state) {
            self.kind = ReplicaReadType::Leader;
        }
        LeaderHint::Accepted
    }

    // go: client-go locate.replicaSelector.onFlashbackInProgress L2
    /// Whether to try again at the leader: a replica read failed, not the leader's.
    pub(super) fn on_flashback_in_progress(&mut self) -> bool {
        let retry = self.replica_read && self.target.is_some() && !self.target_is_leader();
        if retry {
            self.read_from_leader();
        }
        retry
    }

    // go: client-go locate.replicaSelector.onRegionNotFound L2
    /// Whether to try again at the leader, which was not asked yet. The region leaves the cache in
    /// any case: a split region may not have reached a slow replica, and other requests must not
    /// go there.
    pub(super) fn on_region_not_found(&mut self) -> bool {
        let retry = self.replicas[self.leader].attempts == 0;
        if retry {
            self.read_from_leader();
            self.region_invalidated_for_retry = true;
        }
        retry
    }

    // go: client-go tikvrpc.Request.SetReplicaReadType L2
    fn read_from_leader(&mut self) {
        self.kind = ReplicaReadType::Leader;
        self.request_kind = ReplicaReadType::Leader;
        self.replica_read = false;
    }

    // go: client-go locate.replicaSelector.onServerIsBusy L2
    pub(super) fn on_server_is_busy(&mut self, estimated_wait_ms: u32) {
        if estimated_wait_ms == 0 {
            if let Some(r) = self.target_mut() {
                r.slow = true;
            }
        }
    }

    // go: client-go locate.replicaSelector.canFastRetry L2
    /// Whether another replica is tried before the wait.
    pub(super) fn can_fast_retry(&self, liveness: impl Fn(StoreId) -> Liveness) -> bool {
        self.kind != ReplicaReadType::Leader || self.leader_candidate(&liveness).is_none()
    }

    // go: client-go locate.baseReplicaSelector.addPendingBackoff L1
    pub(super) fn add_pending_backoff(&mut self, store: StoreId, kind: BackoffType, error: Error) {
        self.pending_backoffs.retain(|(s, ..)| *s != store);
        self.pending_backoffs.push((store, kind, error));
    }

    // go: client-go locate.baseReplicaSelector.backoffOnRetry L2
    /// The wait put off for `store`, due now that it is tried again.
    pub(super) fn take_pending_backoff(&mut self, store: StoreId) -> Option<(BackoffType, Error)> {
        let i = self.pending_backoffs.iter().position(|p| p.0 == store)?;
        let (_, kind, error) = self.pending_backoffs.swap_remove(i);
        Some((kind, error))
    }

    // go: client-go locate.baseReplicaSelector.backoffOnNoCandidate L2
    /// The longest of the waits put off, due now that no replica is left. All of them are waits
    /// for a busy server, so any one is the longest.
    pub(super) fn take_any_pending_backoff(&mut self) -> Option<(BackoffType, Error)> {
        let (_, kind, error) = self.pending_backoffs.pop()?;
        Some((kind, error))
    }
}

impl Replica {
    fn new(peer: metapb::Peer) -> Self {
        Replica {
            peer,
            attempts: 0,
            attempted_time: Duration::ZERO,
            deadline: false,
            data_is_not_ready: false,
            not_leader: false,
            epoch_stale: false,
            slow: false,
            labels: Vec::new(),
        }
    }

    fn is_learner(&self) -> bool {
        self.peer.role == metapb::PeerRole::Learner as i32
    }
}

#[cfg(test)]
mod tests;
