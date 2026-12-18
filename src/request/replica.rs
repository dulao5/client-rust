// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Per-region replica selection for KV requests.
//!
//! Mirrors client-go's `replicaSelector` (`internal/locate/replica_selector.go`), supporting
//! [`ReplicaReadType::Leader`] (leader-first voter fallback with `replica_read = false`, plus
//! immediate follower failover with `replica_read = true` on short read timeout) as well as
//! [`ReplicaReadType::Follower`], [`ReplicaReadType::Mixed`], and [`ReplicaReadType::PreferLeader`]
//! with optional store-label matching (`ReplicaSelectMixedStrategy` / `calculateScore`).

use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt;
use std::time::Duration;

use rand::Rng;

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

// Score bit weights matching client-go `storeSelectionScore` (`replica_selector.go:356-361`).
const FLAG_NOT_ATTEMPTED: u8 = 1 << 0;
const FLAG_NORMAL_PEER: u8 = 1 << 1;
const FLAG_PREFER_LEADER: u8 = 1 << 2;
const FLAG_LABEL_MATCHES: u8 = 1 << 3;
const FLAG_NOT_SLOW: u8 = 1 << 4;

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

// go: client-go locate.replica.addFlag L2
// go: client-go locate.replica.hasFlag L2
/// Per-replica outcome flags accumulated over one region request.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ReplicaFlags {
    pub(crate) not_leader: bool,
    pub(crate) deadline: bool,
    pub(crate) server_is_busy: bool,
    pub(crate) data_is_not_ready: bool,
}

/// Per-peer state tracked by [`ReplicaSelector`] across retry rounds of a region request.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Replica {
    pub(crate) peer: metapb::Peer,
    pub(crate) is_leader: bool,
    pub(crate) attempts: u32,
    pub(crate) attempted_time: Duration,
    pub(crate) attempted_in_round: bool,
    pub(crate) flags: ReplicaFlags,
    pub(crate) labels: Vec<metapb::StoreLabel>,
}

impl Replica {
    fn new(peer: metapb::Peer, is_leader: bool) -> Self {
        Self {
            peer,
            is_leader,
            attempts: 0,
            attempted_time: Duration::ZERO,
            attempted_in_round: false,
            flags: ReplicaFlags::default(),
            labels: Vec::new(),
        }
    }
}

/// Target selected by [`ReplicaSelector::next`].
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SelectedReplica {
    pub(crate) peer: metapb::Peer,
    /// Whether this target is a non-leader voter rather than the cached leader.
    pub(crate) is_fallback: bool,
    /// Whether the request should set `Context.replica_read`.
    pub(crate) replica_read: bool,
    /// Whether the request should set `Context.stale_read` (only ever `true` for a selector
    /// built with [`ReplicaSelector::new_with_stale_read`]).
    pub(crate) stale_read: bool,
}

// go: client-go locate.buildTiKVReplicas L2
fn for_each_selectable_peer(region: &RegionWithLeader, visit: impl FnMut(&metapb::Peer, bool)) {
    for_each_peer(region, false, visit)
}

/// [`for_each_selectable_peer`], also visiting learner peers when `include_learners` (stale
/// reads: client-go `buildTiKVReplicas` keeps every TiKV peer but witnesses, and
/// `calculateScore` gives a learner the same `NormalPeer` score as a follower).
fn for_each_peer(
    region: &RegionWithLeader,
    include_learners: bool,
    mut visit: impl FnMut(&metapb::Peer, bool),
) {
    let leader_store_id = region.leader.as_ref().map(|leader| leader.store_id);
    let mut leader_visited = false;

    // A request to an unreachable cached leader cannot wake a cold Raft
    // group. Lazily try each data-bearing voter after the cached leader
    // before invalidating it and going back to PD. Learners and witnesses
    // cannot campaign and are not useful for cold-region recovery or RR-4
    // voter reads.
    for peer in &region.region.peers {
        if leader_store_id == Some(peer.store_id) {
            if !leader_visited {
                if let Some(leader) = &region.leader {
                    leader_visited = true;
                    visit(leader, true);
                }
            }
            continue;
        }
        if peer.is_witness || (!include_learners && peer.role == metapb::PeerRole::Learner as i32) {
            continue;
        }
        visit(peer, false);
    }

    // Some test doubles construct a RegionWithLeader with `leader: Some(..)` and an empty
    // `region.peers`; keep the leader selectable in that case too.
    if !leader_visited {
        if let Some(leader) = &region.leader {
            visit(leader, true);
        }
    }
}

fn build_replicas(region: &RegionWithLeader) -> (Vec<Replica>, Option<usize>) {
    build_replicas_with(region, false)
}

fn build_replicas_with(
    region: &RegionWithLeader,
    include_learners: bool,
) -> (Vec<Replica>, Option<usize>) {
    let mut replicas = Vec::with_capacity(region.region.peers.len() + 1);
    let mut leader_idx = None;
    for_each_peer(region, include_learners, |peer, is_leader| {
        if is_leader {
            leader_idx = Some(replicas.len());
        }
        replicas.push(Replica::new(peer.clone(), is_leader));
    });
    (replicas, leader_idx)
}

/// Selects target replicas across retry rounds of a single region request.
///
/// In [`ReplicaReadType::Leader`] mode, each round preserves the candidate order:
/// 1. The cached leader first if its store's liveness is [`Liveness::Reachable`]
///    (and it has not been marked `deadline` or `not_leader`, nor is the round a
///    `ServerIsBusy(0)` follower probe);
/// 2. Remaining data-bearing voters (excluding learners and witnesses) whose stores
///    are not [`Liveness::Unreachable`]: during short read-timeout failover
///    (`in_deadline_failover()`), eligible untried followers (without `not_leader`,
///    `deadline`, or `server_is_busy` flags) are chosen uniformly at random with
///    `replica_read = true` (matching client-go's `ReplicaSelectMixedStrategy` fallback in
///    `nextForReplicaReadLeader`); otherwise they are scanned deterministically in region
///    peer order with `replica_read = false`;
/// 3. The cached leader last if its store's liveness is [`Liveness::Unknown`] (and not
///    excluded by `deadline`, `not_leader`, or `followers_only_round`).
///
/// In [`ReplicaReadType::Follower`], [`ReplicaReadType::Mixed`], and
/// [`ReplicaReadType::PreferLeader`] modes, candidates are filtered and scored using
/// client-go's `ReplicaSelectMixedStrategy` / `calculateScore` (`NotSlow > LabelMatches >
/// PreferLeader > NormalPeer > NotAttempted`) with uniform random tie-breaking.
///
/// Intentional minor go-gaps: TiKV learner peers are excluded (and [`ReplicaReadType`] omits
/// `Learner` per the follower-read scope), and when all candidates exhaust a non-Leader round with
/// `ServerIsBusy`, callers back off `ServerBusy` once on the cached region and reset the round
/// instead of invalidating the region cache with `RegionMiss`.
#[derive(Clone, Debug)]
pub(crate) struct ReplicaSelector {
    region: RegionWithLeader,
    is_read_req: bool,
    replica_read: ReplicaRead,
    replicas: Vec<Replica>,
    /// Populated eagerly for follower-read modes and lazily in `Leader` mode only if fallback or
    /// error tracking is needed, keeping happy-path point gets free of `Vec<Replica>` allocations.
    replicas_initialized: bool,
    leader_idx: Option<usize>,
    current_idx: Option<usize>,
    fast_leader_attempts: u32,
    fast_leader_attempted_time: Duration,
    fast_leader_attempted_in_round: bool,
    fast_leader_selected: bool,
    busy_leader_peer_id: Option<u64>,
    busy_count: u8,
    follower_probe_done: bool,
    followers_only_round: bool,
    /// Stale-read state; `None` unless built with [`Self::new_with_stale_read`].
    stale: Option<StaleSelectState>,
}

/// The stale-read part of client-go's `replicaSelector`: `isStaleRead`, `attempts` (calls of
/// `next`), and the `req.StaleRead` flag the selector keeps rewriting on the request.
#[derive(Clone, Debug, Default)]
struct StaleSelectState {
    /// client-go `replicaSelector.attempts`.
    attempts: u32,
    /// client-go `req.StaleRead` after the last `next`: sticky across a switch to Leader mode
    /// (`nextForReplicaReadLeader` leaves it alone unless it falls back on a deadline).
    req_stale_read: bool,
    /// Requests sent with this selector (client-go `sendReqState.vars.sendTimes`), for the
    /// `stale_read_counter` hit/miss outcome.
    sent: u32,
    /// client-go `isStaleRead == false` on a request whose `ReplicaReadType` is still `Mixed`
    /// from `EnableStaleWithMixedReplicaRead`: a `Get` whose reused `req` had `StaleRead`
    /// cleared by an earlier selector ([`StaleSelect::Cleared`]).
    cleared: bool,
}

/// How [`ReplicaSelector::new_with_stale_read`] treats the request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StaleSelect {
    /// Not a stale read: [`ReplicaSelector::new_with_mode`].
    Off,
    /// After `EnableStaleWithMixedReplicaRead` (`isStaleRead`).
    Stale,
    /// A request that was a stale read but whose `req.StaleRead` an earlier selector cleared,
    /// so `ReplicaReadType = Mixed` with `isStaleRead = false` (client-go reuses the `Get`
    /// request across `SendReqCtx` calls, txnsnapshot/snapshot.go:832-860).
    Cleared,
}

impl ReplicaSelector {
    const LEADER_BUSY_PROBE_THRESHOLD: u8 = 2;

    /// Build a selector for `region` in [`ReplicaReadType::Leader`] mode.
    #[cfg(test)]
    pub(crate) fn new(region: RegionWithLeader, is_read_req: bool) -> Self {
        Self::new_with_mode(region, is_read_req, ReplicaRead::leader())
    }

    // go: client-go locate.newReplicaSelector L2
    /// Build a selector for `region` with `replica_read` policy.
    ///
    /// Defense-in-depth: non-read requests (`!is_read_req`) always force [`ReplicaRead::leader()`].
    pub(crate) fn new_with_mode(
        region: RegionWithLeader,
        is_read_req: bool,
        replica_read: ReplicaRead,
    ) -> Self {
        let replica_read = if is_read_req {
            replica_read
        } else {
            ReplicaRead::leader()
        };
        let (replicas, leader_idx, replicas_initialized) =
            if replica_read.kind != ReplicaReadType::Leader {
                let (replicas, leader_idx) = build_replicas(&region);
                (replicas, leader_idx, true)
            } else {
                (Vec::new(), None, false)
            };

        Self {
            region,
            is_read_req,
            replica_read,
            replicas,
            replicas_initialized,
            leader_idx,
            current_idx: None,
            fast_leader_attempts: 0,
            fast_leader_attempted_time: Duration::ZERO,
            fast_leader_attempted_in_round: false,
            fast_leader_selected: false,
            busy_leader_peer_id: None,
            busy_count: 0,
            follower_probe_done: false,
            followers_only_round: false,
            stale: None,
        }
    }

    // go: client-go tikvrpc.Request.EnableStaleWithMixedReplicaRead L2
    // go: client-go locate.newReplicaSelector L2
    /// Build a selector for a read that may be sent as a stale read.
    ///
    /// Without `stale_read` (or for a non-read request) this is exactly
    /// [`Self::new_with_mode`]. With it, the selector works as client-go's `replicaSelector`
    /// for a request after `EnableStaleWithMixedReplicaRead` (`tikvrpc/tikvrpc.go:335-339`):
    /// `Mixed` mode over every peer but witnesses, learners included, keeping the
    /// `match_labels` of `replica_read` (client-go `WithMatchLabels`); see [`Self::next`] for
    /// how each attempt sets `stale_read` and `replica_read`.
    ///
    /// With [`StaleSelect::Cleared`] it is the same `Mixed` selector over every peer, but no
    /// attempt is a stale read and there is no second-attempt leader step (client-go
    /// `nextForReplicaReadMixed` with `isStaleRead == false`).
    pub(crate) fn new_with_stale_read(
        region: RegionWithLeader,
        is_read_req: bool,
        replica_read: ReplicaRead,
        mode: StaleSelect,
    ) -> Self {
        if mode == StaleSelect::Off || !is_read_req {
            return Self::new_with_mode(region, is_read_req, replica_read);
        }
        let mixed = ReplicaRead::mixed().with_match_labels(replica_read.match_labels);
        let mut selector = Self::new_with_mode(region, true, mixed);
        let (replicas, leader_idx) = build_replicas_with(&selector.region, true);
        selector.replicas = replicas;
        selector.leader_idx = leader_idx;
        selector.stale = Some(StaleSelectState {
            cleared: mode == StaleSelect::Cleared,
            ..Default::default()
        });
        selector
    }

    /// Whether this selector was built for a stale read (client-go `replicaSelector.isStaleRead`).
    #[cfg(test)]
    pub(crate) fn is_stale_read(&self) -> bool {
        self.stale.as_ref().is_some_and(|s| !s.cleared)
    }

    /// Whether this selector was built by [`Self::new_with_stale_read`] in a stale mode
    /// ([`StaleSelect::Stale`] or [`StaleSelect::Cleared`]).
    pub(crate) fn has_stale_state(&self) -> bool {
        self.stale.is_some()
    }

    // go: client-go tikvrpc.Request.DisableStaleReadMeetLock L2
    // go: client-go locate.newReplicaSelector L2
    /// A stale read met a lock and was re-sent to `lock_peer` with `replica_read` (the
    /// leader for a `Get`): from now on this selector is the one client-go's next `SendReqCtx`
    /// builds for that request (`isStaleRead == false`, `ReplicaReadType` = `replica_read`),
    /// with `lock_peer` already attempted once, as that `SendReqCtx` sent the retry.
    pub(crate) fn leave_stale_after_lock(
        &mut self,
        replica_read: ReplicaRead,
        lock_peer: Option<&metapb::Peer>,
    ) {
        // Dropping the old selector counts its stale-read hit or miss, as the old `SendReqCtx`
        // returned the lock with `req.StaleRead` still set (region_request.go:1415-1421).
        let labels: HashMap<StoreId, Vec<metapb::StoreLabel>> = self
            .replicas
            .iter()
            .map(|r| (r.peer.store_id, r.labels.clone()))
            .collect();
        *self = Self::new_with_mode(self.region.clone(), self.is_read_req, replica_read);
        self.ensure_replicas();
        // Keep the store labels loaded for the old selector (`load_selector_store_labels`).
        for replica in &mut self.replicas {
            if let Some(labels) = labels.get(&replica.peer.store_id) {
                replica.labels = labels.clone();
            }
        }
        if let Some(peer) = lock_peer {
            if let Some(idx) = self
                .replicas
                .iter()
                .position(|r| r.peer.id == peer.id && r.peer.store_id == peer.store_id)
            {
                let replica = &mut self.replicas[idx];
                replica.attempts = 1;
                replica.attempted_in_round = true;
                self.current_idx = Some(idx);
            }
        }
    }

    /// The replica of the last selection (`current_idx`), as sent without a stale read.
    pub(crate) fn current_selected(&self) -> Option<SelectedReplica> {
        let replica = &self.replicas[self.current_idx?];
        Some(SelectedReplica {
            peer: replica.peer.clone(),
            is_fallback: !replica.is_leader,
            replica_read: self.is_read_req && !replica.is_leader,
            stale_read: false,
        })
    }

    /// Rebuild this selector for `region` (a reloaded region with a new leader) with policy
    /// `replica_read`, as [`Self::new_with_stale_read`] would, but keeping the stale-read
    /// progress. client-go keeps one selector per `SendReqCtx` (`region_request.go:833-838`),
    /// so the stale-read attempt count and `req.StaleRead` carry over rather than starting a
    /// new stale read. Without stale state this is exactly [`Self::new_with_mode`].
    pub(crate) fn rebuild_for_region(
        &mut self,
        region: RegionWithLeader,
        replica_read: ReplicaRead,
    ) {
        let stale = self.stale.take();
        let mode = match &stale {
            None => StaleSelect::Off,
            Some(state) if state.cleared => StaleSelect::Cleared,
            Some(_) => StaleSelect::Stale,
        };
        let mut fresh = Self::new_with_stale_read(region, self.is_read_req, replica_read, mode);
        if stale.is_some() {
            fresh.stale = stale;
        }
        *self = fresh;
    }

    fn ensure_replicas(&mut self) {
        if self.replicas_initialized {
            return;
        }
        let (mut replicas, leader_idx) = build_replicas(&self.region);
        if self.fast_leader_attempts > 0 || self.fast_leader_attempted_in_round {
            if let Some(idx) = leader_idx {
                replicas[idx].attempts = self.fast_leader_attempts;
                replicas[idx].attempted_time = self.fast_leader_attempted_time;
                replicas[idx].attempted_in_round = self.fast_leader_attempted_in_round;
                if self.fast_leader_selected {
                    self.current_idx = Some(idx);
                }
            }
        }
        self.replicas = replicas;
        self.leader_idx = leader_idx;
        self.replicas_initialized = true;
    }

    pub(crate) fn region(&self) -> &RegionWithLeader {
        &self.region
    }

    pub(crate) fn is_read_req(&self) -> bool {
        self.is_read_req
    }

    pub(crate) fn is_non_leader_mode(&self) -> bool {
        self.replica_read.kind != ReplicaReadType::Leader
    }

    /// Whether store labels must be loaded for scoring candidates.
    pub(crate) fn needs_store_labels(&self) -> bool {
        self.is_read_req
            && self.replica_read.kind.is_follower_read()
            && !self.replica_read.match_labels.is_empty()
    }

    /// Deduplicated store IDs of all selectable peers in this region.
    pub(crate) fn store_ids(&self) -> Vec<StoreId> {
        let mut seen = HashSet::new();
        let mut ids = Vec::new();
        if self.replicas_initialized {
            seen.reserve(self.replicas.len());
            ids.reserve(self.replicas.len());
            for replica in &self.replicas {
                if seen.insert(replica.peer.store_id) {
                    ids.push(replica.peer.store_id);
                }
            }
        } else {
            for_each_selectable_peer(&self.region, |peer, _| {
                if seen.insert(peer.store_id) {
                    ids.push(peer.store_id);
                }
            });
        }
        ids
    }

    /// Populate cached store labels onto each replica in this selector.
    pub(crate) fn set_store_labels(
        &mut self,
        mut lookup: impl FnMut(StoreId) -> Vec<metapb::StoreLabel>,
    ) {
        self.ensure_replicas();
        for replica in &mut self.replicas {
            replica.labels = lookup(replica.peer.store_id);
        }
    }

    /// Whether the cached leader has `flags.deadline` set from a configurable short read timeout.
    pub(crate) fn leader_has_deadline(&self) -> bool {
        self.replicas_initialized
            && self
                .leader_idx
                .is_some_and(|idx| self.replicas[idx].flags.deadline)
    }

    // go: client-go locate.hasDeadlineExceededError L1
    /// Whether any replica in this selector recorded a configurable short read timeout
    /// (`client-go` `hasDeadlineExceededError`, `replica_selector.go:310-318`).
    pub(crate) fn has_deadline_error(&self) -> bool {
        self.replicas_initialized && self.replicas.iter().any(|replica| replica.flags.deadline)
    }

    pub(crate) fn in_deadline_failover(&self) -> bool {
        self.is_read_req && !self.is_non_leader_mode() && self.leader_has_deadline()
    }

    /// Clear `deadline` flags and reset per-round attempt markers so replicas (and the cached
    /// leader in Leader mode) can be retried with the default timeout once round 1 exhausts.
    pub(crate) fn clear_deadline_for_retry(&mut self) {
        if !self.replicas_initialized {
            self.current_idx = None;
            self.fast_leader_selected = false;
            self.fast_leader_attempted_in_round = false;
            self.followers_only_round = false;
            return;
        }
        // go: client-go locate.replica.deleteFlag L2
        for replica in &mut self.replicas {
            replica.flags.deadline = false;
            replica.flags.server_is_busy = false;
            replica.attempted_in_round = false;
        }
        self.current_idx = None;
        self.followers_only_round = false;
    }

    /// Reset per-round attempt markers (`attempted_in_round` and transient `server_is_busy`),
    /// preserving `not_leader` and `deadline` flags so retries in non-Leader mode can begin a
    /// fresh round after every replica was tried.
    pub(crate) fn reset_round(&mut self) {
        if !self.replicas_initialized {
            self.current_idx = None;
            self.fast_leader_selected = false;
            self.fast_leader_attempted_in_round = false;
            self.followers_only_round = false;
            return;
        }
        for replica in &mut self.replicas {
            replica.attempted_in_round = false;
            replica.flags.server_is_busy = false;
        }
        self.current_idx = None;
        self.followers_only_round = false;
    }

    /// Returns `true` if `peer` belongs to this selector's region peer list
    /// (`client-go` `isSamePeer`, `region_cache.go:3176`).
    pub(crate) fn contains_peer(&self, peer: &metapb::Peer) -> bool {
        if self.replicas_initialized {
            self.replicas
                .iter()
                .any(|replica| replica.peer.id == peer.id && replica.peer.store_id == peer.store_id)
        } else {
            let mut found = false;
            for_each_selectable_peer(&self.region, |candidate, _| {
                if candidate.id == peer.id && candidate.store_id == peer.store_id {
                    found = true;
                }
            });
            found
        }
    }

    // go: client-go locate.baseReplicaSelector.updateLeader L2
    /// Returns `true` if `hint` belongs to this region, is reachable, and has not already failed
    /// with `deadline` or `not_leader` in this selector (`client-go` `onNotLeader`,
    /// `replica_selector.go:486-491`).
    pub(crate) fn can_switch_to_leader_hint(
        &self,
        hint: &metapb::Peer,
        mut liveness: impl FnMut(StoreId) -> Liveness,
    ) -> bool {
        if !self.replicas_initialized {
            return self.contains_peer(hint) && liveness(hint.store_id) != Liveness::Unreachable;
        }
        self.replicas
            .iter()
            .find(|replica| replica.peer.id == hint.id && replica.peer.store_id == hint.store_id)
            .is_some_and(|replica| {
                !replica.flags.deadline
                    && !replica.flags.not_leader
                    && liveness(replica.peer.store_id) != Liveness::Unreachable
            })
    }

    // go: client-go locate.replicaSelector.onRegionNotFound L2
    /// Returns `true` when a follower `RegionNotFound` in non-Leader mode may retry the cached
    /// leader once on the current route (`client-go` `onRegionNotFound`, `replica_selector.go:513-532`;
    /// the caller hard-invalidates the region cache immediately so concurrent and subsequent reads
    /// stop targeting the stale follower).
    pub(crate) fn can_retry_leader_on_follower_error(
        &self,
        mut liveness: impl FnMut(StoreId) -> Liveness,
    ) -> bool {
        if !self.is_non_leader_mode() {
            return false;
        }
        let Some(idx) = self.leader_idx else {
            return false;
        };
        let leader = &self.replicas[idx];
        leader.attempts == 0
            && !leader.flags.deadline
            && !leader.flags.not_leader
            && !leader.flags.server_is_busy
            && liveness(leader.peer.store_id) != Liveness::Unreachable
    }

    // go: client-go locate.replicaSelector.onFlashbackInProgress L2
    /// Returns `true` when a `replica_read = true` fallback attempt hit `FlashbackInProgress`
    /// and the cached leader is eligible to be retried in [`ReplicaReadType::Leader`] mode
    /// (`client-go` `onFlashbackInProgress`, `replica_selector.go:495-505`).
    pub(crate) fn can_retry_leader_on_flashback(
        &self,
        mut liveness: impl FnMut(StoreId) -> Liveness,
    ) -> bool {
        if !self.replicas_initialized {
            return self
                .region
                .leader
                .as_ref()
                .is_some_and(|leader| liveness(leader.store_id) != Liveness::Unreachable);
        }
        let Some(idx) = self.leader_idx else {
            return false;
        };
        let leader = &self.replicas[idx];
        !leader.flags.not_leader && liveness(leader.peer.store_id) != Liveness::Unreachable
    }

    /// Switch this selector to [`ReplicaReadType::Leader`] mode, keeping existing attempt markers
    /// on already-tried followers while allowing the cached leader (if not disqualified) to be
    /// tried with `replica_read = false`.
    pub(crate) fn switch_to_leader_mode(&mut self) {
        self.replica_read = ReplicaRead::leader();
        self.followers_only_round = false;
        if !self.replicas_initialized {
            self.fast_leader_attempted_in_round = false;
            return;
        }
        if let Some(idx) = self.leader_idx {
            let leader = &mut self.replicas[idx];
            if !leader.flags.deadline && !leader.flags.not_leader {
                leader.attempted_in_round = false;
            }
        }
    }

    /// Update the selector's cached leader to `hint` and switch to [`ReplicaReadType::Leader`]
    /// mode (`client-go` `onNotLeader` + `updateLeader`, `replica_selector.go:486-491`).
    ///
    /// Returns `false` when `hint` is not in the region or is disqualified by `deadline` or
    /// `not_leader`.
    pub(crate) fn switch_to_leader_mode_with_hint(&mut self, hint: &metapb::Peer) -> bool {
        self.ensure_replicas();
        let Some(idx) = self
            .replicas
            .iter()
            .position(|r| r.peer.id == hint.id && r.peer.store_id == hint.store_id)
        else {
            return false;
        };
        if self.replicas[idx].flags.deadline || self.replicas[idx].flags.not_leader {
            return false;
        }
        let leader_changed = self.leader_idx != Some(idx);
        self.leader_idx = Some(idx);
        for (i, replica) in self.replicas.iter_mut().enumerate() {
            replica.is_leader = i == idx;
        }
        let peer = self.replicas[idx].peer.clone();
        self.region.switch_peer(Some(peer));
        // go: client-go locate.replica.onUpdateLeader L2
        self.replicas[idx].attempted_in_round = false;
        self.replicas[idx].flags.server_is_busy = false;
        if leader_changed {
            self.busy_leader_peer_id = None;
            self.busy_count = 0;
        }
        self.replica_read = ReplicaRead::leader();
        self.followers_only_round = false;
        true
    }

    /// Returns whether at least one untried candidate remains in the current round.
    pub(crate) fn has_untried_candidate(
        &self,
        mut liveness: impl FnMut(StoreId) -> Liveness,
    ) -> bool {
        if self.is_non_leader_mode() {
            self.replicas
                .iter()
                .any(|replica| self.is_mixed_candidate(replica, liveness(replica.peer.store_id)))
        } else if self.replicas_initialized {
            self.select_next_idx_leader(&mut liveness).is_some()
        } else {
            let leader_liveness =
                if !self.followers_only_round && !self.fast_leader_attempted_in_round {
                    self.region
                        .leader
                        .as_ref()
                        .map(|leader| liveness(leader.store_id))
                } else {
                    None
                };
            if matches!(leader_liveness, Some(Liveness::Reachable)) {
                return true;
            }
            let mut follower_eligible = false;
            for_each_selectable_peer(&self.region, |peer, is_leader| {
                if !follower_eligible
                    && !is_leader
                    && liveness(peer.store_id) != Liveness::Unreachable
                {
                    follower_eligible = true;
                }
            });
            follower_eligible || matches!(leader_liveness, Some(Liveness::Unknown))
        }
    }

    /// Start a new round over the region's peers.
    ///
    /// In Leader mode (outside short read-timeout failover), resets per-round attempt markers
    /// and returns whether this round is the one-shot follower probe triggered by consecutive
    /// `ServerIsBusy(0)` responses from the cached leader.
    ///
    /// In non-Leader mode (and during short read-timeout failover), preserves per-round attempt
    /// markers across same-region retries (such as `ReadIndexNotReady` or `NotLeader(None)`) so
    /// each untried replica is tried before [`Self::reset_round`] or
    /// [`Self::clear_deadline_for_retry`] starts a fresh round.
    pub(crate) fn begin_round(&mut self) -> bool {
        self.current_idx = None;
        if self.in_deadline_failover() || self.is_non_leader_mode() {
            self.followers_only_round = false;
            return false;
        }
        if self.replicas_initialized {
            for replica in &mut self.replicas {
                replica.attempted_in_round = false;
            }
        } else {
            self.fast_leader_selected = false;
            self.fast_leader_attempted_in_round = false;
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

    // go: client-go locate.Region.AnyStorePeer L2
    // go: client-go locate.RegionRequestSender.getRPCContext L2
    // go: client-go locate.regionStore.kvPeer L2
    // go: client-go locate.replicaSelector.next L2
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
        // go: client-go locate.replicaSelector.nextForReplicaReadLeader L2
        if !self.replicas_initialized {
            if !self.followers_only_round && !self.fast_leader_attempted_in_round {
                // go: client-go locate.ReplicaSelectLeaderStrategy.next L2
                if let Some(leader) = &self.region.leader {
                    if liveness(leader.store_id) == Liveness::Reachable {
                        self.fast_leader_attempted_in_round = true;
                        self.fast_leader_attempts = self.fast_leader_attempts.saturating_add(1);
                        self.fast_leader_selected = true;
                        return Some(SelectedReplica {
                            peer: leader.clone(),
                            is_fallback: false,
                            replica_read: false,
                            stale_read: false,
                        });
                    }
                }
            }
            self.ensure_replicas();
        }
        if self.stale.is_some() {
            return self.next_stale(&mut liveness);
        }
        // go: client-go locate.replicaSelector.nextForReplicaReadMixed L2
        let idx = if self.is_non_leader_mode() {
            self.select_next_idx_mixed(&mut liveness)?
        } else {
            self.select_next_idx_leader(&mut liveness)?
        };
        let replica_read = if self.is_non_leader_mode() {
            self.is_read_req && !self.replicas[idx].is_leader
        } else {
            self.is_read_req && !self.replicas[idx].is_leader && self.leader_has_deadline()
        };
        debug_assert!(!replica_read || self.is_read_req);
        let replica = &mut self.replicas[idx];
        replica.attempted_in_round = true;
        // go: client-go locate.baseReplicaSelector.buildRPCContext L2
        replica.attempts = replica.attempts.saturating_add(1);
        self.current_idx = Some(idx);
        Some(SelectedReplica {
            peer: replica.peer.clone(),
            is_fallback: !replica.is_leader,
            replica_read,
            stale_read: false,
        })
    }

    // go: client-go locate.replicaSelector.nextForReplicaReadMixed L1
    // go: client-go locate.replicaSelector.nextForReplicaReadLeader L2
    /// [`Self::next`] of a stale-read selector (`replica_selector.go:113-213`):
    ///
    /// - 1st attempt: the `Mixed` scorer picks any peer (leader, follower or learner). It is
    ///   sent as a stale read (`stale_read = true`, `replica_read = false`), except to a
    ///   follower whose store does not match `match_labels`, which gets a replica read
    ///   (`stale_read = false`, `replica_read = true`, "for compatible with old version").
    /// - 2nd attempt (after `DataIsNotReady` or another retryable error): the leader as a
    ///   leader read (`stale_read = false`, `replica_read = false`) if it was not tried yet and
    ///   is a leader candidate (`isLeaderCandidate`).
    /// - later attempts: the `Mixed` scorer, as a replica read to a non-leader
    ///   (`stale_read = false`, `replica_read = !is_leader`).
    ///
    /// After a switch to `Leader` mode (`NotLeader` with a hint), the leader strategy is used
    /// and `stale_read` keeps its last value, as client-go leaves `req.StaleRead` alone there.
    fn next_stale(
        &mut self,
        liveness: &mut impl FnMut(StoreId) -> Liveness,
    ) -> Option<SelectedReplica> {
        let attempts = {
            let stale = self.stale.as_mut().expect("stale selector");
            stale.attempts = stale.attempts.saturating_add(1);
            stale.attempts
        };
        // client-go `isStaleRead` (false for a `Cleared` selector).
        let is_stale_read = self.stale.as_ref().is_some_and(|s| !s.cleared);
        let mut chosen: Option<(usize, bool, bool)> = None;
        if !self.is_non_leader_mode() {
            let idx = self.select_next_idx_leader(liveness)?;
            let replica_read =
                self.is_read_req && !self.replicas[idx].is_leader && self.leader_has_deadline();
            let req_stale = self.stale.as_ref().is_some_and(|s| s.req_stale_read);
            chosen = Some((idx, replica_read, req_stale && !replica_read));
        }
        if chosen.is_none() && is_stale_read && attempts == 2 {
            // go: client-go locate.ReplicaSelectLeaderStrategy.next L2
            // go: client-go locate.isLeaderCandidate L2
            if let Some(idx) = self.leader_idx {
                let leader = &self.replicas[idx];
                if leader.attempts == 0
                    && !leader.flags.deadline
                    && !leader.flags.not_leader
                    && liveness(leader.peer.store_id) == Liveness::Reachable
                {
                    chosen = Some((idx, false, false));
                }
            }
        }
        let (idx, replica_read, stale_read) = match chosen {
            Some(chosen) => chosen,
            None => {
                let idx = self.select_next_idx_mixed(liveness)?;
                let replica = &self.replicas[idx];
                if is_stale_read && attempts == 1 {
                    if !replica.is_leader
                        && !is_labels_match(&replica.labels, &self.replica_read.match_labels)
                    {
                        (idx, true, false)
                    } else {
                        (idx, false, true)
                    }
                } else {
                    (idx, !replica.is_leader, false)
                }
            }
        };
        let stale = self.stale.as_mut().expect("stale selector");
        stale.req_stale_read = stale_read;
        let replica = &mut self.replicas[idx];
        replica.attempted_in_round = true;
        replica.attempts = replica.attempts.saturating_add(1);
        self.current_idx = Some(idx);
        Some(SelectedReplica {
            peer: replica.peer.clone(),
            is_fallback: !replica.is_leader,
            replica_read,
            stale_read,
        })
    }

    /// Count one request sent with this selector, for the `stale_read_counter` outcome.
    pub(crate) fn record_sent(&mut self) {
        if let Some(stale) = self.stale.as_mut() {
            stale.sent = stale.sent.saturating_add(1);
        }
    }

    // go: client-go locate.regionStore.switchNextTiKVPeer L2
    fn select_next_idx_leader(
        &self,
        liveness: &mut impl FnMut(StoreId) -> Liveness,
    ) -> Option<usize> {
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

        if self.in_deadline_failover() {
            // Mirror client-go `nextForReplicaReadLeader` (`replica_selector.go:160-165`),
            // which delegates leader deadline failover to `ReplicaSelectMixedStrategy` so
            // traffic spreads uniformly across healthy untried followers instead of always
            // piling onto the first peer in region order.
            let eligible: Vec<usize> = self
                .replicas
                .iter()
                .enumerate()
                .filter(|(_, replica)| {
                    !replica.is_leader
                        && !replica.attempted_in_round
                        && !replica.flags.not_leader
                        && !replica.flags.deadline
                        && !replica.flags.server_is_busy
                        && liveness(replica.peer.store_id) != Liveness::Unreachable
                })
                .map(|(idx, _)| idx)
                .collect();
            return match eligible.len() {
                0 => None,
                1 => Some(eligible[0]),
                n => Some(eligible[rand::thread_rng().gen_range(0..n)]),
            };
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

    // go: client-go locate.ReplicaSelectMixedStrategy.isCandidate L2
    fn is_mixed_candidate(&self, replica: &Replica, liveness: Liveness) -> bool {
        !replica.attempted_in_round
            && !replica.flags.deadline
            && !replica.flags.not_leader
            && liveness != Liveness::Unreachable
    }

    // go: client-go locate.ReplicaSelectMixedStrategy.calculateScore L1
    fn calculate_score(&self, replica: &Replica) -> u8 {
        let mut score = FLAG_NOT_SLOW;
        if is_labels_match(&replica.labels, &self.replica_read.match_labels) {
            score |= FLAG_LABEL_MATCHES;
        }
        if replica.is_leader {
            match self.replica_read.kind {
                ReplicaReadType::PreferLeader => {
                    score |= FLAG_PREFER_LEADER;
                }
                ReplicaReadType::Mixed => {
                    if !self.replica_read.match_labels.is_empty() {
                        // Prefer a label-matching leader over a label-matching follower
                        // (client-go `calculateScore`, `replica_selector.go:408-414`).
                        score |= FLAG_PREFER_LEADER;
                    } else {
                        score |= FLAG_NORMAL_PEER;
                    }
                }
                ReplicaReadType::Follower => {}
                ReplicaReadType::Leader => unreachable!("mixed scorer called in Leader mode"),
            }
        } else {
            score |= FLAG_NORMAL_PEER;
        }
        if replica.attempts == 0 {
            score |= FLAG_NOT_ATTEMPTED;
        }
        score
    }

    // go: client-go locate.Region.FollowerStorePeer L2
    // go: client-go locate.ReplicaSelectMixedStrategy.next L2
    // go: client-go locate.regionStore.follower L2
    fn select_next_idx_mixed(
        &self,
        liveness: &mut impl FnMut(StoreId) -> Liveness,
    ) -> Option<usize> {
        let mut max_score: Option<u8> = None;
        let mut max_indices = Vec::with_capacity(self.replicas.len());
        for (idx, replica) in self.replicas.iter().enumerate() {
            if !self.is_mixed_candidate(replica, liveness(replica.peer.store_id)) {
                continue;
            }
            let score = self.calculate_score(replica);
            if max_score.is_none_or(|best| score > best) {
                max_score = Some(score);
                max_indices.clear();
                max_indices.push(idx);
            } else if Some(score) == max_score {
                max_indices.push(idx);
            }
        }
        match max_indices.len() {
            0 => None,
            1 => Some(max_indices[0]),
            n => Some(max_indices[rand::thread_rng().gen_range(0..n)]),
        }
    }

    // go: client-go locate.replicaSelector.onNotLeader L2
    /// Mark the currently selected replica with `not_leader`.
    pub(crate) fn on_not_leader(&mut self) {
        self.ensure_replicas();
        if let Some(idx) = self.current_idx {
            self.replicas[idx].flags.not_leader = true;
        }
    }

    // go: client-go locate.replicaSelector.onReadReqConfigurableTimeout L1
    /// Mark the currently selected replica with `deadline` (configurable short read timeout).
    ///
    /// Ignored when `!self.is_read_req` (client-go `onReadReqConfigurableTimeout` / `isReadReq`).
    pub(crate) fn on_read_timeout(&mut self) {
        if !self.is_read_req {
            return;
        }
        self.ensure_replicas();
        if let Some(idx) = self.current_idx {
            self.replicas[idx].flags.deadline = true;
        }
    }

    // go: client-go locate.replicaSelector.onServerIsBusy L2
    /// Record a `ServerIsBusy` response for the currently selected replica.
    ///
    /// When the cached leader answers with `estimated_wait_ms == 0` in Leader mode, advances the
    /// consecutive-busy counter so the next [`Self::begin_round`] can fire the one-shot follower
    /// probe.
    pub(crate) fn on_server_is_busy(&mut self, estimated_wait_ms: u32) {
        self.ensure_replicas();
        let Some(idx) = self.current_idx else {
            return;
        };
        let (peer_id, is_leader) = {
            let replica = &mut self.replicas[idx];
            replica.flags.server_is_busy = true;
            (replica.peer.id, replica.is_leader)
        };
        if is_leader && !self.is_non_leader_mode() {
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

    /// Accumulate the elapsed wall-clock duration of the just-completed RPC attempt onto the
    /// currently selected replica (`client-go` `replica.onAttemptCompleted`,
    /// `internal/locate/region_request.go:620-628`).
    // go: client-go locate.recordAttemptedTime L2
    pub(crate) fn record_attempt_duration(&mut self, elapsed: Duration) {
        if !self.replicas_initialized {
            if self.fast_leader_selected {
                self.fast_leader_attempted_time =
                    self.fast_leader_attempted_time.saturating_add(elapsed);
            }
            return;
        }
        if let Some(idx) = self.current_idx {
            self.replicas[idx].attempted_time =
                self.replicas[idx].attempted_time.saturating_add(elapsed);
        }
    }

    /// Record a `StaleCommand` response on the currently selected replica.
    ///
    /// Mirrors `client-go`'s `isLeaderCandidate` (`internal/locate/replica_selector.go:233-248`,
    /// `internal/locate/region_request.go:620-628, 709-713`): in `Leader` mode (outside deadline
    /// failover or one-shot follower probe), keeps the cached leader selectable while BOTH
    /// `attempts < MAX_REPLICA_ATTEMPT` (10) AND `attempted_time < MAX_REPLICA_ATTEMPT_TIME`
    /// (50 s) before stepping through the remaining voters once each; in non-`Leader` modes
    /// (`Follower`, `Mixed`, `PreferLeader`), leaves `attempted_in_round` set so the selector
    /// immediately moves to the next untried candidate.
    // go: client-go locate.isLeaderCandidate L2
    pub(crate) fn on_stale_command(&mut self) {
        self.ensure_replicas();
        let Some(idx) = self.current_idx else {
            return;
        };
        if !self.is_non_leader_mode() && !self.followers_only_round && !self.in_deadline_failover()
        {
            let replica = &mut self.replicas[idx];
            if replica.is_leader
                // go: client-go locate.replica.isExhausted L2
                && replica.attempts < MAX_REPLICA_ATTEMPT
                && replica.attempted_time < MAX_REPLICA_ATTEMPT_TIME
            {
                replica.attempted_in_round = false;
            }
        }
    }

    /// Record a `DataIsNotReady` response on the currently selected replica.
    ///
    /// Mirrors `client-go`'s `onDataIsNotReady` + `isCandidate`
    /// (`internal/locate/replica_selector.go:326-335, 507-511`):
    /// - In `Leader` mode, retries the leader up to [`MAX_REPLICA_ATTEMPT`] (10) attempts before
    ///   stepping through remaining voters.
    /// - In non-`Leader` modes, marks `data_is_not_ready` on a non-leader follower and allows one
    ///   bounded retry (`maxAttempt = 2`, without `FLAG_NOT_ATTEMPTED`, so another matching/tied
    ///   untried follower still outranks it while a uniquely label-matched follower gets one retry
    ///   before cascading to non-matching followers and finally the leader).
    // go: client-go locate.replicaSelector.onDataIsNotReady L2
    pub(crate) fn on_data_is_not_ready(&mut self) {
        self.ensure_replicas();
        let Some(idx) = self.current_idx else {
            return;
        };
        if self.is_non_leader_mode() {
            let replica = &mut self.replicas[idx];
            replica.flags.data_is_not_ready = true;
            if !replica.is_leader && replica.attempts < 2 {
                replica.attempted_in_round = false;
            }
        } else {
            self.on_stale_command();
        }
    }
}

impl Drop for ReplicaSelector {
    // go: client-go locate.RegionRequestSender.SendReqCtx L3
    /// client-go `SendReqCtx` counts a request still marked stale when it returns as a stale
    /// read `hit` if it was sent once and a `miss` otherwise (`region_request.go:1415-1421`).
    fn drop(&mut self) {
        if let Some(stale) = &self.stale {
            if stale.req_stale_read && stale.sent > 0 {
                crate::metrics::stale_read_result(stale.sent == 1);
            }
        }
    }
}

// go: client-go locate.baseReplicaSelector.String L2
fn fmt_replica_entry(
    f: &mut fmt::Formatter<'_>,
    peer: &metapb::Peer,
    is_leader: bool,
    attempts: u32,
    attempted_in_round: bool,
    flags: ReplicaFlags,
) -> fmt::Result {
    write!(
        f,
        "{{peer: {}, store: {}, leader: {}, attempts: {}, attempted_in_round: {}, flags: (not_leader={}, deadline={}, server_is_busy={})}}",
        peer.id,
        peer.store_id,
        is_leader,
        attempts,
        attempted_in_round,
        flags.not_leader,
        flags.deadline,
        flags.server_is_busy,
    )
}

impl fmt::Display for ReplicaSelector {
    // go: client-go locate.replicaSelector.String L2
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ReplicaSelector{{region_id: {}, epoch: {:?}, mode: {:?}, is_read_req: {}, followers_only_round: {}, busy_count: {}, replicas: [",
            self.region.id(),
            self.region
                .region
                .region_epoch
                .as_ref()
                .map(|epoch| (epoch.conf_ver, epoch.version)),
            self.replica_read.kind,
            self.is_read_req,
            self.followers_only_round,
            self.busy_count,
        )?;
        if self.replicas_initialized {
            for (idx, replica) in self.replicas.iter().enumerate() {
                if idx > 0 {
                    f.write_str(", ")?;
                }
                fmt_replica_entry(
                    f,
                    &replica.peer,
                    replica.is_leader,
                    replica.attempts,
                    replica.attempted_in_round,
                    replica.flags,
                )?;
            }
        } else {
            let mut idx = 0usize;
            let mut fmt_err = Ok(());
            for_each_selectable_peer(&self.region, |peer, is_leader| {
                if fmt_err.is_err() {
                    return;
                }
                if idx > 0 {
                    if let Err(err) = f.write_str(", ") {
                        fmt_err = Err(err);
                        return;
                    }
                }
                idx += 1;
                let (attempts, attempted_in_round) = if is_leader {
                    (
                        self.fast_leader_attempts,
                        self.fast_leader_attempted_in_round,
                    )
                } else {
                    (0, false)
                };
                fmt_err = fmt_replica_entry(
                    f,
                    peer,
                    is_leader,
                    attempts,
                    attempted_in_round,
                    ReplicaFlags::default(),
                );
            });
            fmt_err?;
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

        // First follower gets replica_read = true (selected randomly from eligible followers).
        let f1 = selector.next(|_| Liveness::Reachable).unwrap();
        assert!(f1.is_fallback && f1.replica_read);
        assert!(matches!(f1.peer.store_id, 44 | 45));

        // Same-region retries across rounds (e.g. ReadIndexNotReady) advance to the remaining
        // untried followers instead of repeating f1 or falling back prematurely to leader.
        assert!(!selector.begin_round());
        let f2 = selector.next(|_| Liveness::Reachable).unwrap();
        assert!(f2.is_fallback && f2.replica_read);
        assert!(matches!(f2.peer.store_id, 44 | 45));
        assert_ne!(f1.peer.store_id, f2.peer.store_id);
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
    fn leader_deadline_failover_randomizes_across_followers() {
        let p41 = peer(1, 41);
        let p44 = peer(2, 44);
        let p45 = peer(3, 45);
        let region = region_with_peers(vec![p41.clone(), p44, p45], Some(p41));

        let mut saw_44 = false;
        let mut saw_45 = false;
        for _ in 0..100 {
            let mut selector = ReplicaSelector::new(region.clone(), true);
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
            assert!(selector.in_deadline_failover());

            let f1 = selector.next(|_| Liveness::Reachable).unwrap();
            assert!(f1.is_fallback);
            assert!(f1.replica_read);
            match f1.peer.store_id {
                44 => saw_44 = true,
                45 => saw_45 = true,
                other => panic!("unexpected first failover store_id {other}"),
            }

            // Marking the first picked follower with deadline advances to the other follower.
            selector.on_read_timeout();
            let f2 = selector.next(|_| Liveness::Reachable).unwrap();
            assert!(f2.is_fallback);
            assert!(f2.replica_read);
            let expected_other = if f1.peer.store_id == 44 { 45 } else { 44 };
            assert_eq!(f2.peer.store_id, expected_other);
            assert!(selector.next(|_| Liveness::Reachable).is_none());
        }
        assert!(
            saw_44 && saw_45,
            "expected leader deadline failover to select both followers across 100 trials (saw_44={saw_44}, saw_45={saw_45})"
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

    fn label(key: &str, value: &str) -> metapb::StoreLabel {
        metapb::StoreLabel {
            key: key.to_owned(),
            value: value.to_owned(),
        }
    }

    #[test]
    fn follower_mode_prefers_followers_then_falls_back_to_leader() {
        let p41 = peer(1, 41);
        let p44 = peer(2, 44);
        let p45 = peer(3, 45);
        let region = region_with_peers(vec![p41.clone(), p44, p45], Some(p41));
        let mut selector = ReplicaSelector::new_with_mode(region, true, ReplicaRead::follower());

        assert!(selector.is_non_leader_mode());
        assert!(!selector.needs_store_labels());
        assert!(!selector.begin_round());
        let selected = drain_round(&mut selector, |_| Liveness::Reachable);
        assert_eq!(selected.len(), 3);
        let mut followers: Vec<u64> = selected[..2].iter().map(|s| s.peer.store_id).collect();
        followers.sort_unstable();
        assert_eq!(followers, vec![44, 45]);
        assert!(selected[..2]
            .iter()
            .all(|s| s.is_fallback && s.replica_read));
        assert_eq!(
            (
                selected[2].peer.store_id,
                selected[2].is_fallback,
                selected[2].replica_read
            ),
            (41, false, false)
        );
    }

    #[test]
    fn mixed_mode_without_labels_selects_both_leader_and_followers() {
        let p41 = peer(1, 41);
        let p44 = peer(2, 44);
        let p45 = peer(3, 45);
        let region = region_with_peers(vec![p41.clone(), p44, p45], Some(p41));

        let mut saw_leader = false;
        let mut saw_follower_44 = false;
        let mut saw_follower_45 = false;
        for _ in 0..128 {
            let mut selector =
                ReplicaSelector::new_with_mode(region.clone(), true, ReplicaRead::mixed());
            assert!(!selector.begin_round());
            let first = selector.next(|_| Liveness::Reachable).unwrap();
            match first.peer.store_id {
                41 => {
                    assert!(!first.is_fallback);
                    assert!(!first.replica_read);
                    saw_leader = true;
                }
                44 => {
                    assert!(first.is_fallback);
                    assert!(first.replica_read);
                    saw_follower_44 = true;
                }
                45 => {
                    assert!(first.is_fallback);
                    assert!(first.replica_read);
                    saw_follower_45 = true;
                }
                other => panic!("unexpected store_id {other}"),
            }
            if saw_leader && saw_follower_44 && saw_follower_45 {
                break;
            }
        }
        assert!(saw_leader && saw_follower_44 && saw_follower_45);
    }

    #[test]
    fn mixed_mode_with_labels_prefers_matching_leader_then_matching_followers_then_unmatched() {
        let p41 = peer(1, 41);
        let p44 = peer(2, 44);
        let p45 = peer(3, 45);
        let p46 = peer(4, 46);
        let region = region_with_peers(vec![p41.clone(), p44, p45, p46], Some(p41));

        let target_labels = vec![label("zone", "z1"), label("rack", "r1")];
        let labels_by_store = HashMap::from([
            (41, vec![label("zone", "z1"), label("rack", "r1")]),
            (44, vec![label("zone", "z1"), label("rack", "r2")]), // partial match only
            (45, vec![label("zone", "z1"), label("rack", "r1")]),
            (46, vec![label("zone", "z2"), label("rack", "r1")]),
        ]);

        let mut selector = ReplicaSelector::new_with_mode(
            region.clone(),
            true,
            ReplicaRead::mixed().with_match_labels(target_labels.clone()),
        );
        assert!(selector.needs_store_labels());
        selector.set_store_labels(|id| labels_by_store.get(&id).cloned().unwrap_or_default());

        let selected = drain_round(&mut selector, |_| Liveness::Reachable);
        assert_eq!(selected.len(), 4);
        // Matching leader (41) strictly beats matching follower (45).
        assert_eq!(
            (selected[0].peer.store_id, selected[0].replica_read),
            (41, false)
        );
        assert_eq!(
            (selected[1].peer.store_id, selected[1].replica_read),
            (45, true)
        );
        // Non-matching followers (44, 46) follow only after all matching replicas are exhausted.
        let mut rest: Vec<u64> = selected[2..].iter().map(|s| s.peer.store_id).collect();
        rest.sort_unstable();
        assert_eq!(rest, vec![44, 46]);
        assert!(selected[2..].iter().all(|s| s.replica_read));

        // When leader does not match labels, matching follower beats non-matching leader.
        let non_matching_leader_labels = HashMap::from([
            (41, vec![label("zone", "z2"), label("rack", "r1")]),
            (45, vec![label("zone", "z1"), label("rack", "r1")]),
        ]);
        let mut selector = ReplicaSelector::new_with_mode(
            region,
            true,
            ReplicaRead::prefer_leader().with_match_labels(target_labels),
        );
        selector.set_store_labels(|id| {
            non_matching_leader_labels
                .get(&id)
                .cloned()
                .unwrap_or_default()
        });
        let selected = drain_round(&mut selector, |_| Liveness::Reachable);
        assert_eq!(
            selected
                .iter()
                .map(|s| (s.peer.store_id, s.replica_read))
                .collect::<Vec<_>>(),
            vec![(45, true), (41, false)]
                .into_iter()
                .chain(
                    selected[2..]
                        .iter()
                        .map(|s| (s.peer.store_id, s.replica_read))
                )
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn prefer_leader_and_switch_to_leader_mode_and_non_read_guard() {
        let p41 = peer(1, 41);
        let p44 = peer(2, 44);
        let p45 = peer(3, 45);
        let region = region_with_peers(vec![p41.clone(), p44.clone(), p45.clone()], Some(p41));

        // PreferLeader selects leader first, then falls back to followers with replica_read = true.
        let mut selector =
            ReplicaSelector::new_with_mode(region.clone(), true, ReplicaRead::prefer_leader());
        let first = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!(
            (first.peer.store_id, first.is_fallback, first.replica_read),
            (41, false, false)
        );
        let second = selector.next(|_| Liveness::Reachable).unwrap();
        assert!(second.is_fallback && second.replica_read);

        // Follower NotLeader hint updates cached leader in selector and switches to Leader mode.
        let mut follower_selector =
            ReplicaSelector::new_with_mode(region.clone(), true, ReplicaRead::follower());
        let first = follower_selector.next(|_| Liveness::Reachable).unwrap();
        assert!(first.replica_read);
        follower_selector.on_not_leader();
        assert!(!follower_selector.switch_to_leader_mode_with_hint(&first.peer));
        assert!(!follower_selector.switch_to_leader_mode_with_hint(&peer(99, 999)));
        let hinted_follower = if first.peer.store_id == p44.store_id {
            p45.clone()
        } else {
            p44.clone()
        };
        assert!(follower_selector.switch_to_leader_mode_with_hint(&hinted_follower));
        assert!(!follower_selector.is_non_leader_mode());
        let switched = follower_selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!(
            (
                switched.peer.store_id,
                switched.is_fallback,
                switched.replica_read
            ),
            (hinted_follower.store_id, false, false)
        );

        // Non-read requests ignore ReplicaRead::follower() and stay Leader mode.
        let mut non_read = ReplicaSelector::new_with_mode(region, false, ReplicaRead::follower());
        assert!(!non_read.is_non_leader_mode());
        assert!(!non_read.needs_store_labels());
        let selected = drain_round(&mut non_read, |_| Liveness::Reachable);
        assert_eq!(
            selected
                .iter()
                .map(|s| (s.peer.store_id, s.replica_read))
                .collect::<Vec<_>>(),
            vec![(41, false), (44, false), (45, false)]
        );
    }

    #[test]
    fn on_stale_command_retries_leader_up_to_max_then_steps_through_voters() {
        let p41 = peer(1, 41);
        let p44 = peer(2, 44);
        let p45 = peer(3, 45);
        let region = region_with_peers(vec![p41.clone(), p44, p45], Some(p41));

        // Leader mode: retries leader up to MAX_REPLICA_ATTEMPT (10) attempts, then walks
        // remaining voters once each with `replica_read = false`.
        let mut leader_sel = ReplicaSelector::new(region.clone(), true);
        assert!(!leader_sel.begin_round());
        let mut leader_stores = Vec::new();
        while let Some(target) = leader_sel.next(|_| Liveness::Reachable) {
            assert!(!target.replica_read);
            leader_stores.push((target.peer.store_id, target.is_fallback));
            leader_sel.on_stale_command();
        }
        let mut expected = vec![(41, false); MAX_REPLICA_ATTEMPT as usize];
        expected.push((44, true));
        expected.push((45, true));
        assert_eq!(leader_stores, expected);

        // Follower mode: each candidate is attempted at most once before exhausting.
        let mut follower_sel =
            ReplicaSelector::new_with_mode(region, true, ReplicaRead::follower());
        assert!(!follower_sel.begin_round());
        let mut follower_stores = Vec::new();
        while let Some(target) = follower_sel.next(|_| Liveness::Reachable) {
            follower_stores.push(target.peer.store_id);
            follower_sel.on_stale_command();
        }
        assert_eq!(follower_stores.len(), 3);
        let unique: HashSet<u64> = follower_stores.into_iter().collect();
        assert_eq!(unique, HashSet::from([41, 44, 45]));
    }

    #[test]
    fn on_stale_command_stops_leader_retries_after_max_attempt_time() {
        let p41 = peer(1, 41);
        let p44 = peer(2, 44);
        let p45 = peer(3, 45);
        let region = region_with_peers(vec![p41.clone(), p44, p45], Some(p41));

        let mut sel = ReplicaSelector::new(region, true);
        assert!(!sel.begin_round());

        // Attempt 1 (fast path): 25s (< 50s) keeps leader selectable.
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
        assert_eq!(
            (t3.peer.store_id, t3.is_fallback, t3.replica_read),
            (44, true, false)
        );
        sel.on_stale_command();
        let t4 = sel.next(|_| Liveness::Reachable).unwrap();
        assert_eq!(
            (t4.peer.store_id, t4.is_fallback, t4.replica_read),
            (45, true, false)
        );
        sel.on_stale_command();
        assert!(sel.next(|_| Liveness::Reachable).is_none());
    }

    #[test]
    fn leader_mode_defers_replicas_vec_until_failover_or_error() {
        let p41 = peer(1, 41);
        let p44 = peer(2, 44);
        let p45 = peer(3, 45);
        let region = region_with_peers(vec![p41.clone(), p44.clone(), p45], Some(p41));

        let mut selector = ReplicaSelector::new_with_mode(region, true, ReplicaRead::leader());
        assert!(!selector.replicas_initialized);
        assert_eq!(selector.replicas.capacity(), 0);
        assert!(selector.contains_peer(&p44));
        assert!(selector.can_switch_to_leader_hint(&p44, |_| Liveness::Reachable));
        assert!(selector.can_retry_leader_on_flashback(|_| Liveness::Reachable));
        assert!(selector.has_untried_candidate(|_| Liveness::Reachable));

        assert!(!selector.begin_round());
        let first = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!(first.peer.store_id, 41);
        assert!(!selector.replicas_initialized);
        assert_eq!(selector.replicas.capacity(), 0);

        // Once a timeout/error triggers failover, the full replica list materializes lazily
        // with the fast leader's attempt state preserved.
        selector.on_read_timeout();
        assert!(selector.replicas_initialized);
        assert!(selector.in_deadline_failover());
        let fallback = selector.next(|_| Liveness::Reachable).unwrap();
        assert!(fallback.is_fallback && fallback.replica_read);
        assert_ne!(fallback.peer.store_id, 41);
    }

    // go: client-go locate.replicaSelector.next L2
    #[test]
    fn govec_replay_replica_selector_vectors() {
        let raw = include_str!("../../tests/vectors/client_go_v2/replica_selector.jsonl");
        let mut selection_count = 0usize;
        let mut failover_count = 0usize;
        let mut stale_count = 0usize;

        let parse_rr = |s: &str| match s {
            "leader" => ReplicaReadType::Leader,
            "follower" => ReplicaReadType::Follower,
            "mixed" => ReplicaReadType::Mixed,
            "prefer_leader" => ReplicaReadType::PreferLeader,
            other => panic!("unknown replica_read_type: {other}"),
        };
        let parse_labels = |arr: Option<&Vec<serde_json::Value>>| -> Vec<metapb::StoreLabel> {
            arr.map(|items| {
                items
                    .iter()
                    .map(|l| metapb::StoreLabel {
                        key: l["key"].as_str().unwrap().to_owned(),
                        value: l["value"].as_str().unwrap().to_owned(),
                    })
                    .collect()
            })
            .unwrap_or_default()
        };
        let build_region_and_labels = |v: &serde_json::Value| {
            let mut peers = Vec::new();
            let mut leader = None;
            let mut store_labels: std::collections::HashMap<u64, Vec<metapb::StoreLabel>> =
                std::collections::HashMap::new();
            for s in v["stores"].as_array().unwrap() {
                let mut p = peer(
                    s["peer_id"].as_u64().unwrap(),
                    s["store_id"].as_u64().unwrap(),
                );
                if s["learner"].as_bool().unwrap_or(false) {
                    p.role = metapb::PeerRole::Learner as i32;
                }
                if s["is_leader"].as_bool().unwrap() {
                    leader = Some(p.clone());
                }
                peers.push(p);
                store_labels.insert(
                    s["store_id"].as_u64().unwrap(),
                    parse_labels(s.get("labels").and_then(|x| x.as_array())),
                );
            }
            (region_with_peers(peers, leader), store_labels)
        };

        for line in raw.lines().filter(|l| !l.trim().is_empty()) {
            let v: serde_json::Value = serde_json::from_str(line).unwrap();
            let id = v["id"].as_str().unwrap();
            if v["kind"] == "stale_read_sequence" {
                // One `SendReqCtx` of a request after `EnableStaleWithMixedReplicaRead()` (and
                // `DisableStaleReadMeetLock()` with `meet_lock`): attempt i must take a value
                // client-go took for it, and every value client-go took must show up.
                stale_count += 1;
                let (region, store_labels) = build_region_and_labels(&v);
                let match_labels = parse_labels(v.get("match_labels").and_then(|x| x.as_array()));
                let meet_lock = v["meet_lock"].as_bool().unwrap_or(false);
                let errs = v["injected_errors"].as_array().unwrap();
                let allowed: Vec<std::collections::BTreeSet<(u64, bool, bool)>> = v["allowed"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|set| {
                        set.as_array()
                            .unwrap()
                            .iter()
                            .map(|t| {
                                (
                                    t["store_id"].as_u64().unwrap(),
                                    t["replica_read"].as_bool().unwrap(),
                                    t["stale_read"].as_bool().unwrap_or(false),
                                )
                            })
                            .collect()
                    })
                    .collect();
                let samples = if allowed.iter().any(|set| set.len() > 1) {
                    200
                } else {
                    1
                };
                let mut seen = vec![std::collections::BTreeSet::new(); allowed.len()];
                for _ in 0..samples {
                    // `DisableStaleReadMeetLock`: Leader, no stale read (`CopStaleRead`).
                    let mut sel = ReplicaSelector::new_with_stale_read(
                        region.clone(),
                        true,
                        ReplicaRead::leader().with_match_labels(match_labels.clone()),
                        if meet_lock {
                            StaleSelect::Off
                        } else {
                            StaleSelect::Stale
                        },
                    );
                    if sel.needs_store_labels() {
                        sel.set_store_labels(|sid| {
                            store_labels.get(&sid).cloned().unwrap_or_default()
                        });
                    }
                    sel.begin_round();
                    for (i, seen) in seen.iter_mut().enumerate() {
                        if i > 0 {
                            assert_eq!(errs[i - 1], "data_is_not_ready", "{id}");
                            sel.on_data_is_not_ready();
                        }
                        let t = sel
                            .next(|_| Liveness::Reachable)
                            .unwrap_or_else(|| panic!("{id}: attempt {i}: no replica"));
                        seen.insert(flags(&t));
                    }
                }
                assert_eq!(
                    seen, allowed,
                    "{id}: stale read attempts mismatch vs client-go"
                );
                continue;
            }
            let rr_kind = parse_rr(v["replica_read_type"].as_str().unwrap());
            let is_read = v["is_read_req"].as_bool().unwrap();
            let match_labels = parse_labels(v.get("match_labels").and_then(|x| x.as_array()));
            let rr = ReplicaRead {
                kind: rr_kind,
                match_labels,
            };
            let (region, store_labels) = build_region_and_labels(&v);

            match v["kind"].as_str().unwrap() {
                "replica_selection" => {
                    selection_count += 1;
                    let expected: std::collections::BTreeSet<(u64, bool)> = v["allowed_targets"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|t| {
                            (
                                t["store_id"].as_u64().unwrap(),
                                t["replica_read"].as_bool().unwrap(),
                            )
                        })
                        .collect();
                    let samples = if expected.len() > 1 { 150 } else { 1 };
                    let mut observed = std::collections::BTreeSet::new();
                    for _ in 0..samples {
                        let mut sel =
                            ReplicaSelector::new_with_mode(region.clone(), is_read, rr.clone());
                        if sel.needs_store_labels() {
                            sel.set_store_labels(|sid| {
                                store_labels.get(&sid).cloned().unwrap_or_default()
                            });
                        }
                        sel.begin_round();
                        let picked = sel
                            .next(|_| Liveness::Reachable)
                            .unwrap_or_else(|| panic!("{id}: expected a selected replica"));
                        observed.insert((picked.peer.store_id, picked.replica_read));
                    }
                    assert_eq!(
                        observed, expected,
                        "{id}: selected targets mismatch vs client-go"
                    );
                }
                "replica_failover" => {
                    failover_count += 1;
                    let exp_first = (
                        v["first_attempt"]["store_id"].as_u64().unwrap(),
                        v["first_attempt"]["replica_read"].as_bool().unwrap(),
                    );
                    let exp_second: std::collections::BTreeSet<(u64, bool)> = v["second_allowed"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|t| {
                            (
                                t["store_id"].as_u64().unwrap(),
                                t["replica_read"].as_bool().unwrap(),
                            )
                        })
                        .collect();
                    let exp_third = v.get("third_attempt").and_then(|t| {
                        t.as_object().map(|_| {
                            (
                                t["store_id"].as_u64().unwrap(),
                                t["replica_read"].as_bool().unwrap(),
                            )
                        })
                    });
                    let errs: Vec<&str> = v["injected_errors"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|e| e.as_str().unwrap())
                        .collect();

                    let samples = if exp_second.len() > 1 { 120 } else { 1 };
                    let mut seen_second = std::collections::BTreeSet::new();

                    for _ in 0..samples {
                        let mut sel =
                            ReplicaSelector::new_with_mode(region.clone(), is_read, rr.clone());
                        if sel.needs_store_labels() {
                            sel.set_store_labels(|sid| {
                                store_labels.get(&sid).cloned().unwrap_or_default()
                            });
                        }
                        sel.begin_round();
                        let first = sel.next(|_| Liveness::Reachable).unwrap();
                        assert_eq!(
                            (first.peer.store_id, first.replica_read),
                            exp_first,
                            "{id}: first attempt mismatch"
                        );

                        let apply_err = |sel: &mut ReplicaSelector, err_name: &str| match err_name {
                            "not_leader_hint_42" => {
                                sel.on_not_leader();
                                assert!(sel.switch_to_leader_mode_with_hint(&peer(102, 42)));
                            }
                            "not_leader_hint_43" => {
                                sel.on_not_leader();
                                assert!(sel.switch_to_leader_mode_with_hint(&peer(103, 43)));
                            }
                            "not_leader_nil" => {
                                sel.on_not_leader();
                            }
                            "deadline_exceeded" => {
                                sel.on_read_timeout();
                            }
                            "region_not_found" => {
                                assert!(
                                    sel.can_retry_leader_on_follower_error(|_| Liveness::Reachable)
                                );
                                sel.switch_to_leader_mode();
                            }
                            "flashback_in_progress" => {
                                assert!(sel.can_retry_leader_on_flashback(|_| Liveness::Reachable));
                                sel.switch_to_leader_mode();
                            }
                            "data_is_not_ready" => {
                                sel.on_data_is_not_ready();
                            }
                            other => panic!("{id}: unknown injected error {other}"),
                        };

                        apply_err(&mut sel, errs[0]);
                        let second = sel.next(|_| Liveness::Reachable).unwrap();
                        seen_second.insert((second.peer.store_id, second.replica_read));

                        if let Some(exp3) = exp_third {
                            apply_err(&mut sel, errs[1]);
                            let third = sel.next(|_| Liveness::Reachable).unwrap();
                            assert_eq!(
                                (third.peer.store_id, third.replica_read),
                                exp3,
                                "{id}: third attempt mismatch"
                            );
                        }
                    }

                    // Documented differences (specs/locate/spec.md §8):
                    // 1. When follower NotLeader carries a leader hint, client-go's
                    //    `nextForReplicaReadLeader` does not clear the sticky `req.ReplicaRead =
                    //    true` left by attempt 1, whereas client-rust freshly computes
                    //    `replica_read = false` when retrying the hinted leader.
                    // 2. Outside deadline failover, Leader-mode follower fallback scans voters
                    //    deterministically in region peer order rather than randomly among tied
                    //    followers; the selected peer must be in client-go's allowed set.
                    if id == "follower_not_leader_hint_43_switches_to_leader_mode" {
                        assert_eq!(
                            seen_second,
                            std::collections::BTreeSet::from([(43, false)]),
                            "{id}: expected hinted leader 43 with fresh replica_read=false"
                        );
                    } else if id == "leader_not_leader_nil_tries_follower" {
                        assert!(!seen_second.is_empty());
                        assert!(
                            seen_second.is_subset(&exp_second),
                            "{id}: observed {seen_second:?} not subset of client-go {exp_second:?}"
                        );
                    } else {
                        assert_eq!(
                            seen_second, exp_second,
                            "{id}: second attempt mismatch vs client-go"
                        );
                    }
                }
                other => panic!("unexpected vector kind: {other}"),
            }
        }
        assert_eq!(selection_count, 17, "expected 17 replica_selection vectors");
        assert_eq!(failover_count, 9, "expected 9 replica_failover vectors");
        assert_eq!(stale_count, 8, "expected 8 stale_read_sequence vectors");
    }

    fn learner(id: u64, store_id: u64) -> metapb::Peer {
        metapb::Peer {
            id,
            store_id,
            role: metapb::PeerRole::Learner as i32,
            ..Default::default()
        }
    }

    /// (store, replica_read, stale_read) of a selection.
    fn flags(target: &SelectedReplica) -> (u64, bool, bool) {
        (target.peer.store_id, target.replica_read, target.stale_read)
    }

    /// Leader 41 (zone z2), follower 44 (zone z1), learner 45 (zone z3).
    fn stale_region() -> RegionWithLeader {
        let p41 = peer(1, 41);
        region_with_peers(vec![p41.clone(), peer(2, 44), learner(3, 45)], Some(p41))
    }

    fn zone_of(store_id: StoreId) -> Vec<metapb::StoreLabel> {
        let zone = match store_id {
            44 => "z1",
            45 => "z3",
            _ => "z2",
        };
        vec![label("zone", zone)]
    }

    // client-go `replicaSelector.nextForReplicaReadMixed` (`replica_selector.go:167-213`) with
    // `isStaleRead`.
    #[test]
    fn stale_read_first_attempt_is_stale_on_leader_follower_or_learner() {
        let mut seen = HashSet::new();
        for _ in 0..256 {
            let mut selector = ReplicaSelector::new_with_stale_read(
                stale_region(),
                true,
                ReplicaRead::leader(),
                StaleSelect::Stale,
            );
            assert!(selector.is_stale_read());
            assert!(!selector.begin_round());
            let first = selector.next(|_| Liveness::Reachable).unwrap();
            // No labels: every store matches, so every target is a stale read.
            assert!(first.stale_read && !first.replica_read, "{first:?}");
            assert_eq!(first.is_fallback, first.peer.store_id != 41);
            seen.insert(first.peer.store_id);
            if seen.len() == 3 {
                break;
            }
        }
        assert_eq!(
            seen,
            HashSet::from([41, 44, 45]),
            "learners are candidates too"
        );
    }

    #[test]
    fn stale_read_data_is_not_ready_retries_leader_without_stale_then_replica_reads() {
        let closest = ReplicaRead::leader().with_match_labels(vec![label("zone", "z1")]);
        let mut selector =
            ReplicaSelector::new_with_stale_read(stale_region(), true, closest, StaleSelect::Stale);
        selector.set_store_labels(zone_of);
        assert!(!selector.begin_round());
        // 1st: the label-matching follower, as a stale read.
        let first = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!(flags(&first), (44, false, true));
        selector.on_data_is_not_ready();
        // 2nd: the leader, as a leader read (`stale_read` cleared).
        let second = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!(flags(&second), (41, false, false));
        assert!(!second.is_fallback);
        selector.on_data_is_not_ready();
        // 3rd: back to the Mixed scorer: the label-matching follower gets its second try
        // (`maxAttempt = 2` after `DataIsNotReady`), as a replica read.
        let third = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!(flags(&third), (44, true, false));
        // 4th: the learner, as a replica read; then nothing is left.
        let fourth = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!(flags(&fourth), (45, true, false));
        assert!(selector.next(|_| Liveness::Reachable).is_none());
    }

    #[test]
    fn stale_read_leader_tried_first_is_not_retried_on_the_second_attempt() {
        // A label-matching leader outranks the rest (`PreferLeader` with labels).
        let closest = ReplicaRead::leader().with_match_labels(vec![label("zone", "z2")]);
        let mut selector =
            ReplicaSelector::new_with_stale_read(stale_region(), true, closest, StaleSelect::Stale);
        selector.set_store_labels(zone_of);
        let first = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!(flags(&first), (41, false, true));
        selector.on_data_is_not_ready();
        // `!target.isExhausted(1, 0)` fails for the leader: a follower or learner, replica read.
        let second = selector.next(|_| Liveness::Reachable).unwrap();
        assert!(
            matches!(flags(&second), (44 | 45, true, false)),
            "{second:?}"
        );
    }

    #[test]
    fn stale_read_label_mismatched_follower_gets_a_replica_read() {
        // The leader is unreachable, the only candidates do not match the labels: the first
        // attempt is a replica read, not a stale read ("for compatible with old version").
        let closest = ReplicaRead::leader().with_match_labels(vec![label("zone", "z9")]);
        let mut selector =
            ReplicaSelector::new_with_stale_read(stale_region(), true, closest, StaleSelect::Stale);
        selector.set_store_labels(zone_of);
        let liveness = |store_id| {
            if store_id == 41 {
                Liveness::Unreachable
            } else {
                Liveness::Reachable
            }
        };
        let first = selector.next(liveness).unwrap();
        assert!(matches!(flags(&first), (44 | 45, true, false)), "{first:?}");
        // 2nd: the leader is not a candidate, the other non-leader peer, replica read.
        let second = selector.next(liveness).unwrap();
        assert!(
            matches!(flags(&second), (44 | 45, true, false)),
            "{second:?}"
        );
        assert_ne!(first.peer.store_id, second.peer.store_id);
    }

    #[test]
    fn stale_read_keeps_the_flag_after_switching_to_the_hinted_leader() {
        let closest = ReplicaRead::leader().with_match_labels(vec![label("zone", "z1")]);
        let mut selector =
            ReplicaSelector::new_with_stale_read(stale_region(), true, closest, StaleSelect::Stale);
        selector.set_store_labels(zone_of);
        let first = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!(flags(&first), (44, false, true));
        // `onNotLeader` with a hint: Leader mode, and `nextForReplicaReadLeader` leaves
        // `req.StaleRead` as it was.
        assert!(selector.switch_to_leader_mode_with_hint(&peer(1, 41)));
        let second = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!(flags(&second), (41, false, true));
    }

    #[test]
    fn stale_read_off_or_for_a_write_is_the_plain_selector() {
        for (mode, is_read_req) in [
            (StaleSelect::Off, true),
            (StaleSelect::Stale, false),
            (StaleSelect::Cleared, false),
        ] {
            let mut selector = ReplicaSelector::new_with_stale_read(
                stale_region(),
                is_read_req,
                ReplicaRead::mixed(),
                mode,
            );
            assert!(!selector.is_stale_read());
            let targets = drain_round(&mut selector, |_| Liveness::Reachable);
            assert!(targets.iter().all(|t| !t.stale_read));
            // Learners stay out of non-stale selection.
            assert!(targets.iter().all(|t| t.peer.store_id != 45));
        }
    }

    // client-go `nextForReplicaReadMixed` with `isStaleRead == false` and `ReplicaReadType =
    // Mixed`: the request a `Get` reuses after its `StaleRead` was cleared.
    #[test]
    fn cleared_stale_selector_is_a_mixed_replica_read_over_all_peers() {
        let closest = ReplicaRead::leader().with_match_labels(vec![label("zone", "z1")]);
        let mut selector = ReplicaSelector::new_with_stale_read(
            stale_region(),
            true,
            closest,
            StaleSelect::Cleared,
        );
        assert!(!selector.is_stale_read() && selector.has_stale_state());
        selector.set_store_labels(zone_of);
        let first = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!(flags(&first), (44, true, false));
        selector.on_data_is_not_ready();
        // No leader step on the 2nd attempt: the scorer again (44 has its DataIsNotReady retry).
        let second = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!(flags(&second), (44, true, false));
        // Learners are candidates, without labels every peer is.
        let mut seen = HashSet::new();
        for _ in 0..256 {
            let mut selector = ReplicaSelector::new_with_stale_read(
                stale_region(),
                true,
                ReplicaRead::leader(),
                StaleSelect::Cleared,
            );
            let t = selector.next(|_| Liveness::Reachable).unwrap();
            assert_eq!(t.replica_read, t.peer.store_id != 41);
            assert!(!t.stale_read);
            seen.insert(t.peer.store_id);
        }
        assert_eq!(seen, HashSet::from([41, 44, 45]));
    }

    #[test]
    fn stale_selector_after_a_lock_is_the_next_send_req_ctx_selector() {
        let closest = ReplicaRead::leader().with_match_labels(vec![label("zone", "z1")]);
        let mut selector =
            ReplicaSelector::new_with_stale_read(stale_region(), true, closest, StaleSelect::Stale);
        selector.set_store_labels(zone_of);
        assert_eq!(
            flags(&selector.next(|_| Liveness::Reachable).unwrap()),
            (44, false, true)
        );
        // The lock retry went to the leader as a leader read (`DisableStaleReadMeetLock`).
        selector.leave_stale_after_lock(ReplicaRead::leader(), Some(&peer(1, 41)));
        assert!(!selector.has_stale_state());
        assert!(selector
            .replicas
            .iter()
            .all(|r| r.labels == zone_of(r.peer.store_id)));
        assert_eq!(
            selector.current_selected().map(|t| flags(&t)),
            Some((41, false, false))
        );
        // A NotLeader without a hint from that leader: the voters, as client-go's Leader-mode
        // selector whose leader is marked `notLeader`.
        selector.on_not_leader();
        selector.begin_round();
        let next = selector.next(|_| Liveness::Reachable).unwrap();
        assert_eq!(flags(&next), (44, false, false));
    }
}
