package main

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/tikv/client-go/v2/config/retry"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// sendSequenceSamples is how often one case runs. `SendReqCtx` picks at random among equally good
// replicas, so a case can have several correct traces; with at most four equally likely ones, the
// chance to miss one in 200 runs is below 1e-24.
const sendSequenceSamples = 200

// sendAttempt is one RPC as TiKV sees it.
type sendAttempt struct {
	// Backoffs are the waits since the previous attempt, by backoff type.
	Backoffs    []string `json:"backoffs"`
	StoreID     uint64   `json:"store_id"`
	ReplicaRead bool     `json:"replica_read"`
	StaleRead   bool     `json:"stale_read"`
	IsRetry     bool     `json:"is_retry"`
	Reply       string   `json:"reply"`
}

// sendTrace is everything one `SendReqCtx` did.
type sendTrace struct {
	Attempts []sendAttempt `json:"attempts"`
	// BackoffsAtEnd are the waits after the last attempt.
	BackoffsAtEnd []string `json:"backoffs_at_end"`
	// Outcome is "ok", "region_error" (handed back to the caller), "pseudo_region_error" (an
	// empty EpochNotMatch no TiKV sent) or "error".
	Outcome string `json:"outcome"`
	Error   string `json:"error,omitempty"`
	// RegionCached tells if the next request finds the region in the cache.
	RegionCached bool `json:"region_cached"`
	// LeaderStoreID is the cached leader's store; 0 when the region is not cached.
	LeaderStoreID uint64 `json:"leader_store_id"`
}

type sendSequenceCase struct {
	ID     string
	RRType string
	// Stale sends a stale read (`EnableStaleWithMixedReplicaRead`).
	Stale          bool
	ShortTimeoutMs uint64
	Labels         []labelKV
	// Replies are given in order, whatever store is asked; "name*3" repeats one three times.
	// After the last one TiKV answers "ok".
	Replies []string
	// Liveness is what a health check of a store finds ("reachable" when absent).
	Liveness map[uint64]string
}

type sendSequenceVec struct {
	Kind            string              `json:"kind"`
	ID              string              `json:"id"`
	Baseline        string              `json:"baseline"`
	ReplicaReadType string              `json:"replica_read_type"`
	StaleRead       bool                `json:"stale_read"`
	ShortTimeoutMs  uint64              `json:"short_timeout_ms"`
	Stores          []replicaStoreInput `json:"stores"`
	MatchLabels     []labelKV           `json:"match_labels"`
	Replies         []string            `json:"replies"`
	Liveness        map[uint64]string   `json:"liveness"`
	// Traces are all the traces seen: the replay must produce one of them.
	Traces []sendTrace `json:"traces"`
}

func expandReplies(in []string) []string {
	out := make([]string, 0, len(in))
	for _, r := range in {
		name, n := r, 1
		if i := strings.IndexByte(r, '*'); i >= 0 {
			name = r[:i]
			if _, err := fmt.Sscanf(r[i+1:], "%d", &n); err != nil {
				panic(err)
			}
		}
		for ; n > 0; n-- {
			out = append(out, name)
		}
	}
	return out
}

// sendReply builds the reply `name`.
func sendReply(name string) (*tikvrpc.Response, error) {
	regionErr := func(e *errorpb.Error) (*tikvrpc.Response, error) {
		return &tikvrpc.Response{Resp: &coprocessor.Response{RegionError: e}}, nil
	}
	hint := func(peer, store uint64) (*tikvrpc.Response, error) {
		return regionErr(&errorpb.Error{NotLeader: &errorpb.NotLeader{
			RegionId: 1, Leader: &metapb.Peer{Id: peer, StoreId: store},
		}})
	}
	switch name {
	case "ok":
		return &tikvrpc.Response{Resp: &coprocessor.Response{Data: []byte("ok")}}, nil
	case "unavailable":
		return nil, status.Error(codes.Unavailable, "connection refused")
	case "invalid_argument":
		return nil, status.Error(codes.InvalidArgument, "bad request")
	case "resource_exhausted":
		return nil, status.Error(codes.ResourceExhausted, "message too large")
	case "grpc_canceled":
		return nil, status.Error(codes.Canceled, "canceled by keepalive")
	case "deadline_exceeded":
		return nil, context.DeadlineExceeded
	case "busy":
		return regionErr(&errorpb.Error{ServerIsBusy: &errorpb.ServerIsBusy{Reason: "busy"}})
	case "busy_with_wait":
		return regionErr(&errorpb.Error{ServerIsBusy: &errorpb.ServerIsBusy{Reason: "busy", EstimatedWaitMs: 500}})
	case "busy_deadline":
		return regionErr(&errorpb.Error{ServerIsBusy: &errorpb.ServerIsBusy{Reason: "deadline is exceeded"}})
	case "not_leader":
		return regionErr(&errorpb.Error{NotLeader: &errorpb.NotLeader{RegionId: 1}})
	case "not_leader_hint_41":
		return hint(101, 41)
	case "not_leader_hint_42":
		return hint(102, 42)
	case "not_leader_hint_unknown_peer":
		return hint(199, 99)
	case "region_not_found":
		return regionErr(&errorpb.Error{RegionNotFound: &errorpb.RegionNotFound{RegionId: 1}})
	case "stale_command":
		return regionErr(&errorpb.Error{StaleCommand: &errorpb.StaleCommand{}})
	case "epoch_not_match":
		return regionErr(&errorpb.Error{EpochNotMatch: &errorpb.EpochNotMatch{}})
	case "data_is_not_ready":
		return regionErr(&errorpb.Error{DataIsNotReady: &errorpb.DataIsNotReady{RegionId: 1}})
	case "read_index_not_ready":
		return regionErr(&errorpb.Error{ReadIndexNotReady: &errorpb.ReadIndexNotReady{RegionId: 1}})
	case "flashback_in_progress":
		return regionErr(&errorpb.Error{FlashbackInProgress: &errorpb.FlashbackInProgress{RegionId: 1, FlashbackStartTs: 50}})
	case "disk_full":
		return regionErr(&errorpb.Error{DiskFull: &errorpb.DiskFull{StoreId: []uint64{41}, Reason: "disk full"}})
	default:
		panic("unknown reply: " + name)
	}
}

// isEmptyEpochNotMatch is client-go's `IsFakeRegionError`, which is not exported to us.
func isEmptyEpochNotMatch(e *errorpb.Error) bool {
	return e.GetEpochNotMatch() != nil && len(e.GetEpochNotMatch().CurrentRegions) == 0
}

// newBackoffs lists the waits counted in `now` but not in `seen`, and brings `seen` up to date.
func newBackoffs(seen, now map[string]int) []string {
	out := []string{}
	for name, n := range now {
		for ; seen[name] < n; seen[name]++ {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

type sendSequenceKV struct {
	tikv.Client
	mu       sync.Mutex
	bo       *retry.Backoffer
	seen     map[string]int
	addrToID map[string]uint64
	replies  []string
	attempts []sendAttempt
}

func (c *sendSequenceKV) SendRequest(_ context.Context, addr string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	reply := "ok"
	if i := len(c.attempts); i < len(c.replies) {
		reply = c.replies[i]
	}
	c.attempts = append(c.attempts, sendAttempt{
		Backoffs:    newBackoffs(c.seen, c.bo.GetBackoffTimes()),
		StoreID:     c.addrToID[addr],
		ReplicaRead: req.ReplicaRead,
		StaleRead:   req.StaleRead,
		IsRetry:     req.IsRetryRequest,
		Reply:       reply,
	})
	return sendReply(reply)
}

func (c *sendSequenceKV) Close() error                                { return nil }
func (c *sendSequenceKV) CloseAddr(string) error                      { return nil }
func (c *sendSequenceKV) SetEventListener(_ tikv.ClientEventListener) {}

// sendSequenceAddr is the address of a store: without a port, because the failpoint
// `injectLiveness` splits its "addr:state" pairs at the colon.
func sendSequenceAddr(storeID uint64) string { return fmt.Sprintf("store%d", storeID) }

// runSendSequence does one `SendReqCtx` of a coprocessor request.
func runSendSequence(tc sendSequenceCase, stores []replicaStoreInput, replies []string) sendTrace {
	addrToID := make(map[string]uint64, len(stores))
	pdCli := newReplicaMockPD(stores)
	for id, s := range pdCli.stores {
		s.Address = sendSequenceAddr(id)
		addrToID[s.Address] = id
	}
	cache := tikv.NewRegionCache(pdCli)
	defer cache.Close()
	bo := retry.NewBackofferWithVars(context.Background(), 20000, kv.NewVariables(nil))
	loc, err := cache.LocateKey(bo, []byte("k"))
	if err != nil {
		panic(fmt.Sprintf("%s: LocateKey: %v", tc.ID, err))
	}
	kvCli := &sendSequenceKV{bo: bo, seen: map[string]int{}, addrToID: addrToID, replies: replies}
	sender := tikv.NewRegionRequestSender(cache, kvCli, noopReadTSValidator{})

	req := tikvrpc.NewRequest(tikvrpc.CmdCop, &coprocessor.Request{Tp: 103, StartTs: 100})
	req.SetReplicaReadType(parseReplicaReadType(tc.RRType))
	if tc.Stale {
		req.EnableStaleWithMixedReplicaRead()
	}
	req.MaxExecutionDurationMs = tc.ShortTimeoutMs
	var opts []tikv.StoreSelectorOption
	if len(tc.Labels) > 0 {
		opts = append(opts, tikv.WithMatchLabels(toPBLabels(tc.Labels)))
	}
	resp, _, _, sendErr := sender.SendReqCtx(bo, req, loc.Region, 60*time.Second, tikvrpc.TiKV, opts...)

	trace := sendTrace{
		Attempts:      kvCli.attempts,
		BackoffsAtEnd: newBackoffs(kvCli.seen, bo.GetBackoffTimes()),
		Outcome:       "ok",
	}
	if trace.Attempts == nil {
		trace.Attempts = []sendAttempt{}
	}
	if sendErr != nil {
		trace.Outcome, trace.Error = "error", sendErr.Error()
	} else if regionErr, err := resp.GetRegionError(); err != nil {
		panic(fmt.Sprintf("%s: GetRegionError: %v", tc.ID, err))
	} else if regionErr != nil {
		trace.Outcome = "region_error"
		last := ""
		if n := len(kvCli.attempts); n > 0 {
			last = kvCli.attempts[n-1].Reply
		}
		if isEmptyEpochNotMatch(regionErr) && last != "epoch_not_match" {
			trace.Outcome = "pseudo_region_error"
		}
	}
	if cache.TryLocateKey([]byte("k")) != nil {
		trace.RegionCached = true
		trace.LeaderStoreID = cache.GetCachedRegionWithRLock(loc.Region).GetLeaderStoreID()
	}
	return trace
}

func generateSendSequenceVectors() []any {
	stores := []replicaStoreInput{
		{StoreID: 41, PeerID: 101, IsLeader: true, Labels: []labelKV{{Key: "zone", Value: "z1"}}},
		{StoreID: 42, PeerID: 102, Labels: []labelKV{{Key: "zone", Value: "z2"}}},
		{StoreID: 43, PeerID: 103, Labels: []labelKV{{Key: "zone", Value: "z3"}}},
	}
	zone2 := []labelKV{{Key: "zone", Value: "z2"}}
	down := func(ids ...uint64) map[uint64]string {
		m := make(map[uint64]string, len(ids))
		for _, id := range ids {
			m[id] = "unreachable"
		}
		return m
	}
	cases := []sendSequenceCase{
		// Send errors.
		{ID: "leader_connection_error_store_alive", RRType: "leader", Replies: []string{"unavailable"}},
		{ID: "leader_connection_errors_store_alive_until_followers", RRType: "leader", Replies: []string{"unavailable*10"}},
		{ID: "leader_connection_error_store_down", RRType: "leader", Replies: []string{"unavailable"}, Liveness: down(41)},
		{ID: "leader_connection_error_liveness_unknown", RRType: "leader", Replies: []string{"unavailable"}, Liveness: map[uint64]string{41: "unknown"}},
		{ID: "all_stores_down", RRType: "leader", Replies: []string{"unavailable*3"}, Liveness: down(41, 42, 43)},
		{ID: "leader_timeout_store_alive", RRType: "leader", Replies: []string{"deadline_exceeded"}},
		{ID: "leader_timeout_store_down", RRType: "leader", Replies: []string{"deadline_exceeded"}, Liveness: down(41)},
		{ID: "leader_invalid_argument", RRType: "leader", Replies: []string{"invalid_argument"}},
		{ID: "leader_resource_exhausted", RRType: "leader", Replies: []string{"resource_exhausted*2"}},
		{ID: "leader_grpc_canceled", RRType: "leader", Replies: []string{"grpc_canceled"}},
		{ID: "leader_down_then_follower_not_leader", RRType: "leader", Replies: []string{"unavailable", "not_leader"}, Liveness: down(41)},
		{ID: "leader_down_then_follower_becomes_leader", RRType: "leader", Replies: []string{"unavailable", "not_leader_hint_42"}, Liveness: down(41)},
		{ID: "leader_down_then_hint_names_it_again", RRType: "leader", Replies: []string{"unavailable", "not_leader_hint_41"}, Liveness: down(41)},
		// Leader changes.
		{ID: "leader_change_then_connection_error", RRType: "leader", Replies: []string{"not_leader_hint_42", "unavailable"}},
		{ID: "leader_change_then_new_leader_down", RRType: "leader", Replies: []string{"not_leader_hint_42", "unavailable"}, Liveness: down(42)},
		{ID: "leader_change_and_back", RRType: "leader", Replies: []string{"not_leader_hint_42", "not_leader_hint_41"}},
		{ID: "election_no_leader_anywhere", RRType: "leader", Replies: []string{"not_leader*3"}},
		{ID: "leader_hint_unknown_peer", RRType: "leader", Replies: []string{"not_leader_hint_unknown_peer"}},
		{ID: "leader_change_then_busy", RRType: "leader", Replies: []string{"not_leader_hint_42", "busy"}},
		// Busy.
		{ID: "leader_busy_once", RRType: "leader", Replies: []string{"busy"}},
		{ID: "leader_busy_until_followers", RRType: "leader", Replies: []string{"busy*10"}},
		{ID: "leader_busy_all_replicas", RRType: "leader", Replies: []string{"busy*12"}},
		{ID: "leader_busy_with_wait", RRType: "leader", Replies: []string{"busy_with_wait*2"}},
		{ID: "leader_busy_then_connection_error_then_leader_change", RRType: "leader", Replies: []string{"busy", "unavailable", "not_leader_hint_42"}},
		// Region errors in a row.
		{ID: "leader_stale_command_until_followers", RRType: "leader", Replies: []string{"stale_command*10"}},
		{ID: "leader_stale_command_all_replicas", RRType: "leader", Replies: []string{"stale_command*12"}},
		{ID: "leader_connection_error_then_epoch_not_match", RRType: "leader", Replies: []string{"unavailable", "epoch_not_match"}},
		{ID: "leader_connection_error_then_region_not_found", RRType: "leader", Replies: []string{"unavailable", "region_not_found"}},
		{ID: "leader_disk_full_then_busy", RRType: "leader", Replies: []string{"disk_full", "busy"}},
		// The read's own timeout (`tikv_client_read_timeout`).
		{ID: "short_timeout_leader_then_ok", RRType: "leader", ShortTimeoutMs: 100, Replies: []string{"deadline_exceeded"}},
		{ID: "short_timeout_all_replicas", RRType: "leader", ShortTimeoutMs: 100, Replies: []string{"deadline_exceeded*3"}},
		{ID: "short_timeout_reported_by_tikv", RRType: "leader", ShortTimeoutMs: 100, Replies: []string{"busy_deadline", "deadline_exceeded"}},
		{ID: "short_timeout_then_connection_error", RRType: "leader", ShortTimeoutMs: 100, Replies: []string{"deadline_exceeded", "unavailable"}},
		{ID: "short_timeout_then_busy_followers", RRType: "leader", ShortTimeoutMs: 100, Replies: []string{"deadline_exceeded", "busy*2"}},
		{ID: "long_timeout_reported_by_tikv", RRType: "leader", Replies: []string{"busy_deadline"}},
		// Follower and mixed reads.
		{ID: "follower_connection_error_store_alive", RRType: "follower", Labels: zone2, Replies: []string{"unavailable"}},
		{ID: "follower_connection_error_store_down", RRType: "follower", Labels: zone2, Replies: []string{"unavailable"}, Liveness: down(42)},
		{ID: "follower_connection_errors_all_replicas", RRType: "follower", Labels: zone2, Replies: []string{"unavailable*3"}},
		{ID: "follower_busy_once", RRType: "follower", Labels: zone2, Replies: []string{"busy"}},
		{ID: "follower_busy_all_replicas", RRType: "follower", Labels: zone2, Replies: []string{"busy*3"}},
		{ID: "follower_busy_then_not_leader_hint", RRType: "follower", Labels: zone2, Replies: []string{"busy", "not_leader_hint_42"}},
		{ID: "follower_read_index_not_ready_twice", RRType: "follower", Labels: zone2, Replies: []string{"read_index_not_ready*2"}},
		{ID: "follower_region_not_found_then_leader_connection_error", RRType: "follower", Labels: zone2, Replies: []string{"region_not_found", "unavailable"}},
		{ID: "follower_region_not_found_then_leader_region_not_found", RRType: "follower", Labels: zone2, Replies: []string{"region_not_found*2"}},
		{ID: "follower_flashback_then_leader_flashback", RRType: "follower", Labels: zone2, Replies: []string{"flashback_in_progress*2"}},
		{ID: "mixed_connection_error_store_alive", RRType: "mixed", Labels: zone2, Replies: []string{"unavailable"}},
		{ID: "mixed_busy_then_connection_error", RRType: "mixed", Labels: zone2, Replies: []string{"busy", "unavailable"}},
		{ID: "prefer_leader_connection_error_store_alive", RRType: "prefer_leader", Replies: []string{"unavailable"}},
		{ID: "prefer_leader_busy", RRType: "prefer_leader", Replies: []string{"busy"}},
		// Stale reads.
		{ID: "stale_read_not_ready_then_leader_ok", RRType: "mixed", Stale: true, Labels: zone2, Replies: []string{"data_is_not_ready"}},
		{ID: "stale_read_not_ready_then_leader_connection_error", RRType: "mixed", Stale: true, Labels: zone2, Replies: []string{"data_is_not_ready", "unavailable"}},
		{ID: "stale_read_not_ready_then_leader_busy", RRType: "mixed", Stale: true, Labels: zone2, Replies: []string{"data_is_not_ready", "busy"}},
		{ID: "stale_read_connection_error_store_down", RRType: "mixed", Stale: true, Labels: zone2, Replies: []string{"unavailable"}, Liveness: down(42)},
	}

	const livenessFailpoint = "tikvclient/injectLiveness"
	out := make([]any, 0, len(cases))
	for _, tc := range cases {
		// "addr:state addr:state ...", every store named.
		states := make([]string, 0, len(stores))
		for _, s := range stores {
			state := "reachable"
			if v, ok := tc.Liveness[s.StoreID]; ok {
				state = v
			}
			states = append(states, sendSequenceAddr(s.StoreID)+":"+state)
		}
		if err := failpoint.Enable(livenessFailpoint, fmt.Sprintf("return(%q)", strings.Join(states, " "))); err != nil {
			panic(err)
		}

		replies := expandReplies(tc.Replies)
		seen := map[string]sendTrace{}
		for i := 0; i < sendSequenceSamples; i++ {
			trace := runSendSequence(tc, stores, replies)
			key, err := json.Marshal(trace)
			if err != nil {
				panic(err)
			}
			seen[string(key)] = trace
		}
		keys := make([]string, 0, len(seen))
		for k := range seen {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		traces := make([]sendTrace, 0, len(keys))
		for _, k := range keys {
			traces = append(traces, seen[k])
		}
		liveness := tc.Liveness
		if liveness == nil {
			liveness = map[uint64]string{}
		}
		out = append(out, sendSequenceVec{
			Kind: "send_sequence", ID: tc.ID, Baseline: baselineCommit,
			ReplicaReadType: tc.RRType, StaleRead: tc.Stale, ShortTimeoutMs: tc.ShortTimeoutMs,
			Stores: stores, MatchLabels: tc.Labels, Replies: replies, Liveness: liveness,
			Traces: traces,
		})
	}
	if err := failpoint.Disable(livenessFailpoint); err != nil {
		panic(err)
	}
	return out
}
