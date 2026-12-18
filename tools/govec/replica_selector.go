package main

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/tikv/client-go/v2/config/retry"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/router"
	"github.com/tikv/pd/client/opt"
)

type labelKV struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type replicaStoreInput struct {
	StoreID  uint64    `json:"store_id"`
	PeerID   uint64    `json:"peer_id"`
	IsLeader bool      `json:"is_leader"`
	Labels   []labelKV `json:"labels,omitempty"`
	Learner  bool      `json:"learner,omitempty"`
}

type replicaTargetPair struct {
	StoreID     uint64 `json:"store_id"`
	ReplicaRead bool   `json:"replica_read"`
}

type replicaSelectionVec struct {
	Kind            string              `json:"kind"`
	ID              string              `json:"id"`
	Baseline        string              `json:"baseline"`
	ReplicaReadType string              `json:"replica_read_type"`
	IsReadReq       bool                `json:"is_read_req"`
	Stores          []replicaStoreInput `json:"stores"`
	MatchLabels     []labelKV           `json:"match_labels,omitempty"`
	AllowedTargets  []replicaTargetPair `json:"allowed_targets"`
}

type replicaFailoverAttempt struct {
	StoreID     uint64 `json:"store_id"`
	ReplicaRead bool   `json:"replica_read"`
	StaleRead   bool   `json:"stale_read,omitempty"`
}

type replicaFailoverVec struct {
	Kind               string                   `json:"kind"`
	ID                 string                   `json:"id"`
	Baseline           string                   `json:"baseline"`
	ReplicaReadType    string                   `json:"replica_read_type"`
	IsReadReq          bool                     `json:"is_read_req"`
	ShortReadTimeoutMs uint64                   `json:"short_read_timeout_ms,omitempty"`
	Stores             []replicaStoreInput      `json:"stores"`
	MatchLabels        []labelKV                `json:"match_labels,omitempty"`
	InjectedErrors     []string                 `json:"injected_errors"`
	FirstAttempt       replicaFailoverAttempt   `json:"first_attempt"`
	SecondAllowed      []replicaFailoverAttempt `json:"second_allowed,omitempty"`
	ThirdAttempt       *replicaFailoverAttempt  `json:"third_attempt,omitempty"`
	RegionInvalidated  bool                     `json:"region_invalidated"`
	ReturnedRegionErr  bool                     `json:"returned_region_err"`
}

type replicaMockPD struct {
	pd.Client
	region *router.Region
	stores map[uint64]*metapb.Store
}

func newReplicaMockPD(inputs []replicaStoreInput) *replicaMockPD {
	peers := make([]*metapb.Peer, 0, len(inputs))
	stores := make(map[uint64]*metapb.Store, len(inputs))
	var leader *metapb.Peer
	for _, s := range inputs {
		p := &metapb.Peer{Id: s.PeerID, StoreId: s.StoreID}
		if s.Learner {
			p.Role = metapb.PeerRole_Learner
		}
		peers = append(peers, p)
		if s.IsLeader {
			leader = p
		}
		pbLabels := make([]*metapb.StoreLabel, 0, len(s.Labels))
		for _, kv := range s.Labels {
			pbLabels = append(pbLabels, &metapb.StoreLabel{Key: kv.Key, Value: kv.Value})
		}
		stores[s.StoreID] = &metapb.Store{
			Id:      s.StoreID,
			Address: fmt.Sprintf("127.0.0.1:%d", 20100+s.StoreID),
			State:   metapb.StoreState_Up,
			Labels:  pbLabels,
		}
	}
	meta := &metapb.Region{
		Id:          1,
		RegionEpoch: &metapb.RegionEpoch{ConfVer: 1, Version: 1},
		Peers:       peers,
	}
	return &replicaMockPD{
		region: &router.Region{Meta: meta, Leader: leader},
		stores: stores,
	}
}

func (m *replicaMockPD) GetRegion(_ context.Context, _ []byte, _ ...opt.GetRegionOption) (*router.Region, error) {
	return m.region, nil
}
func (m *replicaMockPD) GetRegionByID(_ context.Context, _ uint64, _ ...opt.GetRegionOption) (*router.Region, error) {
	return m.region, nil
}
func (m *replicaMockPD) GetStore(_ context.Context, id uint64) (*metapb.Store, error) {
	return m.stores[id], nil
}
func (m *replicaMockPD) GetAllStores(_ context.Context, _ ...opt.GetStoreOption) ([]*metapb.Store, error) {
	out := make([]*metapb.Store, 0, len(m.stores))
	for _, s := range m.stores {
		out = append(out, s)
	}
	return out, nil
}
func (m *replicaMockPD) GetClusterID(_ context.Context) uint64 { return 1 }
func (m *replicaMockPD) Close()                                {}

type replicaMockKV struct {
	tikv.Client
	mu        sync.Mutex
	addrToID  map[string]uint64
	attempts  []replicaFailoverAttempt
	responses []func() (*tikvrpc.Response, error)
}

func (c *replicaMockKV) SendRequest(_ context.Context, addr string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
	c.mu.Lock()
	idx := len(c.attempts)
	c.attempts = append(c.attempts, replicaFailoverAttempt{
		StoreID:     c.addrToID[addr],
		ReplicaRead: req.ReplicaRead,
		StaleRead:   req.StaleRead,
	})
	var fn func() (*tikvrpc.Response, error)
	if idx < len(c.responses) {
		fn = c.responses[idx]
	}
	c.mu.Unlock()
	if fn != nil {
		return fn()
	}
	if req.Type == tikvrpc.CmdPrewrite {
		return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}}, nil
	}
	return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{Value: []byte("ok")}}, nil
}
func (c *replicaMockKV) Close() error                       { return nil }
func (c *replicaMockKV) CloseAddr(_ string) error           { return nil }
func (c *replicaMockKV) SetEventListener(_ tikv.ClientEventListener) {}

func parseReplicaReadType(name string) kv.ReplicaReadType {
	switch name {
	case "leader":
		return kv.ReplicaReadLeader
	case "follower":
		return kv.ReplicaReadFollower
	case "mixed":
		return kv.ReplicaReadMixed
	case "prefer_leader":
		return kv.ReplicaReadPreferLeader
	default:
		panic("unknown replica_read_type: " + name)
	}
}

func toPBLabels(in []labelKV) []*metapb.StoreLabel {
	if len(in) == 0 {
		return nil
	}
	out := make([]*metapb.StoreLabel, 0, len(in))
	for _, kv := range in {
		out = append(out, &metapb.StoreLabel{Key: kv.Key, Value: kv.Value})
	}
	return out
}

func makeReplicaReq(isRead bool, rrType kv.ReplicaReadType, shortTimeoutMs uint64) *tikvrpc.Request {
	var req *tikvrpc.Request
	if isRead {
		req = tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{
			Key:     []byte("k"),
			Version: 100,
		})
	} else {
		req = tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{
			PrimaryLock:  []byte("k"),
			StartVersion: 100,
		})
	}
	req.SetReplicaReadType(rrType)
	if shortTimeoutMs > 0 {
		req.MaxExecutionDurationMs = shortTimeoutMs
	}
	return req
}

func makeInjectedResponder(name string) func() (*tikvrpc.Response, error) {
	switch name {
	case "not_leader_hint_42":
		return func() (*tikvrpc.Response, error) {
			return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{RegionError: &errorpb.Error{
				NotLeader: &errorpb.NotLeader{RegionId: 1, Leader: &metapb.Peer{Id: 102, StoreId: 42}},
			}}}, nil
		}
	case "not_leader_hint_43":
		return func() (*tikvrpc.Response, error) {
			return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{RegionError: &errorpb.Error{
				NotLeader: &errorpb.NotLeader{RegionId: 1, Leader: &metapb.Peer{Id: 103, StoreId: 43}},
			}}}, nil
		}
	case "not_leader_nil":
		return func() (*tikvrpc.Response, error) {
			return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{RegionError: &errorpb.Error{
				NotLeader: &errorpb.NotLeader{RegionId: 1, Leader: nil},
			}}}, nil
		}
	case "deadline_exceeded":
		return func() (*tikvrpc.Response, error) {
			return nil, context.DeadlineExceeded
		}
	case "region_not_found":
		return func() (*tikvrpc.Response, error) {
			return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{RegionError: &errorpb.Error{
				RegionNotFound: &errorpb.RegionNotFound{RegionId: 1},
			}}}, nil
		}
	case "flashback_in_progress":
		return func() (*tikvrpc.Response, error) {
			return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{RegionError: &errorpb.Error{
				FlashbackInProgress: &errorpb.FlashbackInProgress{RegionId: 1, FlashbackStartTs: 50},
			}}}, nil
		}
	case "data_is_not_ready":
		return func() (*tikvrpc.Response, error) {
			return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{RegionError: &errorpb.Error{
				DataIsNotReady: &errorpb.DataIsNotReady{RegionId: 1, PeerId: 102, SafeTs: 10},
			}}}, nil
		}
	default:
		panic("unknown injected error: " + name)
	}
}

func sortTargets(m map[replicaTargetPair]struct{}) []replicaTargetPair {
	out := make([]replicaTargetPair, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].StoreID != out[j].StoreID {
			return out[i].StoreID < out[j].StoreID
		}
		return !out[i].ReplicaRead && out[j].ReplicaRead
	})
	return out
}

func sortFailoverAttempts(m map[replicaFailoverAttempt]struct{}) []replicaFailoverAttempt {
	out := make([]replicaFailoverAttempt, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].StoreID != out[j].StoreID {
			return out[i].StoreID < out[j].StoreID
		}
		if out[i].ReplicaRead != out[j].ReplicaRead {
			return !out[i].ReplicaRead
		}
		return !out[i].StaleRead && out[j].StaleRead
	})
	return out
}

func generateReplicaSelectorVectors() []any {
	storesDistinctZones := []replicaStoreInput{
		{StoreID: 41, PeerID: 101, IsLeader: true, Labels: []labelKV{{Key: "zone", Value: "z1"}, {Key: "rack", Value: "r1"}}},
		{StoreID: 42, PeerID: 102, IsLeader: false, Labels: []labelKV{{Key: "zone", Value: "z2"}, {Key: "rack", Value: "r2"}}},
		{StoreID: 43, PeerID: 103, IsLeader: false, Labels: []labelKV{{Key: "zone", Value: "z3"}, {Key: "rack", Value: "r3"}}},
	}
	storesSharedZ1 := []replicaStoreInput{
		{StoreID: 41, PeerID: 101, IsLeader: true, Labels: []labelKV{{Key: "zone", Value: "z1"}}},
		{StoreID: 42, PeerID: 102, IsLeader: false, Labels: []labelKV{{Key: "zone", Value: "z1"}}},
		{StoreID: 43, PeerID: 103, IsLeader: false, Labels: []labelKV{{Key: "zone", Value: "z3"}}},
	}
	storesTwoPeers := []replicaStoreInput{
		{StoreID: 41, PeerID: 101, IsLeader: true, Labels: []labelKV{{Key: "zone", Value: "z1"}}},
		{StoreID: 42, PeerID: 102, IsLeader: false, Labels: []labelKV{{Key: "zone", Value: "z2"}}},
	}

	type selCase struct {
		ID       string
		RRType   string
		IsRead   bool
		Stores   []replicaStoreInput
		Labels   []labelKV
		Samples  int
	}

	selCases := []selCase{
		{ID: "leader_read_no_labels", RRType: "leader", IsRead: true, Stores: storesDistinctZones, Samples: 1},
		{ID: "leader_write_no_labels", RRType: "leader", IsRead: false, Stores: storesDistinctZones, Samples: 1},
		{ID: "follower_read_no_labels", RRType: "follower", IsRead: true, Stores: storesDistinctZones, Samples: 120},
		{ID: "follower_read_match_s42", RRType: "follower", IsRead: true, Stores: storesDistinctZones, Labels: []labelKV{{Key: "zone", Value: "z2"}}, Samples: 1},
		{ID: "follower_read_match_s43", RRType: "follower", IsRead: true, Stores: storesDistinctZones, Labels: []labelKV{{Key: "zone", Value: "z3"}}, Samples: 1},
		{ID: "follower_read_match_leader_only", RRType: "follower", IsRead: true, Stores: storesDistinctZones, Labels: []labelKV{{Key: "zone", Value: "z1"}}, Samples: 1},
		{ID: "follower_read_match_multi_label_and", RRType: "follower", IsRead: true, Stores: storesDistinctZones, Labels: []labelKV{{Key: "zone", Value: "z2"}, {Key: "rack", Value: "r2"}}, Samples: 1},
		{ID: "follower_read_match_partial_mismatch", RRType: "follower", IsRead: true, Stores: storesDistinctZones, Labels: []labelKV{{Key: "zone", Value: "z2"}, {Key: "rack", Value: "r9"}}, Samples: 120},
		{ID: "follower_read_match_shared_z1_prefers_follower", RRType: "follower", IsRead: true, Stores: storesSharedZ1, Labels: []labelKV{{Key: "zone", Value: "z1"}}, Samples: 1},
		{ID: "mixed_read_no_labels", RRType: "mixed", IsRead: true, Stores: storesDistinctZones, Samples: 150},
		{ID: "mixed_read_match_follower_only", RRType: "mixed", IsRead: true, Stores: storesDistinctZones, Labels: []labelKV{{Key: "zone", Value: "z2"}}, Samples: 1},
		{ID: "mixed_read_match_shared_z1_prefers_leader", RRType: "mixed", IsRead: true, Stores: storesSharedZ1, Labels: []labelKV{{Key: "zone", Value: "z1"}}, Samples: 1},
		{ID: "mixed_read_match_none_prefers_leader", RRType: "mixed", IsRead: true, Stores: storesDistinctZones, Labels: []labelKV{{Key: "zone", Value: "z9"}}, Samples: 1},
		{ID: "prefer_leader_read_no_labels", RRType: "prefer_leader", IsRead: true, Stores: storesDistinctZones, Samples: 1},
		{ID: "prefer_leader_read_match_follower_only", RRType: "prefer_leader", IsRead: true, Stores: storesDistinctZones, Labels: []labelKV{{Key: "zone", Value: "z2"}}, Samples: 1},
		{ID: "prefer_leader_read_match_shared_z1", RRType: "prefer_leader", IsRead: true, Stores: storesSharedZ1, Labels: []labelKV{{Key: "zone", Value: "z1"}}, Samples: 1},
		{ID: "prefer_leader_read_match_none", RRType: "prefer_leader", IsRead: true, Stores: storesDistinctZones, Labels: []labelKV{{Key: "zone", Value: "z9"}}, Samples: 1},
	}

	var out []any
	for _, tc := range selCases {
		seen := make(map[replicaTargetPair]struct{})
		addrToID := make(map[string]uint64, len(tc.Stores))
		for _, s := range tc.Stores {
			addrToID[fmt.Sprintf("127.0.0.1:%d", 20100+s.StoreID)] = s.StoreID
		}
		var opts []tikv.StoreSelectorOption
		if len(tc.Labels) > 0 {
			opts = append(opts, tikv.WithMatchLabels(toPBLabels(tc.Labels)))
		}
		rrType := parseReplicaReadType(tc.RRType)

		pdCli := newReplicaMockPD(tc.Stores)
		cache := tikv.NewRegionCache(pdCli)
		bo := retry.NewBackofferWithVars(context.Background(), 20000, kv.NewVariables(nil))
		loc, err := cache.LocateKey(bo, []byte("k"))
		if err != nil {
			panic(fmt.Sprintf("%s: LocateKey: %v", tc.ID, err))
		}
		for i := 0; i < tc.Samples; i++ {
			kvCli := &replicaMockKV{addrToID: addrToID}
			sender := tikv.NewRegionRequestSender(cache, kvCli, noopReadTSValidator{})
			req := makeReplicaReq(tc.IsRead, rrType, 0)
			_, _, _, sendErr := sender.SendReqCtx(bo, req, loc.Region, time.Second, tikvrpc.TiKV, opts...)
			if sendErr != nil {
				panic(fmt.Sprintf("%s: SendReqCtx: %v", tc.ID, sendErr))
			}
			if len(kvCli.attempts) != 1 {
				panic(fmt.Sprintf("%s: expected 1 attempt, got %d", tc.ID, len(kvCli.attempts)))
			}
			seen[replicaTargetPair{
				StoreID:     kvCli.attempts[0].StoreID,
				ReplicaRead: kvCli.attempts[0].ReplicaRead,
			}] = struct{}{}
		}
		cache.Close()

		out = append(out, replicaSelectionVec{
			Kind:            "replica_selection",
			ID:              tc.ID,
			Baseline:        baselineCommit,
			ReplicaReadType: tc.RRType,
			IsReadReq:       tc.IsRead,
			Stores:          tc.Stores,
			MatchLabels:     tc.Labels,
			AllowedTargets:  sortTargets(seen),
		})
	}

	type failoverCase struct {
		ID             string
		RRType         string
		IsRead         bool
		ShortTimeoutMs uint64
		Stores         []replicaStoreInput
		Labels         []labelKV
		Errors         []string
		Samples        int
	}

	failoverCases := []failoverCase{
		{
			ID:      "leader_not_leader_hint_42",
			RRType:  "leader",
			IsRead:  true,
			Stores:  storesDistinctZones,
			Errors:  []string{"not_leader_hint_42"},
			Samples: 1,
		},
		{
			ID:      "leader_not_leader_nil_tries_follower",
			RRType:  "leader",
			IsRead:  true,
			Stores:  storesDistinctZones,
			Errors:  []string{"not_leader_nil"},
			Samples: 120,
		},
		{
			ID:             "leader_short_read_timeout_failover_sets_replica_read",
			RRType:         "leader",
			IsRead:         true,
			ShortTimeoutMs: 100,
			Stores:         storesDistinctZones,
			Errors:         []string{"deadline_exceeded"},
			Samples:        120,
		},
		{
			ID:      "follower_region_not_found_falls_back_to_leader",
			RRType:  "follower",
			IsRead:  true,
			Stores:  storesDistinctZones,
			Labels:  []labelKV{{Key: "zone", Value: "z2"}},
			Errors:  []string{"region_not_found"},
			Samples: 1,
		},
		{
			ID:      "follower_flashback_in_progress_falls_back_to_leader",
			RRType:  "follower",
			IsRead:  true,
			Stores:  storesDistinctZones,
			Labels:  []labelKV{{Key: "zone", Value: "z2"}},
			Errors:  []string{"flashback_in_progress"},
			Samples: 1,
		},
		{
			ID:      "follower_not_leader_hint_43_switches_to_leader_mode",
			RRType:  "follower",
			IsRead:  true,
			Stores:  storesDistinctZones,
			Labels:  []labelKV{{Key: "zone", Value: "z2"}},
			Errors:  []string{"not_leader_hint_43"},
			Samples: 1,
		},
		{
			ID:      "follower_all_followers_not_leader_falls_back_to_leader",
			RRType:  "follower",
			IsRead:  true,
			Stores:  storesTwoPeers,
			Errors:  []string{"not_leader_nil"},
			Samples: 1,
		},
		{
			ID:      "follower_data_is_not_ready_cascades_to_other_follower_then_leader",
			RRType:  "follower",
			IsRead:  true,
			Stores:  storesDistinctZones,
			Labels:  []labelKV{{Key: "zone", Value: "z2"}},
			Errors:  []string{"data_is_not_ready", "data_is_not_ready"},
			Samples: 1,
		},
		{
			ID:      "prefer_leader_not_leader_nil_tries_labeled_follower",
			RRType:  "prefer_leader",
			IsRead:  true,
			Stores:  storesTwoPeers,
			Errors:  []string{"not_leader_nil"},
			Samples: 1,
		},
	}

	for _, tc := range failoverCases {
		addrToID := make(map[string]uint64, len(tc.Stores))
		for _, s := range tc.Stores {
			addrToID[fmt.Sprintf("127.0.0.1:%d", 20100+s.StoreID)] = s.StoreID
		}
		var opts []tikv.StoreSelectorOption
		if len(tc.Labels) > 0 {
			opts = append(opts, tikv.WithMatchLabels(toPBLabels(tc.Labels)))
		}
		rrType := parseReplicaReadType(tc.RRType)

		var first replicaFailoverAttempt
		secondSet := make(map[replicaFailoverAttempt]struct{})
		var third *replicaFailoverAttempt
		var regionInvalidated bool
		var returnedRegionErr bool

		for i := 0; i < tc.Samples; i++ {
			pdCli := newReplicaMockPD(tc.Stores)
			cache := tikv.NewRegionCache(pdCli)
			bo := retry.NewBackofferWithVars(context.Background(), 20000, kv.NewVariables(nil))
			loc, err := cache.LocateKey(bo, []byte("k"))
			if err != nil {
				panic(fmt.Sprintf("%s: LocateKey: %v", tc.ID, err))
			}
			responders := make([]func() (*tikvrpc.Response, error), 0, len(tc.Errors))
			for _, e := range tc.Errors {
				responders = append(responders, makeInjectedResponder(e))
			}
			kvCli := &replicaMockKV{addrToID: addrToID, responses: responders}
			sender := tikv.NewRegionRequestSender(cache, kvCli, noopReadTSValidator{})
			req := makeReplicaReq(tc.IsRead, rrType, tc.ShortTimeoutMs)
			resp, _, _, sendErr := sender.SendReqCtx(bo, req, loc.Region, time.Second, tikvrpc.TiKV, opts...)
			if sendErr != nil {
				panic(fmt.Sprintf("%s: SendReqCtx: %v", tc.ID, sendErr))
			}
			if len(kvCli.attempts) < 1 {
				panic(fmt.Sprintf("%s: expected >=1 attempt", tc.ID))
			}
			first = kvCli.attempts[0]
			if len(kvCli.attempts) >= 2 {
				secondSet[kvCli.attempts[1]] = struct{}{}
			}
			if len(kvCli.attempts) >= 3 {
				a := kvCli.attempts[2]
				third = &a
			}
			regErr, _ := resp.GetRegionError()
			returnedRegionErr = regErr != nil
			regionInvalidated = cache.GetCachedRegionWithRLock(loc.Region) == nil
			cache.Close()
		}

		out = append(out, replicaFailoverVec{
			Kind:               "replica_failover",
			ID:                 tc.ID,
			Baseline:           baselineCommit,
			ReplicaReadType:    tc.RRType,
			IsReadReq:          tc.IsRead,
			ShortReadTimeoutMs: tc.ShortTimeoutMs,
			Stores:             tc.Stores,
			MatchLabels:        tc.Labels,
			InjectedErrors:     tc.Errors,
			FirstAttempt:       first,
			SecondAllowed:      sortFailoverAttempts(secondSet),
			ThirdAttempt:       third,
			RegionInvalidated:  regionInvalidated,
			ReturnedRegionErr:  returnedRegionErr,
		})
	}

	return append(out, generateStaleReadVectors(storesDistinctZones)...)
}

// staleReadVec: the attempts of one `SendReqCtx` of a stale read (`req.EnableStaleWithMixedReplicaRead()`,
// or with `meet_lock` also `req.DisableStaleReadMeetLock()`), as (store, replica_read, stale_read) per attempt.
// `allowed[i]` is every value attempt i took over the samples.
type staleReadVec struct {
	Kind           string                     `json:"kind"`
	ID             string                     `json:"id"`
	Baseline       string                     `json:"baseline"`
	MeetLock       bool                       `json:"meet_lock,omitempty"`
	Stores         []replicaStoreInput        `json:"stores"`
	MatchLabels    []labelKV                  `json:"match_labels,omitempty"`
	InjectedErrors []string                   `json:"injected_errors"`
	Allowed        [][]replicaFailoverAttempt `json:"allowed"`
}

func generateStaleReadVectors(storesDistinctZones []replicaStoreInput) []any {
	storesWithLearner := []replicaStoreInput{
		{StoreID: 41, PeerID: 101, IsLeader: true, Labels: []labelKV{{Key: "zone", Value: "z1"}}},
		{StoreID: 42, PeerID: 102, IsLeader: false, Labels: []labelKV{{Key: "zone", Value: "z2"}}},
		{StoreID: 44, PeerID: 104, IsLeader: false, Labels: []labelKV{{Key: "zone", Value: "z4"}}, Learner: true},
	}
	type staleCase struct {
		ID       string
		MeetLock bool
		Stores   []replicaStoreInput
		Labels   []labelKV
		Errors   []string
		Samples  int
	}
	cases := []staleCase{
		{ID: "stale_no_labels_any_peer", Stores: storesDistinctZones, Samples: 150},
		{ID: "stale_no_labels_learner_is_a_candidate", Stores: storesWithLearner, Samples: 150},
		{ID: "stale_match_follower_data_is_not_ready_then_leader", Stores: storesDistinctZones, Labels: []labelKV{{Key: "zone", Value: "z2"}}, Errors: []string{"data_is_not_ready"}, Samples: 1},
		{ID: "stale_match_follower_data_is_not_ready_twice", Stores: storesDistinctZones, Labels: []labelKV{{Key: "zone", Value: "z2"}}, Errors: []string{"data_is_not_ready", "data_is_not_ready"}, Samples: 1},
		{ID: "stale_match_leader_data_is_not_ready_then_replica_read", Stores: storesDistinctZones, Labels: []labelKV{{Key: "zone", Value: "z1"}}, Errors: []string{"data_is_not_ready"}, Samples: 120},
		{ID: "stale_match_none_prefers_leader", Stores: storesDistinctZones, Labels: []labelKV{{Key: "zone", Value: "z9"}}, Samples: 1},
		{ID: "stale_no_labels_data_is_not_ready_learner_then_leader", Stores: storesWithLearner, Labels: []labelKV{{Key: "zone", Value: "z4"}}, Errors: []string{"data_is_not_ready"}, Samples: 1},
		{ID: "stale_meet_lock_reads_leader", MeetLock: true, Stores: storesDistinctZones, Labels: []labelKV{{Key: "zone", Value: "z2"}}, Samples: 1},
	}

	var out []any
	for _, tc := range cases {
		addrToID := make(map[string]uint64, len(tc.Stores))
		for _, s := range tc.Stores {
			addrToID[fmt.Sprintf("127.0.0.1:%d", 20100+s.StoreID)] = s.StoreID
		}
		var opts []tikv.StoreSelectorOption
		if len(tc.Labels) > 0 {
			opts = append(opts, tikv.WithMatchLabels(toPBLabels(tc.Labels)))
		}
		seen := make([]map[replicaFailoverAttempt]struct{}, len(tc.Errors)+1)
		for i := range seen {
			seen[i] = make(map[replicaFailoverAttempt]struct{})
		}
		for i := 0; i < tc.Samples; i++ {
			pdCli := newReplicaMockPD(tc.Stores)
			cache := tikv.NewRegionCache(pdCli)
			bo := retry.NewBackofferWithVars(context.Background(), 20000, kv.NewVariables(nil))
			loc, err := cache.LocateKey(bo, []byte("k"))
			if err != nil {
				panic(fmt.Sprintf("%s: LocateKey: %v", tc.ID, err))
			}
			responders := make([]func() (*tikvrpc.Response, error), 0, len(tc.Errors))
			for _, e := range tc.Errors {
				responders = append(responders, makeInjectedResponder(e))
			}
			kvCli := &replicaMockKV{addrToID: addrToID, responses: responders}
			sender := tikv.NewRegionRequestSender(cache, kvCli, noopReadTSValidator{})
			req := makeReplicaReq(true, kv.ReplicaReadLeader, 0)
			req.EnableStaleWithMixedReplicaRead()
			if tc.MeetLock {
				req.DisableStaleReadMeetLock()
			}
			if _, _, _, err := sender.SendReqCtx(bo, req, loc.Region, time.Second, tikvrpc.TiKV, opts...); err != nil {
				panic(fmt.Sprintf("%s: SendReqCtx: %v", tc.ID, err))
			}
			if len(kvCli.attempts) != len(tc.Errors)+1 {
				panic(fmt.Sprintf("%s: expected %d attempts, got %d", tc.ID, len(tc.Errors)+1, len(kvCli.attempts)))
			}
			for j, a := range kvCli.attempts {
				seen[j][a] = struct{}{}
			}
			cache.Close()
		}
		allowed := make([][]replicaFailoverAttempt, len(seen))
		for j, m := range seen {
			allowed[j] = sortFailoverAttempts(m)
		}
		errs := tc.Errors
		if errs == nil {
			errs = []string{}
		}
		out = append(out, staleReadVec{
			Kind:           "stale_read_sequence",
			ID:             tc.ID,
			Baseline:       baselineCommit,
			MeetLock:       tc.MeetLock,
			Stores:         tc.Stores,
			MatchLabels:    tc.Labels,
			InjectedErrors: errs,
			Allowed:        allowed,
		})
	}
	return out
}
