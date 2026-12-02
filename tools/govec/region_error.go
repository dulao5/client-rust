package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/tikv/client-go/v2/config/retry"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/router"
	"github.com/tikv/pd/client/opt"
)

type regionErrorCase struct {
	ID  string
	Err *errorpb.Error
}

type regionErrorVec struct {
	Kind                   string         `json:"kind"`
	ID                     string         `json:"id"`
	Baseline               string         `json:"baseline"`
	AttemptsInSender       int            `json:"attempts_in_sender"`
	ReturnedRegionErr      bool           `json:"returned_region_err"`
	TerminalError          bool           `json:"terminal_error"`
	TerminalErrorMsg       string         `json:"terminal_error_msg,omitempty"`
	RegionCacheInvalidated bool           `json:"region_cache_invalidated"`
	SecondAttemptAddr      string         `json:"second_attempt_addr,omitempty"`
	StoreAddrClosed        bool           `json:"store_addr_closed"`
	BackoffTimes           map[string]int `json:"backoff_times"`
}

// minimalPDClient backs tikv.NewRegionCache with a single 2-peer region (id=1, stores 41 & 42).
type minimalPDClient struct {
	pd.Client
	region         *router.Region
	stores         map[uint64]*metapb.Store
	getRegionCalls atomic.Int32
}

func newMinimalPDClient() *minimalPDClient {
	p1 := &metapb.Peer{Id: 101, StoreId: 41}
	p2 := &metapb.Peer{Id: 102, StoreId: 42}
	meta := &metapb.Region{
		Id:          1,
		StartKey:    nil,
		EndKey:      nil,
		RegionEpoch: &metapb.RegionEpoch{ConfVer: 1, Version: 1},
		Peers:       []*metapb.Peer{p1, p2},
	}
	return &minimalPDClient{
		region: &router.Region{Meta: meta, Leader: p1},
		stores: map[uint64]*metapb.Store{
			41: {Id: 41, Address: "127.0.0.1:20161", State: metapb.StoreState_Up},
			42: {Id: 42, Address: "127.0.0.1:20162", State: metapb.StoreState_Up},
		},
	}
}

func (m *minimalPDClient) GetRegion(_ context.Context, _ []byte, _ ...opt.GetRegionOption) (*router.Region, error) {
	m.getRegionCalls.Add(1)
	return m.region, nil
}

func (m *minimalPDClient) GetRegionByID(_ context.Context, _ uint64, _ ...opt.GetRegionOption) (*router.Region, error) {
	m.getRegionCalls.Add(1)
	return m.region, nil
}

func (m *minimalPDClient) GetStore(_ context.Context, storeID uint64) (*metapb.Store, error) {
	return m.stores[storeID], nil
}

func (m *minimalPDClient) GetAllStores(_ context.Context, _ ...opt.GetStoreOption) ([]*metapb.Store, error) {
	out := make([]*metapb.Store, 0, len(m.stores))
	for _, s := range m.stores {
		out = append(out, s)
	}
	return out, nil
}

func (m *minimalPDClient) GetClusterID(_ context.Context) uint64 { return 1 }

func (m *minimalPDClient) Close() {}

type mockTiKVClient struct {
	tikv.Client
	mu          sync.Mutex
	injectedErr *errorpb.Error
	attempts    atomic.Int32
	addrs       []string
	closedAddrs []string
}

func (c *mockTiKVClient) SendRequest(_ context.Context, addr string, _ *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
	c.mu.Lock()
	c.addrs = append(c.addrs, addr)
	c.mu.Unlock()
	n := c.attempts.Add(1)
	if n == 1 {
		return &tikvrpc.Response{
			Resp: &kvrpcpb.GetResponse{RegionError: c.injectedErr},
		}, nil
	}
	return &tikvrpc.Response{
		Resp: &kvrpcpb.GetResponse{Value: []byte("ok")},
	}, nil
}

func (c *mockTiKVClient) Close() error { return nil }

func (c *mockTiKVClient) CloseAddr(addr string) error {
	c.mu.Lock()
	c.closedAddrs = append(c.closedAddrs, addr)
	c.mu.Unlock()
	return nil
}

func (c *mockTiKVClient) SetEventListener(_ tikv.ClientEventListener) {}

type noopReadTSValidator struct{}

func (noopReadTSValidator) ValidateReadTS(_ context.Context, _ uint64, _ bool, _ *oracle.Option) error {
	return nil
}

func generateRegionErrorVectors() []any {
	splitLeft := &metapb.Region{
		Id:          1,
		StartKey:    nil,
		EndKey:      []byte("m"),
		RegionEpoch: &metapb.RegionEpoch{ConfVer: 1, Version: 2},
		Peers: []*metapb.Peer{
			{Id: 101, StoreId: 41},
			{Id: 102, StoreId: 42},
		},
	}
	splitRight := &metapb.Region{
		Id:          2,
		StartKey:    []byte("m"),
		EndKey:      nil,
		RegionEpoch: &metapb.RegionEpoch{ConfVer: 1, Version: 2},
		Peers: []*metapb.Peer{
			{Id: 201, StoreId: 41},
			{Id: 202, StoreId: 42},
		},
	}

	cases := []regionErrorCase{
		{
			ID: "not_leader_with_hint",
			Err: &errorpb.Error{
				NotLeader: &errorpb.NotLeader{
					RegionId: 1,
					Leader:   &metapb.Peer{Id: 102, StoreId: 42},
				},
			},
		},
		{
			ID: "not_leader_without_hint",
			Err: &errorpb.Error{
				NotLeader: &errorpb.NotLeader{RegionId: 1, Leader: nil},
			},
		},
		{
			ID:  "region_not_found",
			Err: &errorpb.Error{RegionNotFound: &errorpb.RegionNotFound{RegionId: 1}},
		},
		{
			ID:  "key_not_in_region",
			Err: &errorpb.Error{KeyNotInRegion: &errorpb.KeyNotInRegion{Key: []byte("a"), RegionId: 1}},
		},
		{
			ID: "epoch_not_match_with_current_regions",
			Err: &errorpb.Error{
				EpochNotMatch: &errorpb.EpochNotMatch{
					CurrentRegions: []*metapb.Region{splitLeft, splitRight},
				},
			},
		},
		{
			ID: "epoch_not_match_empty",
			Err: &errorpb.Error{
				EpochNotMatch: &errorpb.EpochNotMatch{},
			},
		},
		{
			ID:  "server_is_busy_zero_wait",
			Err: &errorpb.Error{ServerIsBusy: &errorpb.ServerIsBusy{Reason: "busy", EstimatedWaitMs: 0}},
		},
		{
			ID:  "server_is_busy_with_wait",
			Err: &errorpb.Error{ServerIsBusy: &errorpb.ServerIsBusy{Reason: "busy", EstimatedWaitMs: 500}},
		},
		{
			ID:  "stale_command",
			Err: &errorpb.Error{StaleCommand: &errorpb.StaleCommand{}},
		},
		{
			ID:  "store_not_match",
			Err: &errorpb.Error{StoreNotMatch: &errorpb.StoreNotMatch{RequestStoreId: 41, ActualStoreId: 99}},
		},
		{
			ID:  "raft_entry_too_large",
			Err: &errorpb.Error{RaftEntryTooLarge: &errorpb.RaftEntryTooLarge{RegionId: 1, EntrySize: 9999999}},
		},
		{
			ID:  "max_timestamp_not_synced",
			Err: &errorpb.Error{MaxTimestampNotSynced: &errorpb.MaxTimestampNotSynced{}},
		},
		{
			ID:  "read_index_not_ready",
			Err: &errorpb.Error{ReadIndexNotReady: &errorpb.ReadIndexNotReady{RegionId: 1}},
		},
		{
			ID:  "proposal_in_merging_mode",
			Err: &errorpb.Error{ProposalInMergingMode: &errorpb.ProposalInMergingMode{RegionId: 1}},
		},
		{
			ID:  "data_is_not_ready",
			Err: &errorpb.Error{DataIsNotReady: &errorpb.DataIsNotReady{RegionId: 1, PeerId: 101, SafeTs: 10}},
		},
		{
			ID:  "region_not_initialized",
			Err: &errorpb.Error{RegionNotInitialized: &errorpb.RegionNotInitialized{RegionId: 1}},
		},
		{
			ID:  "disk_full",
			Err: &errorpb.Error{DiskFull: &errorpb.DiskFull{StoreId: []uint64{41}, Reason: "disk full"}},
		},
		{
			ID:  "recovery_in_progress",
			Err: &errorpb.Error{RecoveryInProgress: &errorpb.RecoveryInProgress{RegionId: 1}},
		},
		{
			ID:  "flashback_in_progress",
			Err: &errorpb.Error{FlashbackInProgress: &errorpb.FlashbackInProgress{RegionId: 1, FlashbackStartTs: 100}},
		},
		{
			ID:  "flashback_not_prepared",
			Err: &errorpb.Error{FlashbackNotPrepared: &errorpb.FlashbackNotPrepared{RegionId: 1}},
		},
		{
			ID:  "is_witness",
			Err: &errorpb.Error{IsWitness: &errorpb.IsWitness{RegionId: 1}},
		},
		{
			ID:  "mismatch_peer_id",
			Err: &errorpb.Error{MismatchPeerId: &errorpb.MismatchPeerId{RequestPeerId: 101, StorePeerId: 999}},
		},
	}

	var out []any
	for _, tc := range cases {
		pdCli := newMinimalPDClient()
		cache := tikv.NewRegionCache(pdCli)
		bo := retry.NewBackofferWithVars(context.Background(), 20000, kv.NewVariables(nil))
		loc, err := cache.LocateKey(bo, []byte("a"))
		if err != nil {
			panic(fmt.Sprintf("%s: LocateKey: %v", tc.ID, err))
		}
		callsBefore := pdCli.getRegionCalls.Load()
		kvCli := &mockTiKVClient{injectedErr: tc.Err}
		sender := tikv.NewRegionRequestSender(cache, kvCli, noopReadTSValidator{})

		req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{
			Key:     []byte("a"),
			Version: 100,
		})
		resp, _, _, sendErr := sender.SendReqCtx(bo, req, loc.Region, time.Second, tikvrpc.TiKV)

		var returnedRegionErr bool
		if resp != nil {
			if re, _ := resp.GetRegionError(); re != nil {
				returnedRegionErr = true
			}
		}

		// Probe whether the region cache entry for "a" was invalidated (causing a PD reload).
		_, _ = cache.LocateKey(retry.NewBackofferWithVars(context.Background(), 5000, kv.NewVariables(nil)), []byte("a"))
		invalidated := pdCli.getRegionCalls.Load() > callsBefore

		var secondAddr string
		if len(kvCli.addrs) >= 2 {
			secondAddr = kvCli.addrs[1]
		}

		backoffTimes := bo.GetBackoffTimes()
		if backoffTimes == nil {
			backoffTimes = map[string]int{}
		}

		vec := regionErrorVec{
			Kind:                   "region_error_classification",
			ID:                     tc.ID,
			Baseline:               baselineCommit,
			AttemptsInSender:       int(kvCli.attempts.Load()),
			ReturnedRegionErr:      returnedRegionErr,
			TerminalError:          sendErr != nil,
			RegionCacheInvalidated: invalidated,
			SecondAttemptAddr:      secondAddr,
			StoreAddrClosed:        len(kvCli.closedAddrs) > 0,
			BackoffTimes:           backoffTimes,
		}
		if sendErr != nil {
			vec.TerminalErrorMsg = sendErr.Error()
		}
		out = append(out, vec)
		cache.Close()
	}
	return out
}
