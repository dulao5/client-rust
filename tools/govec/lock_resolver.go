package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/tikv/client-go/v2/config/retry"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv/txnlock"
)

type lockSpec struct {
	Key            string `json:"key_hex"`
	Primary        string `json:"primary_hex"`
	TxnID          uint64 `json:"txn_id"`
	TTL            uint64 `json:"ttl"`
	TxnSize        uint64 `json:"txn_size"`
	LockType       string `json:"lock_type"`
	UseAsyncCommit bool   `json:"use_async_commit"`
	MinCommitTS    uint64 `json:"min_commit_ts,omitempty"`
}

type checkTxnStatusMockResp struct {
	LockTTL          uint64   `json:"lock_ttl,omitempty"`
	CommitVersion    uint64   `json:"commit_version,omitempty"`
	Action           string   `json:"action,omitempty"`
	PrimaryAsync     bool     `json:"primary_async,omitempty"`
	PrimaryMinCommit uint64   `json:"primary_min_commit_ts,omitempty"`
	SecondariesHex   []string `json:"secondaries_hex,omitempty"`
	KeyErrKind       string   `json:"key_err_kind,omitempty"`
}

type checkSecondaryMockResp struct {
	Locks    []lockSpec `json:"locks,omitempty"`
	CommitTS uint64     `json:"commit_ts,omitempty"`
}

type lockResolverVec struct {
	Kind                     string                   `json:"kind"`
	ID                       string                   `json:"id"`
	Baseline                 string                   `json:"baseline"`
	ForRead                  bool                     `json:"for_read"`
	NowPhysicalMs            int64                    `json:"now_physical_ms"`
	CallerStartTS            uint64                   `json:"caller_start_ts"`
	Locks                    []lockSpec               `json:"locks"`
	CheckTxnStatusResps      []checkTxnStatusMockResp `json:"check_txn_status_resps,omitempty"`
	CheckSecondaryResp       *checkSecondaryMockResp  `json:"check_secondary_resp,omitempty"`
	ResultTTL                int64                    `json:"result_ttl"`
	IgnoreLocks              []uint64                 `json:"ignore_locks"`
	AccessLocks              []uint64                 `json:"access_locks"`
	ExpectErr                bool                     `json:"expect_err"`
	CheckTxnStatusCalls      int                      `json:"check_txn_status_calls"`
	CheckTxnStatusMaxCurrTS  bool                     `json:"check_txn_status_max_current_ts,omitempty"`
	CheckTxnStatusForceSync  bool                     `json:"check_txn_status_force_sync,omitempty"`
	CheckTxnStatusRollbackNE bool                     `json:"check_txn_status_rollback_if_not_exist,omitempty"`
	CheckSecondaryCalls      int                      `json:"check_secondary_calls"`
	PessimisticRollbackCalls int                      `json:"pessimistic_rollback_calls"`
	ResolveLockCalls         int                      `json:"resolve_lock_calls,omitempty"`
	ResolveLockCommitVersion uint64                   `json:"resolve_lock_commit_version,omitempty"`
}

type fixedLockOracle struct {
	oracle.Oracle
	nowPhysicalMs int64
}

func (o *fixedLockOracle) GetLowResolutionTimestamp(_ context.Context, _ *oracle.Option) (uint64, error) {
	return oracle.ComposeTS(o.nowPhysicalMs, 0), nil
}

func (o *fixedLockOracle) UntilExpired(lockTimeStamp uint64, TTL uint64, _ *oracle.Option) int64 {
	return oracle.ExtractPhysical(lockTimeStamp) + int64(TTL) - o.nowPhysicalMs
}

func (o *fixedLockOracle) IsExpired(lockTimestamp uint64, TTL uint64, opt *oracle.Option) bool {
	return o.UntilExpired(lockTimestamp, TTL, opt) <= 0
}

type mockLockStorage struct {
	cache   *tikv.RegionCache
	ora     oracle.Oracle
	mu      sync.Mutex
	ctsSeq  []checkTxnStatusMockResp
	secResp *checkSecondaryMockResp

	ctsCalls       int
	ctsMaxCurrTS   bool
	ctsForceSync   bool
	ctsRollbackNE  bool
	secCalls       int
	pessRBCalls    int
	resolveCalls   int
	resolveCommitV uint64
}

func (s *mockLockStorage) GetRegionCache() *tikv.RegionCache { return s.cache }
func (s *mockLockStorage) GetOracle() oracle.Oracle          { return s.ora }

func parseOp(name string) kvrpcpb.Op {
	switch name {
	case "Put":
		return kvrpcpb.Op_Put
	case "Lock":
		return kvrpcpb.Op_Lock
	case "PessimisticLock":
		return kvrpcpb.Op_PessimisticLock
	case "SharedLock":
		return kvrpcpb.Op_SharedLock
	case "SharedPessimisticLock":
		return kvrpcpb.Op_SharedPessimisticLock
	default:
		panic("unknown Op: " + name)
	}
}

func parseAction(name string) kvrpcpb.Action {
	switch name {
	case "", "NoAction":
		return kvrpcpb.Action_NoAction
	case "TTLExpireRollback":
		return kvrpcpb.Action_TTLExpireRollback
	case "LockNotExistRollback":
		return kvrpcpb.Action_LockNotExistRollback
	case "MinCommitTSPushed":
		return kvrpcpb.Action_MinCommitTSPushed
	case "TTLExpirePessimisticRollback":
		return kvrpcpb.Action_TTLExpirePessimisticRollback
	case "LockNotExistDoNothing":
		return kvrpcpb.Action_LockNotExistDoNothing
	default:
		panic("unknown Action: " + name)
	}
}

func decodeHex(h string) []byte {
	b, err := hex.DecodeString(h)
	if err != nil {
		panic(err)
	}
	return b
}

func (s *mockLockStorage) SendReq(_ *retry.Backoffer, req *tikvrpc.Request, _ tikv.RegionVerID, _ time.Duration) (*tikvrpc.Response, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch req.Type {
	case tikvrpc.CmdCheckTxnStatus:
		cr := req.CheckTxnStatus()
		idx := s.ctsCalls
		s.ctsCalls++
		if cr.CurrentTs == math.MaxUint64 {
			s.ctsMaxCurrTS = true
		}
		if cr.ForceSyncCommit {
			s.ctsForceSync = true
		}
		if cr.RollbackIfNotExist {
			s.ctsRollbackNE = true
		}
		var spec checkTxnStatusMockResp
		if idx < len(s.ctsSeq) {
			spec = s.ctsSeq[idx]
		} else if len(s.ctsSeq) > 0 {
			spec = s.ctsSeq[len(s.ctsSeq)-1]
		}
		resp := &kvrpcpb.CheckTxnStatusResponse{
			LockTtl:       spec.LockTTL,
			CommitVersion: spec.CommitVersion,
			Action:        parseAction(spec.Action),
		}
		switch spec.KeyErrKind {
		case "txn_not_found":
			resp.Error = &kvrpcpb.KeyError{
				TxnNotFound: &kvrpcpb.TxnNotFound{StartTs: cr.LockTs, PrimaryKey: cr.PrimaryKey},
			}
		case "primary_mismatch":
			resp.Error = &kvrpcpb.KeyError{
				PrimaryMismatch: &kvrpcpb.PrimaryMismatch{
					LockInfo: &kvrpcpb.LockInfo{Key: cr.PrimaryKey, LockVersion: cr.LockTs},
				},
			}
		}
		if spec.PrimaryAsync || len(spec.SecondariesHex) > 0 {
			secs := make([][]byte, 0, len(spec.SecondariesHex))
			for _, h := range spec.SecondariesHex {
				secs = append(secs, decodeHex(h))
			}
			resp.LockInfo = &kvrpcpb.LockInfo{
				Key:            cr.PrimaryKey,
				PrimaryLock:    cr.PrimaryKey,
				LockVersion:    cr.LockTs,
				LockTtl:        spec.LockTTL,
				UseAsyncCommit: spec.PrimaryAsync,
				MinCommitTs:    spec.PrimaryMinCommit,
				Secondaries:    secs,
			}
		}
		return &tikvrpc.Response{Resp: resp}, nil

	case tikvrpc.CmdCheckSecondaryLocks:
		s.secCalls++
		resp := &kvrpcpb.CheckSecondaryLocksResponse{}
		if s.secResp != nil {
			resp.CommitTs = s.secResp.CommitTS
			for _, l := range s.secResp.Locks {
				resp.Locks = append(resp.Locks, &kvrpcpb.LockInfo{
					Key:            decodeHex(l.Key),
					PrimaryLock:    decodeHex(l.Primary),
					LockVersion:    l.TxnID,
					LockTtl:        l.TTL,
					LockType:       parseOp(l.LockType),
					UseAsyncCommit: l.UseAsyncCommit,
					MinCommitTs:    l.MinCommitTS,
				})
			}
		}
		return &tikvrpc.Response{Resp: resp}, nil

	case tikvrpc.CmdPessimisticRollback:
		s.pessRBCalls++
		return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil

	case tikvrpc.CmdResolveLock:
		rr := req.ResolveLock()
		s.resolveCalls++
		s.resolveCommitV = rr.CommitVersion
		return &tikvrpc.Response{Resp: &kvrpcpb.ResolveLockResponse{}}, nil

	default:
		panic(fmt.Sprintf("unexpected req type: %v", req.Type))
	}
}

func generateLockResolverVectors() []any {
	const nowMs int64 = 10000
	ts := func(physMs int64, logical int64) uint64 {
		return oracle.ComposeTS(physMs, logical)
	}
	callerTS := ts(nowMs, 10)
	lockTSExpired := ts(nowMs-5000, 1) // 5000ms ago
	lockTSLive := ts(nowMs-500, 1)     // 500ms ago
	lockTSLive2 := ts(nowMs-2200, 1)   // 2200ms ago (expires in 800ms for ttl=3000)
	commitBefore := ts(nowMs-100, 1)
	commitAfter := ts(nowMs+100, 1)

	pkHex := hex.EncodeToString([]byte("pk"))
	k1Hex := hex.EncodeToString([]byte("k1"))
	k2Hex := hex.EncodeToString([]byte("k2"))

	type lrCase struct {
		ID      string
		ForRead bool
		Locks   []lockSpec
		CTS     []checkTxnStatusMockResp
		Sec     *checkSecondaryMockResp
	}

	cases := []lrCase{
		// --- ForRead = true ---
		{
			ID:      "read_committed_before_caller",
			ForRead: true,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, TxnSize: 10, LockType: "Put"}},
			CTS:     []checkTxnStatusMockResp{{CommitVersion: commitBefore}},
		},
		{
			ID:      "read_committed_equal_caller",
			ForRead: true,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, TxnSize: 10, LockType: "Put"}},
			CTS:     []checkTxnStatusMockResp{{CommitVersion: callerTS}},
		},
		{
			ID:      "read_committed_after_caller",
			ForRead: true,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, TxnSize: 10, LockType: "Put"}},
			CTS:     []checkTxnStatusMockResp{{CommitVersion: commitAfter}},
		},
		{
			ID:      "read_rolled_back_no_action",
			ForRead: true,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, TxnSize: 10, LockType: "Put"}},
			CTS:     []checkTxnStatusMockResp{{Action: "NoAction"}},
		},
		{
			ID:      "read_rolled_back_ttl_expire",
			ForRead: true,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, TxnSize: 10, LockType: "Put"}},
			CTS:     []checkTxnStatusMockResp{{Action: "TTLExpireRollback"}},
		},
		{
			ID:      "read_rolled_back_lock_not_exist",
			ForRead: true,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, TxnSize: 10, LockType: "Put"}},
			CTS:     []checkTxnStatusMockResp{{Action: "LockNotExistRollback"}},
		},
		{
			ID:      "read_live_min_commit_ts_pushed",
			ForRead: true,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSLive, TTL: 3000, TxnSize: 10, LockType: "Put"}},
			CTS:     []checkTxnStatusMockResp{{LockTTL: 3000, Action: "MinCommitTSPushed"}},
		},
		{
			ID:      "read_live_unexpired_no_action",
			ForRead: true,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSLive, TTL: 3000, TxnSize: 10, LockType: "Put"}},
			CTS:     []checkTxnStatusMockResp{{LockTTL: 3000, Action: "NoAction"}},
		},
		{
			ID:      "read_live_multiple_locks_min_ttl",
			ForRead: true,
			Locks: []lockSpec{
				{Key: k1Hex, Primary: pkHex, TxnID: lockTSLive, TTL: 3000, TxnSize: 10, LockType: "Put"},
				{Key: k2Hex, Primary: pkHex, TxnID: lockTSLive2, TTL: 3000, TxnSize: 10, LockType: "Put"},
			},
			CTS: []checkTxnStatusMockResp{
				{LockTTL: 3000, Action: "NoAction"},
				{LockTTL: 3000, Action: "NoAction"},
			},
		},
		{
			ID:      "read_pessimistic_expired_rollback",
			ForRead: true,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, TxnSize: 10, LockType: "PessimisticLock"}},
			CTS:     []checkTxnStatusMockResp{{Action: "TTLExpirePessimisticRollback"}},
		},
		{
			ID:      "read_pessimistic_primary_mismatch",
			ForRead: true,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, TxnSize: 10, LockType: "PessimisticLock"}},
			CTS:     []checkTxnStatusMockResp{{KeyErrKind: "primary_mismatch"}},
		},
		{
			ID:      "read_non_pessimistic_primary_mismatch_err",
			ForRead: true,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, TxnSize: 10, LockType: "Put"}},
			CTS:     []checkTxnStatusMockResp{{KeyErrKind: "primary_mismatch"}},
		},
		{
			ID:      "read_shared_lock_wrapper_rejected",
			ForRead: true,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: 0, TTL: 0, TxnSize: 0, LockType: "SharedLock"}},
		},
		{
			ID:      "read_zero_ttl_sends_max_current_ts",
			ForRead: true,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSLive, TTL: 0, TxnSize: 10, LockType: "Put"}},
			CTS:     []checkTxnStatusMockResp{{Action: "TTLExpireRollback"}},
		},
		{
			ID:      "read_async_commit_expired_all_present_after_caller",
			ForRead: true,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, TxnSize: 10, LockType: "Put", UseAsyncCommit: true}},
			CTS: []checkTxnStatusMockResp{{
				LockTTL:          3000,
				PrimaryAsync:     true,
				PrimaryMinCommit: ts(nowMs+50, 1),
				SecondariesHex:   []string{k1Hex, k2Hex},
			}},
			Sec: &checkSecondaryMockResp{
				Locks: []lockSpec{
					{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, LockType: "Put", UseAsyncCommit: true, MinCommitTS: ts(nowMs+60, 1)},
					{Key: k2Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, LockType: "Put", UseAsyncCommit: true, MinCommitTS: commitAfter},
				},
			},
		},
		{
			ID:      "read_async_commit_expired_all_present_before_caller",
			ForRead: true,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, TxnSize: 10, LockType: "Put", UseAsyncCommit: true}},
			CTS: []checkTxnStatusMockResp{{
				LockTTL:          3000,
				PrimaryAsync:     true,
				PrimaryMinCommit: ts(nowMs-200, 1),
				SecondariesHex:   []string{k1Hex, k2Hex},
			}},
			Sec: &checkSecondaryMockResp{
				Locks: []lockSpec{
					{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, LockType: "Put", UseAsyncCommit: true, MinCommitTS: ts(nowMs-150, 1)},
					{Key: k2Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, LockType: "Put", UseAsyncCommit: true, MinCommitTS: commitBefore},
				},
			},
		},
		{
			ID:      "read_async_commit_expired_missing_secondary_rolled_back",
			ForRead: true,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, TxnSize: 10, LockType: "Put", UseAsyncCommit: true}},
			CTS: []checkTxnStatusMockResp{{
				LockTTL:          3000,
				PrimaryAsync:     true,
				PrimaryMinCommit: ts(nowMs-200, 1),
				SecondariesHex:   []string{k1Hex, k2Hex},
			}},
			Sec: &checkSecondaryMockResp{
				Locks:    []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, LockType: "Put", UseAsyncCommit: true, MinCommitTS: ts(nowMs-150, 1)}},
				CommitTS: 0,
			},
		},
		{
			ID:      "read_async_commit_expired_missing_secondary_committed",
			ForRead: true,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, TxnSize: 10, LockType: "Put", UseAsyncCommit: true}},
			CTS: []checkTxnStatusMockResp{{
				LockTTL:          3000,
				PrimaryAsync:     true,
				PrimaryMinCommit: ts(nowMs-200, 1),
				SecondariesHex:   []string{k1Hex, k2Hex},
			}},
			Sec: &checkSecondaryMockResp{
				Locks:    []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, LockType: "Put", UseAsyncCommit: true, MinCommitTS: ts(nowMs-150, 1)}},
				CommitTS: commitBefore,
			},
		},
		{
			ID:      "read_async_commit_expired_non_async_fallback_force_sync",
			ForRead: true,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, TxnSize: 10, LockType: "Put", UseAsyncCommit: true}},
			CTS: []checkTxnStatusMockResp{
				{
					LockTTL:          3000,
					PrimaryAsync:     true,
					PrimaryMinCommit: ts(nowMs-200, 1),
					SecondariesHex:   []string{k1Hex},
				},
				{
					Action: "TTLExpireRollback",
				},
			},
			Sec: &checkSecondaryMockResp{
				Locks: []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, LockType: "Put", UseAsyncCommit: false}},
			},
		},
		{
			ID:      "read_async_commit_unexpired_skips_secondaries",
			ForRead: true,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSLive, TTL: 3000, TxnSize: 10, LockType: "Put", UseAsyncCommit: true}},
			CTS: []checkTxnStatusMockResp{{
				LockTTL:          3000,
				PrimaryAsync:     true,
				PrimaryMinCommit: ts(nowMs+50, 1),
				SecondariesHex:   []string{k1Hex},
			}},
		},

		// --- ForRead = false (synchronous write-path lock resolution) ---
		{
			ID:      "write_live_min_commit_ts_pushed_still_waits",
			ForRead: false,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSLive, TTL: 3000, TxnSize: 10, LockType: "Put"}},
			CTS:     []checkTxnStatusMockResp{{LockTTL: 3000, Action: "MinCommitTSPushed"}},
		},
		{
			ID:      "write_committed_resolves_synchronously",
			ForRead: false,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, TxnSize: 10, LockType: "Put"}},
			CTS:     []checkTxnStatusMockResp{{CommitVersion: commitBefore}},
		},
		{
			ID:      "write_rolled_back_resolves_synchronously",
			ForRead: false,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, TxnSize: 10, LockType: "Put"}},
			CTS:     []checkTxnStatusMockResp{{Action: "TTLExpireRollback"}},
		},
		{
			ID:      "write_txn_not_found_expired_retries_rollback_if_not_exist",
			ForRead: false,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, TxnSize: 10, LockType: "Put"}},
			CTS: []checkTxnStatusMockResp{
				{KeyErrKind: "txn_not_found"},
				{Action: "LockNotExistRollback"},
			},
		},
		{
			ID:      "write_async_commit_expired_commits_at_max_min_commit_ts",
			ForRead: false,
			Locks:   []lockSpec{{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, TxnSize: 10, LockType: "Put", UseAsyncCommit: true}},
			CTS: []checkTxnStatusMockResp{{
				LockTTL:          3000,
				PrimaryAsync:     true,
				PrimaryMinCommit: ts(nowMs+50, 1),
				SecondariesHex:   []string{k1Hex, k2Hex},
			}},
			Sec: &checkSecondaryMockResp{
				Locks: []lockSpec{
					{Key: k1Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, LockType: "Put", UseAsyncCommit: true, MinCommitTS: ts(nowMs+60, 1)},
					{Key: k2Hex, Primary: pkHex, TxnID: lockTSExpired, TTL: 3000, LockType: "Put", UseAsyncCommit: true, MinCommitTS: commitAfter},
				},
			},
		},
	}

	var out []any
	for _, tc := range cases {
		pdCli := newMinimalPDClient()
		cache := tikv.NewRegionCache(pdCli)
		st := &mockLockStorage{
			cache:   cache,
			ora:     &fixedLockOracle{nowPhysicalMs: nowMs},
			ctsSeq:  tc.CTS,
			secResp: tc.Sec,
		}
		lr := txnlock.NewLockResolver(st)
		bo := retry.NewBackofferWithVars(context.Background(), 20000, kv.NewVariables(nil))

		goLocks := make([]*txnlock.Lock, 0, len(tc.Locks))
		for _, l := range tc.Locks {
			goLocks = append(goLocks, &txnlock.Lock{
				Key:            decodeHex(l.Key),
				Primary:        decodeHex(l.Primary),
				TxnID:          l.TxnID,
				TTL:            l.TTL,
				TxnSize:        l.TxnSize,
				LockType:       parseOp(l.LockType),
				UseAsyncCommit: l.UseAsyncCommit,
				MinCommitTS:    l.MinCommitTS,
			})
		}

		res, err := lr.ResolveLocksWithOpts(bo, txnlock.ResolveLocksOptions{
			CallerStartTS: callerTS,
			Locks:         goLocks,
			ForRead:       tc.ForRead,
		})
		// Cancel background async cleanup goroutines cleanly before reading stats.
		lr.Close()
		cache.Close()

		ignore := res.IgnoreLocks
		if ignore == nil {
			ignore = []uint64{}
		}
		access := res.AccessLocks
		if access == nil {
			access = []uint64{}
		}

		st.mu.Lock()
		rec := lockResolverVec{
			Kind:                     "lock_resolver",
			ID:                       tc.ID,
			Baseline:                 baselineCommit,
			ForRead:                  tc.ForRead,
			NowPhysicalMs:            nowMs,
			CallerStartTS:            callerTS,
			Locks:                    tc.Locks,
			CheckTxnStatusResps:      tc.CTS,
			CheckSecondaryResp:       tc.Sec,
			ResultTTL:                res.TTL,
			IgnoreLocks:              ignore,
			AccessLocks:              access,
			ExpectErr:                err != nil,
			CheckTxnStatusCalls:      st.ctsCalls,
			CheckTxnStatusMaxCurrTS:  st.ctsMaxCurrTS,
			CheckTxnStatusForceSync:  st.ctsForceSync,
			CheckTxnStatusRollbackNE: st.ctsRollbackNE,
			CheckSecondaryCalls:      st.secCalls,
			PessimisticRollbackCalls: st.pessRBCalls,
		}
		// Only record synchronous ResolveLock metrics when ForRead == false (ForRead runs ResolveLock async).
		if !tc.ForRead {
			rec.ResolveLockCalls = st.resolveCalls
			rec.ResolveLockCommitVersion = st.resolveCommitV
		}
		st.mu.Unlock()

		out = append(out, rec)
	}
	return out
}
