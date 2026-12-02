package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"time"

	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/oracle/oracles"
	pd "github.com/tikv/pd/client"
)

type tsoComposeVec struct {
	Kind     string `json:"kind"`
	ID       string `json:"id"`
	Baseline string `json:"baseline"`
	Physical int64  `json:"physical"`
	Logical  int64  `json:"logical"`
	Composed uint64 `json:"composed"`
	ExtPhys  int64  `json:"extracted_physical"`
	ExtLog   int64  `json:"extracted_logical"`
}

type validateReadTSVec struct {
	Kind           string `json:"kind"`
	ID             string `json:"id"`
	Baseline       string `json:"baseline"`
	CachedPhysMs   int64  `json:"cached_physical_ms"`
	CachedLogical  int64  `json:"cached_logical"`
	FreshPhysMs    int64  `json:"fresh_physical_ms"`
	FreshLogical   int64  `json:"fresh_logical"`
	ReadTS         uint64 `json:"read_ts"`
	IsStaleRead    bool   `json:"is_stale_read"`
	ExpectedResult string `json:"expected_result"` // "ok" | "out_of_range" | "latest_stale_read" | "future_ts_read"
	ExpectedPDCalls int32 `json:"expected_pd_calls"`
}

type staleTSVec struct {
	Kind         string `json:"kind"`
	ID           string `json:"id"`
	Baseline     string `json:"baseline"`
	CachedPhysMs int64  `json:"cached_physical_ms"`
	CachedLog    int64  `json:"cached_logical"`
	PrevSecond   uint64 `json:"prev_second"`
	ExpectErr    bool   `json:"expect_err"`
	ExpectedTS   uint64 `json:"expected_ts,omitempty"`
}

type mockOraclePD struct {
	pd.Client
	nextPhys atomic.Int64
	nextLog  atomic.Int64
	calls    atomic.Int32
}

func (m *mockOraclePD) GetTS(_ context.Context) (int64, int64, error) {
	m.calls.Add(1)
	return m.nextPhys.Load(), m.nextLog.Load(), nil
}

func (m *mockOraclePD) GetLocalTS(_ context.Context, _ string) (int64, int64, error) {
	m.calls.Add(1)
	return m.nextPhys.Load(), m.nextLog.Load(), nil
}

func (m *mockOraclePD) Close() {}

func classifyValidateErr(err error) string {
	if err == nil {
		return "ok"
	}
	var latestErr oracle.ErrLatestStaleRead
	if errors.As(err, &latestErr) {
		return "latest_stale_read"
	}
	var futureErr oracle.ErrFutureTSRead
	if errors.As(err, &futureErr) {
		return "future_ts_read"
	}
	return "out_of_range"
}

func generateOracleVectors() []any {
	var out []any

	// 1. TSO composition and extraction via client-go oracle.{ComposeTS,ExtractPhysical,ExtractLogical}.
	tsoCases := []struct {
		id       string
		physical int64
		logical  int64
	}{
		{"zero", 0, 0},
		{"logical_one", 0, 1},
		{"logical_max", 0, (1 << 18) - 1},
		{"physical_one", 1, 0},
		{"physical_and_logical", 1, 42},
		{"epoch_2026", 1796200000000, 12345},
		{"epoch_2026_max_logical", 1796200000000, (1 << 18) - 1},
		{"large_valid_signed", (1 << 44) - 1, 7},
	}
	for _, tc := range tsoCases {
		ts := oracle.ComposeTS(tc.physical, tc.logical)
		out = append(out, tsoComposeVec{
			Kind:     "tso_compose",
			ID:       "tso_" + tc.id,
			Baseline: baselineCommit,
			Physical: tc.physical,
			Logical:  tc.logical,
			Composed: ts,
			ExtPhys:  oracle.ExtractPhysical(ts),
			ExtLog:   oracle.ExtractLogical(ts),
		})
	}

	// 2. ValidateReadTS decision matrix against real client-go pdOracle.
	const cachedPhys int64 = 1796200000000
	const cachedLog int64 = 10
	const freshPhys int64 = 1796200005000
	const freshLog int64 = 20
	cachedTS := oracle.ComposeTS(cachedPhys, cachedLog)
	freshTS := oracle.ComposeTS(freshPhys, freshLog)

	valCases := []struct {
		id          string
		readTS      uint64
		isStaleRead bool
	}{
		{"zero_non_stale", 0, false},
		{"zero_stale", 0, true},
		{"below_cached_non_stale", cachedTS - 1, false},
		{"below_cached_stale", cachedTS - 1, true},
		{"equal_cached_non_stale", cachedTS, false},
		{"equal_cached_stale", cachedTS, true},
		{"between_cached_and_fresh_non_stale", cachedTS + 1, false},
		{"between_cached_and_fresh_stale", cachedTS + 1, true},
		{"equal_fresh_non_stale", freshTS, false},
		{"equal_fresh_stale", freshTS, true},
		{"above_fresh_non_stale", freshTS + 1, false},
		{"above_fresh_stale", freshTS + 1, true},
		{"max_int64_non_stale", math.MaxInt64, false},
		{"max_int64_stale", math.MaxInt64, true},
		{"max_uint64_minus_1_stale", math.MaxUint64 - 1, true},
		{"max_uint64_non_stale", math.MaxUint64, false},
		{"max_uint64_stale", math.MaxUint64, true},
	}

	// Always pass ValidateReadTSForTidbSnapshot on context for non-stale cases so client-go
	// runs the full validation check (matching client-rust LowResolutionTs::validate_read_ts).
	for _, vc := range valCases {
		mockPD := &mockOraclePD{}
		mockPD.nextPhys.Store(cachedPhys)
		mockPD.nextLog.Store(cachedLog)

		o, err := oracles.NewPdOracle(mockPD, &oracles.PDOracleOptions{
			UpdateInterval: 10 * time.Minute,
		})
		if err != nil {
			panic(fmt.Sprintf("NewPdOracle: %v", err))
		}
		// Seed lastTS deterministically via one GetTimestamp call.
		if _, err := o.GetTimestamp(context.Background(), &oracle.Option{TxnScope: oracle.GlobalTxnScope}); err != nil {
			panic(err)
		}
		mockPD.calls.Store(0)
		mockPD.nextPhys.Store(freshPhys)
		mockPD.nextLog.Store(freshLog)

		ctx := context.WithValue(context.Background(), oracles.ValidateReadTSForTidbSnapshot{}, struct{}{})
		resErr := o.ValidateReadTS(ctx, vc.readTS, vc.isStaleRead, &oracle.Option{TxnScope: oracle.GlobalTxnScope})
		pdCalls := mockPD.calls.Load()
		o.Close()

		out = append(out, validateReadTSVec{
			Kind:            "validate_read_ts",
			ID:              "validate_" + vc.id,
			Baseline:        baselineCommit,
			CachedPhysMs:    cachedPhys,
			CachedLogical:   cachedLog,
			FreshPhysMs:     freshPhys,
			FreshLogical:    freshLog,
			ReadTS:          vc.readTS,
			IsStaleRead:     vc.isStaleRead,
			ExpectedResult:  classifyValidateErr(resErr),
			ExpectedPDCalls: pdCalls,
		})
	}

	// 3. GetStaleTimestamp boundary & calculation checks (deterministic: zero elapsed delta).
	staleCases := []struct {
		id         string
		physMs     int64
		prevSecond uint64
	}{
		{"prev_0s", 1796200000000, 0},
		{"prev_5s", 1796200000000, 5},
		{"prev_60s", 1796200000000, 60},
		{"prev_equal_unix_sec_err", 10_000, 10},
		{"prev_exceeds_unix_sec_err", 10_000, 11},
		{"prev_huge_err", 1796200000000, math.MaxUint64 / 2},
	}
	for _, sc := range staleCases {
		mockPD := &mockOraclePD{}
		mockPD.nextPhys.Store(sc.physMs)
		mockPD.nextLog.Store(99)
		o, err := oracles.NewPdOracle(mockPD, &oracles.PDOracleOptions{
			UpdateInterval: 10 * time.Minute,
		})
		if err != nil {
			panic(err)
		}
		if _, err := o.GetTimestamp(context.Background(), &oracle.Option{TxnScope: oracle.GlobalTxnScope}); err != nil {
			panic(err)
		}
		got, err := o.GetStaleTimestamp(context.Background(), oracle.GlobalTxnScope, sc.prevSecond)
		o.Close()

		vec := staleTSVec{
			Kind:         "stale_ts",
			ID:           "stale_" + sc.id,
			Baseline:     baselineCommit,
			CachedPhysMs: sc.physMs,
			CachedLog:    99,
			PrevSecond:   sc.prevSecond,
			ExpectErr:    err != nil,
		}
		if err == nil {
			// Verify real client-go matches exact zero-elapsed formula (within 50ms wall jitter),
			// then serialize the deterministic zero-elapsed value so regeneration is byte-identical.
			expectedExact := oracle.ComposeTS(sc.physMs-int64(sc.prevSecond)*1000, 0)
			diffMs := oracle.ExtractPhysical(got) - oracle.ExtractPhysical(expectedExact)
			if diffMs < 0 || diffMs > 50 {
				panic(fmt.Sprintf("GetStaleTimestamp(%s) drifted %dms from expected", sc.id, diffMs))
			}
			vec.ExpectedTS = expectedExact
		}
		out = append(out, vec)
	}

	return out
}
