package main

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/tikv/client-go/v2/config/retry"
	"github.com/tikv/client-go/v2/kv"
)

type backoffCurveSpec struct {
	Name   string
	Config *retry.Config
}

var noJitterConfigs = []backoffCurveSpec{
	{"regionMiss", retry.BoRegionMiss},
	{"regionScheduling", retry.BoRegionScheduling},
	{"staleCommand", retry.BoStaleCmd},
	{"txnNotFound", retry.BoTxnNotFound},
	{"regionNotInitialized", retry.BoMaxRegionNotInitialized},
	{"tikvDiskFull", retry.BoTiKVDiskFull},
	{"maxTsNotSynced", retry.BoMaxTsNotSynced},
}

var equalJitterConfigs = []backoffCurveSpec{
	{"tikvRPC", retry.BoTiKVRPC},
	{"txnLockFast", retry.BoTxnLockFast},
	{"pdRPC", retry.BoPDRPC},
	{"tikvServerBusy", retry.BoTiKVServerBusy},
	{"regionRecoveryInProgress", retry.BoRegionRecoveryInProgress},
	{"isWitness", retry.BoIsWitness},
}

func configByName(name string) *retry.Config {
	for _, c := range noJitterConfigs {
		if c.Name == name {
			return c.Config
		}
	}
	for _, c := range equalJitterConfigs {
		if c.Name == name {
			return c.Config
		}
	}
	panic("unknown backoff config: " + name)
}

type noJitterScheduleVec struct {
	Kind           string `json:"kind"`
	ID             string `json:"id"`
	Baseline       string `json:"baseline"`
	Config         string `json:"config"`
	MaxSleepMs     int    `json:"max_sleep_ms"`
	CapMs          int    `json:"cap_ms"`
	StepsMs        []int  `json:"steps_ms"`
	TotalSleepMs   int    `json:"total_sleep_ms"`
	ExhaustedAfter int    `json:"exhausted_after"`
	ExhaustedErr   string `json:"exhausted_err"`
}

type equalJitterBoundsVec struct {
	Kind        string `json:"kind"`
	ID          string `json:"id"`
	Baseline    string `json:"baseline"`
	Config      string `json:"config"`
	Attempt     int    `json:"attempt"`
	CapMs       int    `json:"cap_ms"`
	ExpectedMin int    `json:"expected_min_ms"`
	ExpectedMax int    `json:"expected_max_ms"`
}

type excludedBudgetVec struct {
	Kind              string `json:"kind"`
	ID                string `json:"id"`
	Baseline          string `json:"baseline"`
	MaxSleepMs        int    `json:"max_sleep_ms"`
	ExcludedLimitMs   int    `json:"excluded_limit_ms"`
	FollowedByConfig  string `json:"followed_by_config"`
	FollowedBySteps   int    `json:"followed_by_steps"`
	FollowedBySleepMs int    `json:"followed_by_sleep_ms"`
	ExhaustedErr      string `json:"exhausted_err"`
}

type mixedOp struct {
	Config string `json:"config"`
	CapMs  int    `json:"cap_ms"`
}

type mixedSequenceVec struct {
	Kind             string         `json:"kind"`
	ID               string         `json:"id"`
	Baseline         string         `json:"baseline"`
	MaxSleepMs       int            `json:"max_sleep_ms"`
	Ops              []mixedOp      `json:"ops"`
	StepsMs          []int          `json:"steps_ms"`
	TotalSleepMs     int            `json:"total_sleep_ms"`
	BackoffTimes     map[string]int `json:"backoff_times"`
	BackoffSleepMs   map[string]int `json:"backoff_sleep_ms"`
	ExhaustedAtIndex int            `json:"exhausted_at_index"`
	ExhaustedErr     string         `json:"exhausted_err"`
}

type forkVec struct {
	Kind            string         `json:"kind"`
	ID              string         `json:"id"`
	Baseline        string         `json:"baseline"`
	MaxSleepMs      int            `json:"max_sleep_ms"`
	Config          string         `json:"config"`
	ParentCalls     int            `json:"parent_calls"`
	ParentStepsMs   []int          `json:"parent_steps_ms"`
	ChildStepsMs    []int          `json:"child_steps_ms"`
	ChildTotalSleep int            `json:"child_total_sleep_ms"`
	ChildTimes      map[string]int `json:"child_backoff_times"`
	ParentNextStep  int            `json:"parent_next_step_ms"`
}

func defaultVars() *kv.Variables {
	vars := kv.NewVariables(nil)
	// Match client-rust's direct `max_sleep_ms` (without TiDB's session `BackOffWeight = 2` multiplier).
	vars.BackOffWeight = 1
	return vars
}

func runNoJitterSchedule(cfg backoffCurveSpec, maxSleepMs, capMs int) noJitterScheduleVec {
	bo := retry.NewBackofferWithVars(context.Background(), maxSleepMs, defaultVars())
	var steps []int
	var exhaustedErr string
	prevTotal := 0
	for i := 0; i < 10000; i++ {
		err := bo.BackoffWithCfgAndMaxSleep(cfg.Config, capMs, errors.New("probe"))
		if err != nil {
			exhaustedErr = err.Error()
			break
		}
		curTotal := bo.GetTotalSleep()
		steps = append(steps, curTotal-prevTotal)
		prevTotal = curTotal
	}
	return noJitterScheduleVec{
		Kind:           "no_jitter_schedule",
		ID:             fmt.Sprintf("no_jitter_%s_budget_%d_cap_%d", cfg.Name, maxSleepMs, capMs),
		Baseline:       baselineCommit,
		Config:         cfg.Name,
		MaxSleepMs:     maxSleepMs,
		CapMs:          capMs,
		StepsMs:        steps,
		TotalSleepMs:   bo.GetTotalSleep(),
		ExhaustedAfter: len(steps),
		ExhaustedErr:   exhaustedErr,
	}
}

func generateBackoffVectors() []any {
	var out []any

	// 1. Exact NoJitter schedules across budgets & optional sleep caps.
	budgets := []int{1, 10, 50, 200, 1000, 5000, 20000}
	for _, cfg := range noJitterConfigs {
		for _, budget := range budgets {
			out = append(out, runNoJitterSchedule(cfg, budget, -1))
		}
		for _, capMs := range []int{5, 100} {
			out = append(out, runNoJitterSchedule(cfg, 200, capMs))
		}
	}

	// 2. EqualJitter bounds per attempt (verified against real client-go Backoffer samples;
	// only deterministic bounds are serialized so regeneration is byte-identical).
	equalSpecs := map[string][2]int{
		"tikvRPC":                  {100, 2000},
		"txnLockFast":              {kv.DefBackoffLockFast, 3000},
		"pdRPC":                    {500, 3000},
		"tikvServerBusy":           {2000, 10000},
		"regionRecoveryInProgress": {100, 10000},
		"isWitness":                {1000, 10000},
	}
	for _, cfg := range equalJitterConfigs {
		baseCap := equalSpecs[cfg.Name]
		for _, capMs := range []int{-1, 50} {
			for attempt := 0; attempt < 8; attempt++ {
				v := int(math.Min(float64(baseCap[1]), float64(baseCap[0])*math.Pow(2.0, float64(attempt))))
				expMin := v / 2
				expMax := v - 1
				if expMax < expMin {
					expMax = expMin
				}
				if capMs >= 0 {
					if expMin > capMs {
						expMin = capMs
					}
					if expMax > capMs {
						expMax = capMs
					}
				}
				for trial := 0; trial < 200; trial++ {
					bo := retry.NewBackofferWithVars(context.Background(), 1_000_000, defaultVars())
					prev := 0
					var last int
					for a := 0; a <= attempt; a++ {
						if err := bo.BackoffWithCfgAndMaxSleep(cfg.Config, capMs, errors.New("probe")); err != nil {
							panic(fmt.Sprintf("unexpected exhaustion on %s attempt %d: %v", cfg.Name, a, err))
						}
						cur := bo.GetTotalSleep()
						last = cur - prev
						prev = cur
					}
					if last < expMin || last > expMax {
						panic(fmt.Sprintf("client-go %s attempt %d cap %d produced %dms outside [%d, %d]",
							cfg.Name, attempt, capMs, last, expMin, expMax))
					}
				}
				out = append(out, equalJitterBoundsVec{
					Kind:        "equal_jitter_bounds",
					ID:          fmt.Sprintf("equal_jitter_%s_a%d_cap_%d", cfg.Name, attempt, capMs),
					Baseline:    baselineCommit,
					Config:      cfg.Name,
					Attempt:     attempt,
					CapMs:       capMs,
					ExpectedMin: expMin,
					ExpectedMax: expMax,
				})
			}
		}
	}

	// 3. ServerBusy excluded sleep budget (up to 600_000 ms excluded from maxSleep).
	const serverBusyExcludedLimitMs = 600_000
	for _, maxSleepMs := range []int{100, 1000} {
		bo := retry.NewBackofferWithVars(context.Background(), maxSleepMs, defaultVars())
		for {
			if err := bo.Backoff(retry.BoTiKVServerBusy, errors.New("busy")); err != nil {
				break
			}
		}
		busyTotal := bo.GetBackoffSleepMS()["tikvServerBusy"]
		if busyTotal < serverBusyExcludedLimitMs {
			panic(fmt.Sprintf("client-go ServerBusy exhausted early at %dms (< %dms)", busyTotal, serverBusyExcludedLimitMs))
		}
		// Verify a separate Backoffer with 20 ServerBusy sleeps still has its full maxSleepMs
		// budget available for non-excluded errors like regionMiss.
		bo2 := retry.NewBackofferWithVars(context.Background(), maxSleepMs, defaultVars())
		for i := 0; i < 20; i++ {
			if err := bo2.Backoff(retry.BoTiKVServerBusy, errors.New("busy")); err != nil {
				panic(err)
			}
		}
		followSteps := 0
		var followErr string
		for {
			if err := bo2.Backoff(retry.BoRegionMiss, errors.New("miss")); err != nil {
				followErr = err.Error()
				break
			}
			followSteps++
		}
		out = append(out, excludedBudgetVec{
			Kind:              "excluded_server_busy",
			ID:                fmt.Sprintf("excluded_server_busy_budget_%d", maxSleepMs),
			Baseline:          baselineCommit,
			MaxSleepMs:        maxSleepMs,
			ExcludedLimitMs:   serverBusyExcludedLimitMs,
			FollowedByConfig:  "regionMiss",
			FollowedBySteps:   followSteps,
			FollowedBySleepMs: bo2.GetBackoffSleepMS()["regionMiss"],
			ExhaustedErr:      followErr,
		})
	}

	// 4. Deterministic mixed-type NoJitter sequence + longestSleepCfg selection.
	mixedCases := []struct {
		id         string
		maxSleepMs int
		ops        []mixedOp
	}{
		{
			id:         "mixed_region_miss_vs_stale_cmd_200ms",
			maxSleepMs: 200,
			ops: []mixedOp{
				{"regionMiss", -1}, {"regionMiss", -1}, {"regionMiss", -1},
				{"staleCommand", -1}, {"staleCommand", -1}, {"staleCommand", -1},
				{"staleCommand", -1}, {"staleCommand", -1}, {"staleCommand", -1},
				{"staleCommand", -1}, {"regionMiss", -1}, {"regionMiss", -1},
			},
		},
		{
			id:         "mixed_txn_not_found_wins_over_region_sched_100ms",
			maxSleepMs: 100,
			ops: []mixedOp{
				{"regionScheduling", -1}, {"regionScheduling", -1},
				{"txnNotFound", -1}, {"txnNotFound", -1}, {"txnNotFound", -1},
				{"txnNotFound", -1}, {"txnNotFound", -1}, {"txnNotFound", -1},
				{"txnNotFound", -1}, {"regionScheduling", -1},
			},
		},
		{
			id:         "mixed_capped_region_not_init_150ms",
			maxSleepMs: 150,
			ops: []mixedOp{
				{"regionNotInitialized", 40}, {"regionNotInitialized", 40},
				{"regionNotInitialized", 40}, {"regionNotInitialized", 40},
				{"regionNotInitialized", 40}, {"regionNotInitialized", 40},
				{"regionNotInitialized", 40}, {"regionNotInitialized", 40},
			},
		},
	}
	for _, mc := range mixedCases {
		bo := retry.NewBackofferWithVars(context.Background(), mc.maxSleepMs, defaultVars())
		var steps []int
		exhaustedAt := -1
		var exhaustedErr string
		prevTotal := 0
		for i, op := range mc.ops {
			err := bo.BackoffWithCfgAndMaxSleep(configByName(op.Config), op.CapMs, errors.New("probe"))
			if err != nil {
				exhaustedAt = i
				exhaustedErr = err.Error()
				break
			}
			cur := bo.GetTotalSleep()
			steps = append(steps, cur-prevTotal)
			prevTotal = cur
		}
		out = append(out, mixedSequenceVec{
			Kind:             "mixed_sequence",
			ID:               mc.id,
			Baseline:         baselineCommit,
			MaxSleepMs:       mc.maxSleepMs,
			Ops:              mc.ops,
			StepsMs:          steps,
			TotalSleepMs:     bo.GetTotalSleep(),
			BackoffTimes:     bo.GetBackoffTimes(),
			BackoffSleepMs:   bo.GetBackoffSleepMS(),
			ExhaustedAtIndex: exhaustedAt,
			ExhaustedErr:     exhaustedErr,
		})
	}

	// 5. Fork semantics: child inherits totalSleep/backoffSleepMS/backoffTimes, resets per-config curve.
	{
		bo := retry.NewBackofferWithVars(context.Background(), 1000, defaultVars())
		var parentSteps []int
		prev := 0
		for i := 0; i < 8; i++ {
			if err := bo.Backoff(retry.BoRegionMiss, errors.New("miss")); err != nil {
				panic(err)
			}
			cur := bo.GetTotalSleep()
			parentSteps = append(parentSteps, cur-prev)
			prev = cur
		}
		child, cancel := bo.Fork()
		defer cancel()
		var childSteps []int
		childPrev := child.GetTotalSleep()
		for {
			if err := child.Backoff(retry.BoRegionMiss, errors.New("miss")); err != nil {
				break
			}
			cur := child.GetTotalSleep()
			childSteps = append(childSteps, cur-childPrev)
			childPrev = cur
		}
		// Parent's own budget was unaffected by child.
		if err := bo.Backoff(retry.BoRegionMiss, errors.New("miss")); err != nil {
			panic(err)
		}
		parentNext := bo.GetTotalSleep() - prev
		out = append(out, forkVec{
			Kind:            "fork",
			ID:              "fork_region_miss_1000ms_after_8",
			Baseline:        baselineCommit,
			MaxSleepMs:      1000,
			Config:          "regionMiss",
			ParentCalls:     8,
			ParentStepsMs:   parentSteps,
			ChildStepsMs:    childSteps,
			ChildTotalSleep: child.GetTotalSleep(),
			ChildTimes:      child.GetBackoffTimes(),
			ParentNextStep:  parentNext,
		})
	}

	return out
}
