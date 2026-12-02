# Retry, Backoff & Region-Error Classification Spec (`dulao5/client-rust#43`)

Baseline: `client-go` `c3b50791b9fb02f3a880508867d804a37da98e01` (TiDB v8.5.8).

---

## 1. Backoff Schedules & Time-Budget Accounting (`src/backoff.rs`)

Mirrors `client-go/config/retry/{config,backoff}.go`.

### 1.1 Per-Error Curves (`config/retry/config.go:120-141`, `src/backoff.rs::go_curve`)

| `client-go` Config | `client-rust` `BackoffType` | Base (ms) | Cap (ms) | Jitter | Excluded from `maxSleep`? |
|---|---|---:|---:|---|---|
| `BoTiKVRPC` (`tikvRPC`) | `BackoffType::TikvRpc` | 100 | 2000 | Equal (`[v/2, v)`) | No |
| `BoTxnLockFast` (`txnLockFast`) | `BackoffType::TikvLockFast` | 10 (`DefBackoffLockFast`) | 3000 | Equal | No |
| `BoPDRPC` (`pdRPC`) | `BackoffType::PdRpc` | 500 | 3000 | Equal | No |
| `BoRegionMiss` (`regionMiss`) | `BackoffType::RegionMiss` | 2 | 500 | None (`min(cap, base * 2^n)`) | No |
| `BoRegionScheduling` (`regionScheduling`) | `BackoffType::RegionScheduling` | 2 | 500 | None | No |
| `BoStaleCmd` (`staleCommand`) | `BackoffType::StaleCommand` | 2 | 1000 | None | No |
| `BoTxnNotFound` (`txnNotFound`) | `BackoffType::TxnNotFound` | 2 | 500 | None | No |
| `BoMaxRegionNotInitialized` (`regionNotInitialized`) | `BackoffType::RegionNotInitialized` | 2 | 1000 | None | No |
| `BoTiKVServerBusy` (`tikvServerBusy`) | `BackoffType::ServerBusy` | 2000 | 10000 | Equal | Yes, up to `600_000` ms (`10 min`) |

### 1.2 Budget Exhaustion, Capping & `Fork` (`config/retry/backoff.go:134-292`)

- **Pre-sleep exhaustion check**: `Backoff::time_budget(max_sleep_ms)` checks `(total_sleep - excluded_sleep) >= max_sleep_ms` (and for `ServerBusy`, `excluded_sleep >= 600_000 && excluded_sleep >= max_sleep_ms`) *before* taking the next step. Therefore the step that crosses `max_sleep_ms` is still taken and the *following* step fails (`backoff.go:146-152`).
- **Capped sleep (`BackoffWithCfgAndMaxSleep` / `BackoffWithMaxSleepTxnLockFast`)**: `real_sleep = min(sleep, cap_ms)` is both the duration slept and the amount charged to `total_sleep` and per-type `slept_ms` (`config.go:195-199`, `backoff.go:200-207`).
- **Longest-sleep error attribution (`longestSleepCfg`)**: when exhausted, `Backoff::longest_sleep()` returns the non-excluded `BackoffType` with the largest accumulated `slept_ms` (`backoff.go:368-383`), excluding `ServerBusy`.
- **`Fork` (`backoff.go:278-292`)**: clones `total_sleep_ms`, `excluded_sleep_ms`, `slept_ms`, `backoff_times`, and `errors` into an independent child state while resetting per-type attempt counters (`attempts = [0; BACKOFF_COUNT]`), so each forked region starts its own exponential curve from `base` while respecting the sleep already spent by the parent.

---

## 2. Region-Error Classification (`src/request/plan.rs`, `src/transaction/transaction/scanner.rs`)

Mirrors `client-go/internal/locate/region_request.go:1789-2107` (`RegionRequestSender.onRegionError`).

| `errorpb.Error` Variant | `client-go` (`onRegionError`) | `client-rust` (`handle_candidate_response` / `handle_region_error`) | Cache Action |
|---|---|---|---|
| `RaftEntryTooLarge` | Terminal error immediately (`:1998`) | Terminal `Error::RegionError` immediately | None |
| `FlashbackInProgress` (Leader) | Terminal error immediately (`:1870`) | Terminal `Error::RegionError` immediately (fallback-read retries leader on deadline) | None |
| `FlashbackNotPrepared` | Terminal error immediately (`:1887`) | Terminal `Error::RegionError` immediately | None |
| `NotLeader(leader)` | Update cached leader, retry immediately (`:1831`) | `update_leader`, retry immediately (`0 ms` sleep) | Update leader only |
| `NotLeader(None)` | `BoRegionScheduling`; reload region when no selector (`:1821`) | Invalidate region cache, `BoRegionScheduling`, reload region | Region only |
| `EpochNotMatch(current_regions)` | `OnRegionEpochNotMatch` updates cache in-place, retry immediately (`:1922`) | Updates cache from `current_regions`, retry immediately (`0 ms` sleep) | In-place update |
| `EpochNotMatch(empty)` | Invalidate region cache, reload from PD | Invalidate region cache, `BoRegionMiss`, reload from PD | Region only |
| `RegionNotFound` / `KeyNotInRegion` | Invalidate region cache, reload (`:1905, :1912`) | Invalidate region cache, `BoRegionMiss`, reload from PD | Region only |
| `StoreNotMatch` | Invalidate region cache + reconnect store (`:1990-1994`) | Invalidate region cache AND store cache, `BoRegionMiss`, reload | Region + Store |
| `RecoveryInProgress` / `IsWitness` / `MismatchPeerId` | Invalidate region cache only, reload (`:1848, :1858, :2083`) | Invalidate region cache only, reload from PD | Region only |
| `ServerIsBusy` | Retry same region with `BoTiKVServerBusy` (`:1958`) | Retry same region with `BoTiKVServerBusy` (plus 1-shot follower probe for wait=0) | None |
| `StaleCommand` | Retry same region (`BoStaleCmd` without selector, `:1975`) | Retry same region with `BoStaleCmd` | None |
| `ReadIndexNotReady` / `ProposalInMergingMode` | Retry same region with `BoRegionScheduling` (`:2028-2051`) | Retry same region with `BoRegionScheduling` | None |
| `RegionNotInitialized` | Retry same region with `BoMaxRegionNotInitialized` (`:2013`) | Retry same region with `BoMaxRegionNotInitialized` | None |
| `MaxTimestampNotSynced` | Retry same region with `BoMaxTsNotSynced` (`:2003`) | Retry same region with backoff (no longer terminal!) | None |
| `DiskFull` | Retry same region with `BoTiKVDiskFull` (`:1837`) | Retry same region with backoff | None |
| `DataIsNotReady` | Retry immediately (`0 ms` sleep, `:2056-2070`) | Retry same region immediately (`0 ms` sleep) | None |

---

## 3. Differential `govec` Vectors (`tests/vectors/client_go_v2/`)

- `tests/vectors/client_go_v2/backoff.jsonl` (**115 vectors**): generated via `tools/govec/generate.sh` from pinned `client-go` (`c3b50791b9fb`) and replayed in `src/backoff.rs::tests::govec_replay_backoff_vectors`:
  - 45 deterministic `NoJitter` schedules across all 5 configs (`regionMiss`, `regionScheduling`, `staleCommand`, `txnNotFound`, `regionNotInitialized`), budgets `1..20000 ms`, and sleep caps `5 / 100 ms`.
  - 64 `EqualJitter` bound checks across all 4 configs (`tikvRPC`, `txnLockFast`, `pdRPC`, `tikvServerBusy`), attempts `0..7`, uncapped and capped at `50 ms`.
  - 2 `ServerBusy` excluded-budget tests (`600_000 ms` limit + unconsumed non-excluded budget).
  - 3 mixed-type schedules verifying per-type counters and `longestSleepCfg` attribution.
  - 1 `Fork` test verifying inherited `total_sleep` + independent child/parent curves.
- `tests/vectors/client_go_v2/region_error.jsonl` (**22 vectors**): generated via `tools/govec/generate.sh` by invoking `tikv.RegionRequestSender.SendReqCtx` across all 22 `errorpb.Error` variants and replayed in `src/request/plan.rs::test::govec_replay_region_error_vectors`.

---

## 4. Known Differences

1. **`BackoffType` enum granularity**: `client-go` defines 4 additional backoff configs (`BoMaxTsNotSynced`, `BoTiKVDiskFull`, `BoRegionRecoveryInProgress`, `BoIsWitness`) beyond `client-rust`'s 9 `BackoffType` variants. To avoid a breaking public-enum change across `tidb-rs`, `client-rust` currently routes those 4 error kinds to `BackoffType::RegionMiss` while matching `client-go`'s exact retry vs reload and cache-invalidation behavior (`BoMaxTsNotSynced` already shares `RegionMiss`'s `(2, 500, NoJitter)` curve).
2. **`NotLeader(None)` in Leader mode**: `client-go`'s `ReplicaSelector` tries the next voter peer before invalidating the cached region (`region_request.go:1815`), whereas `client-rust` in Leader mode follows `region_request.go:1821` (invalidate region cache + `BoRegionScheduling` + reload from PD).
3. **`BackOffWeight` multiplier**: `client-go` multiplies `maxSleep` by `vars.BackOffWeight` (default `2` in TiDB sessions, `backoff.go:108-110`); `client-rust`'s `Backoff::time_budget(max_sleep_ms)` takes the effective `max_sleep_ms` directly (callers apply any weight before constructing the budget).

---

## 5. Traceability Matrix

| Reference | Location | `client-rust` location | Fidelity | Notes |
|---|---|---|---|---|
| `retry.newBackoffFn` / `expo` | `config/retry/config.go:169-218` | `src/backoff.rs` `go_curve`, `TimeBudget::next_step` | L2 | Verified by 109 `no_jitter_schedule` + `equal_jitter_bounds` govec vectors |
| `retry.Backoffer.BackoffWithCfgAndMaxSleep` | `config/retry/backoff.go:134-237` | `src/backoff.rs` `TimeBudget::next_step`, `Backoff::backoff` | L2 | Pre-sleep budget check, `ServerBusy` 600 s exclusion, `longest_sleep` attribution |
| `retry.Backoffer.Fork` | `config/retry/backoff.go:278-292` | `src/backoff.rs` `Backoff::fork` | L1 | Verified by `fork_region_miss_1000ms_after_8` govec vector |
| `locate.RegionRequestSender.onRegionError` | `internal/locate/region_request.go:1789-2107` | `src/request/plan.rs` `handle_candidate_response`, `retry_on_region_error`, `handle_region_error`, `src/transaction/transaction/scanner.rs` | L2 | Fixed `MaxTimestampNotSynced` (retryable), `DataIsNotReady` (0 ms retry), `DiskFull` (same-region), `RecoveryInProgress`/`IsWitness`/`MismatchPeerId` (region-only invalidation); verified by 22 govec vectors |
