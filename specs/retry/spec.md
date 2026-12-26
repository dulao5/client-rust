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
| `BoTiKVDiskFull` (`tikvDiskFull`) | `BackoffType::DiskFull` | 500 | 5000 | None | No |
| `BoMaxTsNotSynced` (`maxTsNotSynced`) | `BackoffType::MaxTimestampNotSynced` | 2 | 500 | None | No |
| `BoRegionRecoveryInProgress` (`regionRecoveryInProgress`) | `BackoffType::RegionRecoveryInProgress` | 100 | 10000 | Equal | No |
| `BoIsWitness` (`isWitness`) | `BackoffType::IsWitness` | 1000 | 10000 | Equal | No |
| `BoTiKVServerBusy` (`tikvServerBusy`) | `BackoffType::ServerBusy` | 2000 | 10000 | Equal | Yes, up to `600_000` ms (`10 min`) |

### 1.2 Budget Exhaustion, Capping & `Fork` (`config/retry/backoff.go:134-292`)

- **Pre-sleep exhaustion check**: `Backoff::time_budget(max_sleep_ms)` checks `(total_sleep - excluded_sleep) >= max_sleep_ms` (and for `ServerBusy`, `excluded_sleep >= 600_000 && excluded_sleep >= max_sleep_ms`) *before* taking the next step. Therefore the step that crosses `max_sleep_ms` is still taken and the *following* step fails (`backoff.go:146-152`).
- **Capped sleep (`BackoffWithCfgAndMaxSleep` / `BackoffWithMaxSleepTxnLockFast`)**: `real_sleep = min(sleep, cap_ms)` is both the duration slept and the amount charged to `total_sleep` and per-type `slept_ms` (`config.go:195-199`, `backoff.go:200-207`).
- **Longest-sleep error attribution (`longestSleepCfg`)**: when exhausted, `Backoff::longest_sleep()` returns the non-excluded `BackoffType` with the largest accumulated `slept_ms` (`backoff.go:368-383`), excluding `ServerBusy`.
- **`Fork` (`backoff.go:278-292`)**: clones `total_sleep_ms`, `excluded_sleep_ms`, `slept_ms`, `backoff_times`, and `errors` into an independent child state while resetting per-type attempt counters (`attempts = [0; BACKOFF_COUNT]`), so each forked region starts its own exponential curve from `base` while respecting the sleep already spent by the parent.

---

## 2. Region-Error Classification (`src/request/plan.rs`, `src/transaction/transaction/scanner.rs`, `src/transaction/copr_sender.rs`)

Mirrors `client-go/internal/locate/region_request.go:1789-2107` (`RegionRequestSender.onRegionError`).

| `errorpb.Error` Variant | `client-go` (`onRegionError`) | `client-rust` (`RetryableMultiRegion` / `KVScanner`; `CopSender` does as `client-go`) | Cache Action |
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
| `RecoveryInProgress` | Invalidate region cache only, `BoRegionRecoveryInProgress`, reload (`:1848`) | Invalidate region cache only, `BackoffType::RegionRecoveryInProgress`, reload | Region only |
| `IsWitness` | Invalidate region cache only, `BoIsWitness`, reload (`:1858`) | Invalidate region cache only, `BackoffType::IsWitness`, reload | Region only |
| `MismatchPeerId` | Invalidate region cache only, reload (`:2083`) | Invalidate region cache only, `BoRegionMiss`, reload | Region only |
| `ServerIsBusy` | Retry same region with `BoTiKVServerBusy` (`:1958`) | Retry same region with `BoTiKVServerBusy` (plus 1-shot follower probe for wait=0) | None |
| `StaleCommand` | Retry same region (`0 ms` via `replicaSelector`, or `BoStaleCmd` without selector, `:1969-1981`) | Bounded in-round retry (`0 ms` sleep via `ReplicaSelector::on_stale_command`, leader up to 10 attempts / 50 s then voters) in `RetryableMultiRegion` and `KVScanner`; falls through to round exhaustion + backoff if persistent | None |
| `ReadIndexNotReady` / `ProposalInMergingMode` | Retry same region with `BoRegionScheduling` (`:2028-2051`) | Retry same region with `BoRegionScheduling` | None |
| `RegionNotInitialized` | Retry same region with `BoMaxRegionNotInitialized` (`:2013`) | Retry same region with `BoMaxRegionNotInitialized` | None |
| `MaxTimestampNotSynced` | Retry same region with `BoMaxTsNotSynced` (`:2003`) | Retry same region with `BackoffType::MaxTimestampNotSynced` (no longer terminal) | None |
| `DiskFull` | Retry same region with `BoTiKVDiskFull` (`:1837`) | Retry same region with `BackoffType::DiskFull` | None |
| `DataIsNotReady` | Retry immediately (`0 ms` sleep, `:2056-2070`), bounded by `replicaSelector` | Bounded in-round retry (`0 ms` sleep via `ReplicaSelector::on_data_is_not_ready`), falling through to round exhaustion + backoff if persistent | None |

---

## 3. Differential `govec` Vectors (`tests/vectors/client_go_v2/`)

- `tests/vectors/client_go_v2/backoff.jsonl` (**165 vectors**, byte-for-byte deterministic via `./tools/govec/generate.sh --check`): generated from pinned `client-go` (`c3b50791b9fb`) and replayed in `src/backoff.rs::test::govec_replay_backoff_vectors`:
  - 63 deterministic `NoJitter` schedules across all 7 configs (`regionMiss`, `regionScheduling`, `staleCommand`, `txnNotFound`, `regionNotInitialized`, `tikvDiskFull`, `maxTsNotSynced`), budgets `1..20000 ms`, and sleep caps `5 / 100 ms`.
  - 96 `EqualJitter` bound checks across all 6 configs (`tikvRPC`, `txnLockFast`, `pdRPC`, `tikvServerBusy`, `regionRecoveryInProgress`, `isWitness`), attempts `0..7`, uncapped and capped at `50 ms` (verified against 200 live `client-go` draws per vector during generation; only deterministic expected bounds are serialized).
  - 2 `ServerBusy` excluded-budget tests (`600_000 ms` limit + unconsumed non-excluded budget).
  - 3 mixed-type schedules verifying per-type counters and `longestSleepCfg` attribution.
  - 1 `Fork` test verifying inherited `total_sleep` + independent child/parent curves.
- `tests/vectors/client_go_v2/region_error.jsonl` (**22 vectors**, byte-for-byte deterministic via `./tools/govec/generate.sh --check`): generated by invoking `tikv.RegionRequestSender.SendReqCtx` across all 22 `errorpb.Error` variants and replayed in **both** `src/request/plan.rs::test::govec_replay_region_error_vectors` and `src/transaction/copr_sender.rs::tests::govec_replay_cop_sender_region_error_vectors` (asserting `attempts_in_sender`, `returned_region_err`, `terminal_error`, `region_cache_invalidated`, `store_addr_closed`, exact `backoff_times`, and first-step sleep durations).

---

## 4. Known Differences

Coprocessor requests (`CopSender`), point gets and batch gets (`SnapshotRead`) use `RegionRequestSender` (`src/request/region_request.rs`) and have none of differences 1, 3 and 4: they behave as the `client-go` column of the table in §2. The differences below are those of the older retry code (`RetryableMultiRegion`, `KVScanner`).

1. **`NotLeader(None)` in Leader mode**: `client-go`'s `ReplicaSelector` tries the next voter peer before invalidating the cached region (`region_request.go:1815`), whereas `client-rust` in Leader mode follows `region_request.go:1821` (invalidate region cache + `BoRegionScheduling` + reload from PD).
2. **`BackOffWeight` multiplier**: `client-go` multiplies `maxSleep` by `vars.BackOffWeight` (default `2` in TiDB sessions, `backoff.go:108-110`); `client-rust`'s `Backoff::time_budget(max_sleep_ms)` takes the effective `max_sleep_ms` directly (callers apply any weight before constructing the budget).
3. **`DataIsNotReady` and future stale-read support**: `client-rust` currently clears `Context.stale_read` on every request (`src/store/request.rs`), so TiKV cannot return `DataIsNotReady` in production today, and bounded 0 ms in-round retry (`ReplicaSelector::on_data_is_not_ready`) is safe. When stale reads are added to `client-rust`, `on_data_is_not_ready` must also match `client-go`'s stale-read fallback (retry on the leader as a normal snapshot read with `stale_read = false`) rather than retrying the same stale follower.
4. **`DiskFull` backoff exhaustion return shape**: `client-go`'s `onRegionError` returns `false, nil` when `BoTiKVDiskFull` exhausts (`region_request.go:1842`), leaving the raw `DiskFull` region error for `prewrite.go:323` to handle; `client-rust` returns `Error::BackoffExhausted { kind: BackoffType::DiskFull, last: Error::RegionError(DiskFull) }` (whose underlying `last` remains `RegionError(DiskFull)`).
5. **Group 1 closed-set audit (`dulao5/tidb-rs#598`, `config/retry`: 16/25 mapped = 64.0%, 9 gaps [0 P0 / 1 P1 / 8 P2], 9 X)**:
   - **`Backoffer.CheckKilled` absent (`#69`, P1)**: `client-rust` does not inspect session kill-signal state (`vars.Killed`) inside backoff loops.
   - **Missing backoff configs (`#73`, P1)**: `BoTxnLock` (100 ms base, `"txnLock"`, `NoJitter`), `BoTiFlashRPC`, `BoTiFlashServerBusy`, and `BoCommitTSLag` are not present in `BackoffType`.
   - **`TikvLockFast` hardcoded base (`#73`)**: `go_curve(BackoffType::TikvLockFast)` hardcodes `base = 10 ms` instead of reading `vars.BackoffLockFast`.
   - **`Backoff::clone` vs `Backoff::fork`**: `#[derive(Clone)]` on `Backoff` shares `Arc<Mutex<BudgetState>>` with the parent; callers needing `client-go` `Backoffer.Clone` / `Backoffer.Fork` snapshot isolation must call `Backoff::fork()`.
   - **Tie-break & jitter details**: `longest_sleep()` breaks ties deterministically (last-wins in `BackoffType::ALL` order vs Go map iteration); `TimeBudget::next_step` uses integer `checked_shl` (vs Go `math.Pow`) and supports `NoJitter` / `EqualJitter` only (no `FullJitter` / `DecorrJitter`); `Backoff::finish_step` and `LockBackoff::wait_or_exhausted` record `BackoffDuration` and `BackoffCount` into task-local `ExecDetails` (`src/util/exec_details.rs`, matching `config/retry/backoff.go:213-218`); `Backoff` omits `MismatchClusterID` fatal handling, opentracing spans, and local-timezone timestamps.

---

## 5. Traceability Matrix

| Reference | Location | `client-rust` location | Fidelity | Notes |
|---|---|---|---|---|
| `retry.newBackoffFn` / `expo` | `config/retry/config.go:169-218` | `src/backoff.rs` `go_curve`, `TimeBudget::next_step` | L2 | All 13 `BackoffType` curves verified by 159 `no_jitter_schedule` + `equal_jitter_bounds` govec vectors; `BoTxnLock` absent (`#73`) |
| `retry.Backoffer.BackoffWithCfgAndMaxSleep` | `config/retry/backoff.go:134-237` | `src/backoff.rs` `TimeBudget::next_step`, `Backoff::backoff` | L2 | Pre-sleep budget check, `ServerBusy` 600 s exclusion, `longest_sleep` attribution; `CheckKilled` absent (`#69`) |
| `retry.Backoffer.Fork` | `config/retry/backoff.go:278-292` | `src/backoff.rs` `Backoff::fork` | L1 | Verified by `fork_region_miss_1000ms_after_8` govec vector |
| `locate.RegionRequestSender.onRegionError` | `internal/locate/region_request.go:1789-2107` | `src/request/plan.rs`, `src/transaction/transaction/scanner.rs`, `src/transaction/copr_sender.rs`, `src/metrics.rs` | L2 | Dedicated `DiskFull`, `MaxTimestampNotSynced`, `RegionRecoveryInProgress`, `IsWitness` backoffs; bounded `DataIsNotReady` retry; verified across all 22 govec vectors on both `RetryableMultiRegion` and `CopSender` (see `#73` for remaining `BucketVersionNotMatch` / Leader `NotLeader` / unknown-error discrepancies) |

> Full function-level closed-set inventory for `config/retry` (34 functions: 16 mapped, 9 gap, 9 X) is tracked in `dulao5/tidb-rs-tracker` `data/clientgo_funcs.tsv`.
