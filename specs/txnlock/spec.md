# Snapshot & Lock Resolution (`txnlock`) Parity Spec

Baseline reference: `client-go` commit `c3b50791b9fb` (as pinned by TiDB v8.5.8).

This document records the behavior of `client-go` (`txnkv/txnlock/` and read-side lock hints in `txnkv/txnsnapshot/`), the corresponding `client-rust` implementation (`src/transaction/lock.rs`), and known differences, verified by `tests/vectors/client_go_v2/lock_resolver.jsonl`.

---

## 1. Lock Classification & Read Hints (`ResolveLocksWithOpts`)

### 1.1 `client-go` behavior

- `txnkv/txnlock/lock_resolver.go:405-649` (`ResolveLocksWithOpts`, `ResolveLocks`, `ResolveLocksForRead`, `resolveLocks`):
  - Rejects shared-lock wrappers (`Lock.IsShared()` = `Op_SharedLock`, `:207-209, :291-294, :605-608`) immediately with a misuse error; callers (such as TiDB coprocessor `handleLockErr`) must expand `shared_lock_infos` into member locks first.
  - Queries `getTxnStatusFromLock` (`:711-782`):
    - If `lock.TTL == 0`, sends `CurrentTs = math.MaxUint64` (`:716-722`) so TiKV treats the lock as unconditionally expired.
    - Otherwise fetches `GetLowResolutionTimestamp` (`:723`).
    - Loops on `CheckTxnStatus`: if TiKV returns `KeyError.TxnNotFound`, checks `UntilExpired(lock.TxnID, lock.TTL) <= 0`:
      - If expired: sets `rollbackIfNotExist = true` and retries immediately (`:748-762`).
      - If unexpired and pessimistic: returns live `TxnStatus{ttl: lock.TTL}` (`:768-770`).
      - If unexpired and non-pessimistic: backs off `BoTxnNotFound` and retries (`:777-780`).
    - On `KeyError.PrimaryMismatch`:
      - If `lock.IsPessimistic()` (`Op_PessimisticLock` or `Op_SharedPessimisticLock`): treats as an orphaned pessimistic lock whose transaction switched primaries and executes `PessimisticRollback` (`:527-533, :868-872`).
      - Otherwise returns an error (`:528-530, :874-876`).
  - Classifies resolved/live statuses (`:616-640`):
    - For writes (`forRead == false`): any non-zero `status.ttl` (including `Action_MinCommitTSPushed`) waits on `UntilExpired(l.TxnID, status.ttl)` (`:616-623`).
    - For reads (`forRead == true`):
      - `Action_MinCommitTSPushed` or `status.IsRolledBack()` or (`status.IsCommitted()` && `CommitTS > callerStartTS`) → `IgnoreLocks` (`Context.resolved_locks`).
      - `status.IsCommitted()` && `CommitTS <= callerStartTS` → `AccessLocks` (`Context.committed_locks`).
      - Otherwise records `msBeforeTxnExpired.update(UntilExpired(l.TxnID, status.ttl))` keeping the minimum non-negative expiry across live locks (`:671-695`).
  - Cleanup dispatch (`:571-599`):
    - Pessimistic locks: synchronous `PessimisticRollback` (`resolvePessimisticLock`).
    - Non-pessimistic locks: background goroutine (`forRead == true`) or synchronous `ResolveLock` (`forRead == false`). Uses `resolveLite = lite || l.TxnSize < ResolveLockLiteThreshold` (default `16`, `:1208`), skipping `ResolveLock` when `resolveLite && bytes.Equal(l.Key, l.Primary)` (`:1210`).

### 1.2 `client-rust` implementation

- `src/transaction/lock.rs`:
  - `reject_shared_locks` / `expand_shared_lock` / `is_pessimistic` (`:213-243`) match `client-go`'s shared-lock wrapper rejection and `Op_SharedPessimisticLock` handling.
  - `resolve_locks_impl` (`:591-714`), `LockResolver::action_for_lock`, `LockResolver::get_txn_status_from_lock`, `ReadLocks`, `ReadVerdict`, `ReadLockHints` and `LockBackoff` mirror `client-go`'s flow:
    - Fetches `low_resolution_timestamp` once per call (and passes `u64::MAX` when `lock.lock_ttl == 0`).
    - Handles `TxnNotFound` (expired immediate retry with `rollback_if_not_exist = true`, unexpired pessimistic early return, unexpired optimistic `BoTxnNotFound` backoff) and `PrimaryMismatch` (pessimistic rollback vs error on non-pessimistic locks).
    - Populates `ReadLocks { live, ignorable, accessible, ms_before_expired }` with `txnExpireTime`-equivalent minimum clamping.
    - Dispatches background `resolve_in_background` (`tokio::spawn` with `ASYNC_RESOLVE_LOCK_BACKOFF`) for `for_read = true` and resolves in place for `for_read = false`.
- `src/transaction/lock_requests.rs` (`LockRequests`) sends the requests as client-go's functions of the same names do, through `RegionRequestSender`, each with `MaxExecutionDurationMs = 20 s`: `check_txn_status`, `check_all_secondaries`, `resolve_lock` (`RESOLVE_LOCK_LITE_THRESHOLD = 16`), `resolve_async_commit` and `pessimistic_rollback`. Every region error the sender gives back costs a `BoRegionMiss` wait, also an `EpochNotMatch` that says what the regions are now, and then the keys are located again.

---

## 2. Async-Commit Lock Recovery (`resolveAsyncCommitLock`)

### 2.1 `client-go` behavior

- `txnkv/txnlock/lock_resolver.go:537-570, :900-1145`:
  - When `CheckTxnStatus` returns a live primary lock with `UseAsyncCommit == true` and `!forceSyncCommit` and `IsExpired(l.TxnID, status.ttl)`:
    - Calls `checkAllSecondaries` (`CheckSecondaryLocks` grouped by region) across `status.primaryLock.Secondaries`.
    - `asyncResolveData.addKeys` (`:929-972`):
      - If every secondary lock is present with `UseAsyncCommit == true`, final `commitTs = max(primary.MinCommitTs, all secondary.MinCommitTs)`.
      - If any secondary lock is missing (`len(locks) < expected`), final `commitTs = resp.CommitTs` (`0` = rolled back, `> 0` = committed; validates consistency across regions).
      - If any returned secondary lock has `UseAsyncCommit == false`, returns `*nonAsyncCommitLock`, causing `resolve` to retry `getTxnStatusFromLock` with `forceSyncCommit = true` (`:566-568`).
    - Resolves primary + all secondary keys via `ResolveLock` (async when `forRead == true`, synchronous when `forRead == false`).

### 2.2 `client-rust` implementation

- `src/transaction/lock.rs` (`action_for_lock`), `src/transaction/lock_requests.rs` (`check_all_secondaries`, `resolve_async_commit`), `CollectSecondaryLocks` in `src/transaction/requests.rs`:
  - Implements the same expiry gate (`!force_sync_commit && expired`), multi-region `CheckSecondaryLocks`, `max(min_commit_ts)` commit determination, missing-secondary committed/rolled-back determination, `nonAsyncCommitLock` → `force_sync_commit = true` retry, and `ResolveLock` with the keys of each region, sent to all regions at once.

---

## 3. Differential Vectors (`govec`)

- Generator: `tools/govec/lock_resolver.go` → `tests/vectors/client_go_v2/lock_resolver.jsonl` (**25 vectors**):
  - `for_read = true` (20 vectors): committed (`<`, `==`, `>` caller TS), rolled back (`NoAction`, `TTLExpireRollback`, `LockNotExistRollback`), live `MinCommitTSPushed`, live unexpired single & multi-lock min-TTL, pessimistic expired rollback, pessimistic & non-pessimistic `PrimaryMismatch`, `SharedLock` wrapper rejection, `TTL = 0` → `CurrentTs = u64::MAX`, async-commit expired (all secondaries committed after/before caller TS, missing secondary rolled back/committed, non-async fallback with `ForceSyncCommit = true`), and async-commit unexpired skip.
  - `for_read = false` (5 vectors): live `MinCommitTSPushed` still waits on write path, synchronous committed/rolled-back `ResolveLock`, `TxnNotFound` expired retry with `RollbackIfNotExist = true`, and synchronous expired async-commit commit-TS calculation (`max(min_commit_ts)`).
- Rust replay test: `src/transaction/lock.rs` (`govec_replay_lock_resolver_vectors`).

---

## 4. Known Differences

1. **Expired async-commit rollback `ignorable` classification**: In `client-go` (`lock_resolver.go:1081`), `resolveAsyncCommitLock` assigns `status.commitTS = 0` without clearing `status.ttl`, leaving `status.IsRolledBack()` (`ttl == 0 && commitTS == 0`) false so `ResolveLocksForRead` returns `IgnoreLocks = []` and retries after background cleanup. `client-rust` (`src/transaction/lock.rs:646-651`) puts the proven rollback directly into `ReadLocks::ignorable` so the read ignores the rolled-back lock immediately without waiting for background `ResolveLock(0)`.
2. **Write-path `IgnoreLocks` / `AccessLocks`**: `client-go`'s internal `resolveLocks` populates `IgnoreLocks`/`AccessLocks` even when `forRead == false` (and `ResolveLocks` discards them). `client-rust` skips populating `ignorable`/`accessible` when `for_read == false` because write callers only inspect `live` and `ms_before_expired`.
3. **Resolved-status cache & singleflight (`LockResolverState`)**: `PdRpcClient` shares a process-wide `LockResolverState` (reached via `PdClient::lock_resolver_state`) implementing both `client-go`'s bounded FIFO `resolved` cache (`RESOLVED_CACHE_SIZE = 2048`, `saveResolved` / `getResolved`) and `resolveRegionSf` in-flight region-wide `ResolveLock` singleflight; per-call `ResolveLocksContext` additionally deduplicates statuses within mock/standalone test invocations that do not wire `LockResolverState`.
4. **Configurable `ResolveLockLiteThreshold`**: `client-rust` hardcodes `RESOLVE_LOCK_LITE_THRESHOLD = 16` matching `client-go`'s default (`config/client.go:193`), not yet runtime-configurable.
5. **Group 2 closed-set audit (`dulao5/tidb-rs#598`, `txnkv/txnlock`: 37/43 mapped = 86.0%, 6 P2 ops gaps, 13 X)**:
   - **`BatchResolveLocks` (`cleanup_locks`) correctness bugs (`#75`, resolved)**: `LockResolver::cleanup_locks` (`src/transaction/lock.rs`) now emits `LockMetric::Expired`, handles `PrimaryMismatch` and all `is_pessimistic(lock)` locks via `pessimistic_rollback` (never inserting pessimistic locks into batch `txn_infos` per `tidb#42937`, skipping empty `batch_resolve_locks`), and gates `check_all_secondaries` on `lock_info.use_async_commit`.
   - **Async-commit `KeyError`, `Action` `.unwrap()`, and `TransactionClient::resolve_locks` backoff (`#76`, resolved)**:
     - `resolve_async_commit` logs and swallows `KeyError` (`lock_resolver.go:1196-1201`) so remaining regions still resolve cleanly, while 2PC `resolveLock` still returns `Err(Error::KeyError)`.
     - `From<CheckTxnStatusResponse>` handles unknown protobuf `Action` values without panicking (recording `unknown_action` so `is_determined()` / `is_cacheable()` return `false` and `GoTxnStatusDisplay` formats `Unknown(<n>)`).
     - `TransactionClient::resolve_locks` (`src/transaction/client.rs`) uses `resolve_locks_with_expiry` + `LockBackoff` (`BackoffType::TikvLockFast`) capped by `ms_before_expired`, sharing time-budgeted backoff with region retries.
     - All requests of lock resolution set `MaxExecutionDurationMs = 20_000` (`MaxWriteExecutionTime`); `pessimistic_rollback` emits `QueryResolveLocks`; `WaitExpired` fires on `ms_before_expired > 0`. (Key redaction in `GoLockDisplay` is tracked separately in `#112`.)
   - **Other L2/L3 & P2 notes**: `resolve_in_background` spawns detached tasks without a `Close()` cancellation hook; public `TransactionClient::get_txn_status` is absent (`P2`); active `resolving` lock registry (`LockResolverState::{record_resolving_locks, update_resolving_locks, resolve_locks_done, resolving}` + RAII `ResolvingLocksGuard` on snapshot `get`/`get_at_max_ts`/`batch_get`/`scan` paths + `DiagClient::resolving_locks` for `DATA_LOCK_WAITS`, Coprocessor excluded matching `client-go`) is implemented; `ResolveLocksContext::save_resolved` is unbounded; `CollectSecondaryLocks` inspects all shards before `fallback_2pc` and strictly rejects `locks.len() > requested_keys.len()`; `BatchGetResponse` response-level `error` lock/error extraction, `5120`-key per-region chunking, partial-lock unlocked-pair retention, and `u64::MAX` read-cache bypass are resolved (`#77`).
6. **Requests (`src/transaction/lock_requests.rs`)**:
   - The keys of an async-commit transaction are always all secondaries and the primary, as client-go does when the status was already known. When client-go has just checked the secondaries, it leaves out those of a region where a lock was missing. Resolving a key twice does no harm, and this way the prewrite lock that was met is always among the keys.
   - `collapse_resolve` shares a region-wide `ResolveLock` including the sender's retries on other replicas, where client-go's `reqCollapse` shares single RPCs; a waiter whose shared request failed sends its own instead of getting the same error.
   - The client's RPC timeout is the 20 s execution limit; client-go waits `ReadTimeoutShort` = 30 s, so that TiKV's own "deadline is exceeded" arrives first.
   - When several regions of an async-commit transaction fail, the first error is returned, not the texts of all.
7. **Group 6 closed-set audit (`dulao5/tidb-rs#598`, `tikv/gc.go` & `tikv/backoff.go`) — `#103` (P1, correctness/availability)**:
   - `CleanupLocks::execute` (`src/request/plan.rs:2559`) calls `reject_shared_locks(&locks)?` instead of expanding `shared_lock_infos` into member locks (`tikv/gc.go:263-270`), aborting `gc()`/`cleanup_locks()` on any region containing foreign-key shared locks (distinct from `#75` and `#93`).
   - `TransactionClient::cleanup_locks` (`src/transaction/client.rs:510,515`) constructs `equal_jitter_backoff(100, 10000, 50)` that is stored in `CleanupLocks.backoff` and never used (`src/request/plan.rs:2603`), while `retry_multi_region` uses 10-attempt `DEFAULT_REGION_BACKOFF` instead of `NewGcResolveLockMaxBackoffer` (`100_000 ms` weighted).
   - `LockResolver::cleanup_locks` (`src/transaction/lock.rs:1522`) aborts with `ResolveLockError` on remaining `Locked` locks instead of `batchResolveLocksInOneRegion` `BoTxnLock` (`#73`) retries + `LocateKey` re-scan fallback (`tikv/gc.go:286-307`).
   - `ScanLockRequest` uses `30 s` (`READ_TIMEOUT_SHORT`) instead of `60 s` (`ReadTimeoutMedium`), and `UnsafeDestroyRangeRequest` uses `30 s` instead of `5 min` (`unsafeDestroyRangeTimeout`) while returning only the first store error.

---

## 5. Traceability Matrix

| `client-go` Symbol | `client-go` Location (`c3b50791b9fb`) | `client-rust` Location | Fidelity | Notes |
|---|---|---|---|---|
| `txnlock.Lock.IsShared` / `reject_shared_locks` | `txnkv/txnlock/lock_resolver.go:207, 291, 605` | `src/transaction/lock.rs` `reject_shared_locks`, `expand_shared_lock` | L1 | Rejects `Op_SharedLock` wrappers directly |
| `txnlock.Lock.IsPessimistic` | `txnkv/txnlock/lock_resolver.go:201-203` | `src/transaction/lock.rs` `is_pessimistic` | L1 | Covers `PessimisticLock` and `SharedPessimisticLock` |
| `txnlock.LockResolver.resolveLocks` | `txnkv/txnlock/lock_resolver.go:497-649` | `src/transaction/lock.rs` `resolve_locks_impl`, `action_for_lock` | L2 | Verified by 25 `lock_resolver.jsonl` govec vectors |
| `txnlock.LockResolver.getTxnStatusFromLock` | `txnkv/txnlock/lock_resolver.go:711-782` | `src/transaction/lock.rs` `LockResolver::get_txn_status_from_lock` | L2 | `TTL == 0` → `u64::MAX`, `TxnNotFound` retry, `PrimaryMismatch` |
| `txnlock.LockResolver.getTxnStatus` | `txnkv/txnlock/lock_resolver.go:802-898` | `src/transaction/lock.rs` `LockResolver::check_txn_status`, `src/transaction/lock_requests.rs` `LockRequests::check_txn_status`, `src/transaction/requests.rs` `TransactionStatusKind::from` | L2 | Non-zero `lock_ttl` yields `Locked(ttl, info.unwrap_or_default())`; unknown `Action` decoded safely (`#76`) |
| `txnlock.LockResolver.resolveAsyncCommitLock` | `txnkv/txnlock/lock_resolver.go:929-1145` | `src/transaction/lock.rs` `LockResolver::action_for_lock`, `src/transaction/lock_requests.rs` `check_all_secondaries`, `resolve_async_commit` | L2 | `CheckSecondaryLocks` + `force_sync_commit` fallback; sync `KeyError` logged & swallowed (`#76`) |
| `txnlock.LockResolver.resolveLock` | `txnkv/txnlock/lock_resolver.go:1204-1271` | `src/transaction/lock_requests.rs` `resolve_lock`, `src/transaction/lock.rs` `resolve_in_background` | L2 | `RESOLVE_LOCK_LITE_THRESHOLD = 16`, primary skip on lite, singleflight, `20s` write timeout (`#76`) |
| `txnlock.LockResolver.BatchResolveLocks` | `txnkv/txnlock/lock_resolver.go:275-402` | `src/transaction/lock.rs` `cleanup_locks`, `batch_resolve_locks` | L2 | Pessimistic rollback isolation, `use_async_commit` gating, `LockMetric::Expired`, `20s` write timeout (`#75`) |
| `txnlock.LockResolver.RecordResolvingLocks` / `UpdateResolvingLocks` / `ResolveLocksDone` / `Resolving` | `txnkv/txnlock/lock_resolver.go:180-255` | `src/transaction/lock.rs` `LockResolverState`, `ResolvingLocksGuard`, `src/transaction/diag.rs` `DiagClient::resolving_locks` | L1 | Snapshot read paths (`get`, `get_at_max_ts`, `batch_get`, `scan`) record via RAII guard across backoff sleeps; Coprocessor excluded |
| `txnsnapshot.KVSnapshot` lock hints | `txnkv/txnsnapshot/snapshot.go:124`, `client_helper.go` | `src/transaction/lock.rs` `ReadLockHints` | L2 | Per-snapshot `resolved_locks` / `committed_locks` |

> Full function-level closed-set inventory for `txnkv/txnlock` (56 functions: 37 mapped, 6 gap, 13 X) is tracked in `dulao5/tidb-rs-tracker` `data/clientgo_funcs.tsv`.
