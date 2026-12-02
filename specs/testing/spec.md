# Real-Cluster Integration & Failpoint Test Parity (`client-go` Reference)

Reference: `client-go` commit `c3b50791b9fb` (`integration_tests/`, `txnkv/txnsnapshot/snapshot.go`, `tikv/kv.go`, `internal/client/client_batch.go`).

---

## 1. Test Architecture & CI Execution

- **CI workflow (`.github/workflows/ci.yml` + `Makefile`)**:
  - `unit-test`: runs `cargo nextest run --all --no-default-features` (fast, no cluster required).
  - `integration-test-txn`: boots a 3-TiKV + 1-PD `tiup playground v8.5.5` cluster (`MULTI_REGION=1`) and runs `cargo nextest run --all --features "integration-tests" --test-threads 1 txn_`.
  - Any real-cluster test function named `txn_*` in `tests/integration_tests.rs`, `tests/failpoint_tests.rs`, or `tests/sync_transaction_tests.rs` runs automatically on every PR targeting `master`.
- **Failpoint isolation**:
  - Production code uses `fail::fail_point!` (zero runtime cost when `fail/failpoints` is disabled; enabled in `[dev-dependencies]` for test builds).
  - Real-cluster failpoint tests (`tests/failpoint_tests.rs`) run with `#[serial]` and `FailScenario::setup()` / `defer!` failpoint cleanup, using disjoint key bands (`band_bounds(BAND_*)`, `NUM_KEY_BANDS = 10`) so residual async-commit locks from an earlier case cannot perturb lock counts in later cases.
  - Unit failpoint tests in `src/` scope failpoint payloads by unique `store_id` (`safe-ts-store-error`, `safe-ts-override`) or ephemeral server `target` (`batch-commands-open-error`, `batch-commands-recv-error`) so parallel `cargo test --lib` tests never interfere with each other.

---

## 2. Failpoints & Coverage (Slice 1: `MaxTS`, `SafeTsCache`, `BatchCommands` Stream Loss)

### 2.1 `MaxTS` (`u64::MAX`) Point-Get Lock Handling (`src/transaction/transaction.rs`, `tests/failpoint_tests.rs`)

- **Failpoint**: `before-send-point-get` at the top of `get_at_max_ts`'s retry loop (mirroring `client-go` `beforeSendPointGet`, `txnkv/txnsnapshot/snapshot.go:839`).
- **Real-cluster tests**:
  - `txn_max_ts_point_get_skip_lock` (`client-go` `TestRetryMaxTsPointGetSkipLock`, `integration_tests/snapshot_fail_test.go:156-214`): prewrites an expired async-commit transaction, pauses the retrying `MaxTS` point get at `before-send-point-get` (`1*off->pause`) after it resolves the first lock, prewrites a second live async-commit transaction on the same keys, and verifies that resuming the reader bypasses the second transaction via `hints.put_resolved` and returns the first transaction's committed value without resolving the second lock.
  - `txn_max_ts_point_get_does_not_push_min_commit_ts` (`client-go` `TestRetryPointGetResolveTS`, `integration_tests/snapshot_fail_test.go:216-254`): pauses a non-async-commit 2PC transaction between prewrite and commit (`after-prewrite = pause`), verifies a `MaxTS` point get on the secondary key returns `None` immediately without stalling for the lock TTL, and verifies the 2PC transaction commits cleanly and becomes visible at its commit timestamp and at `MaxTS`.

### 2.2 `SafeTsCache` (`src/pd/safe_ts.rs`, `tests/failpoint_tests.rs`)

- **Failpoints**:
  - `safe-ts-store-error`: injects a `StoreSafeTS` RPC failure globally (`return`) or for a specific store ID (`return(<store_id>)`).
  - `safe-ts-override`: overrides a store's `StoreSafeTS` response globally (`return(max)` / `return(<u64>)`) or for a specific store ID (`return(<store_id>:max)` / `return(<store_id>:<u64>)`).
- **Coverage**:
  - Unit (`safe_ts_failpoints_exercise_store_error_max_and_regression_guards`) and real-cluster (`txn_safe_ts_cache_failpoints`): verifies monotonic non-decreasing skip on regressed `safe_ts`, `u64::MAX` rejection, cache preservation across store RPC failures, recovery once failpoints clear, and opt-in background refresh start/stop.

### 2.3 `BatchCommands` Stream Loss (`src/store/batch.rs`, `tests/failpoint_tests.rs`)

- **Failpoints**:
  - `batch-commands-open-error`: injects `Status::unavailable` before opening the `BatchCommands` bidi stream globally (`return`) or for a specific store target (`return(<addr>)`).
  - `batch-commands-recv-error`: injects `Status::unavailable` mid-flight on receiving a `BatchCommandsResponse` (while requests are still pending in `self.batched`) globally or for a specific store target, triggering `fail_pending_requests` and stream recreation.
- **Coverage**:
  - Unit (`batch_commands_failpoints_exercise_stream_loss_and_reopen_recovery`) and real-cluster (`txn_batch_commands_stream_loss_recovery`): pins `grpc_connection_count = 1` with `max_batch_size = 128`, drops the active stream mid-flight during concurrent `get`, `batch_get`, `scan`, and `MaxTS` point get, and also drops the stream with consecutive stream-open failures (`BoTiKVRPC` backoff), verifying transparent caller retry and clean stream recreation.

---

## 3. Real-Cluster Suites (Slice 2: Snapshot, Scan, Split, SafePoint)

Mirrors `client-go/integration_tests/{snapshot_test,scan_test,split_test,safepoint_test}.go` in `tests/client_go_parity_tests.rs` (all prefixed `txn_` so CI's `integration-test-txn` job executes them automatically against the 3-TiKV + 1-PD API V2 `MULTI_REGION=1` cluster).

### 3.1 Snapshot (`tests/client_go_parity_tests.rs`, ref `integration_tests/snapshot_test.go`)

- `txn_snapshot_batch_get_and_not_exist` (`TestBatchGet`, `TestBatchGetNotExist`, `snapshot_test.go:135-151, 252-269`): writes `[1, 100, 191]` keys across regions, verifies `Snapshot::batch_get` (both all-present and with a missing key) against a full `Snapshot::scan`, and cleans up.
- `txn_snapshot_rc_read_skips_uncommitted_lock` (`TestRCRead`, `snapshot_test.go:423-469`): pauses a 2PC writer at `after-prewrite` via `PauseGate` so `keys[0]` holds a live uncommitted lock, verifies `IsolationLevel::Rc` `get` and `batch_get` skip the lock immediately (`< 500 ms`) and return previously committed values, and verifies visibility after commit.
- `txn_snapshot_point_get_skip_txn_lock` (`TestPointGetSkipTxnLock`, `snapshot_test.go:310-341`): verifies `MaxTS` (`u64::MAX`) `Snapshot::get` on a secondary key skips an active 2PC prewrite lock (`< 500 ms`) and sees the committed value after commit.
- `txn_snapshot_concurrent_reads` (`TestSnapshotThreadSafe`, `snapshot_test.go:343-366`): runs 5 concurrent tasks × 30 iterations of `get` and `batch_get` (including a missing key) on both `MaxTS` and fixed-TS snapshots sharing one `TransactionClient`.
- `txn_snapshot_replica_read_modes` (`TestReplicaReadAdjuster`, `snapshot_test.go:495-553`): exercises `Snapshot::set_replica_read` and `ScanOptions::replica_read` across `Leader`, `Follower`, and `Mixed` policies on a 3-TiKV cluster for `get`, `batch_get`, `scan`, and paginated `KVScanner`.

### 3.2 Scan (`tests/client_go_parity_tests.rs`, ref `integration_tests/scan_test.go`)

- `txn_scan_forward_reverse_key_only_and_rc` (`TestScan`, `scan_test.go:103-198`): exercises `[1, 128, 256, 257, 600]` keys across live PD region splits at indices 123 and 456, verifying forward `KVScanner`, reverse `KVScanner`, upper-bounded scans, `key_only` (`ScanOptions::key_only(true)` and `Snapshot::scan_keys`), and `IsolationLevel::Rc` scan skipping an uncommitted prewrite lock.

### 3.3 Split (`tests/client_go_parity_tests.rs`, `tests/common/ctl.rs`, ref `integration_tests/split_test.go`)

- `tests/common/ctl.rs`: adds PD HTTP API helpers `find_region_for_txn_key` (matching API V2 default keyspace prefix `b"x\0\0\0"` + TiKV memcomparable encoding against `GET /pd/api/v1/regions`) and `split_region_at_txn_key` (`POST /pd/api/v1/operators` `split-region` with `policy: "usekey"` and polling until region ID or epoch advances).
- `txn_split_region_live_get_batch_get_and_scan` (`TestSplitBatchGet`, `TestBatchGetUsingAsyncAPI`, `split_test.go:99-181`): warms the client's `RegionCache`, splits the region live at keys 20 and 44 without invalidating the cache, and verifies transparent `EpochNotMatch` recovery across `get`, `batch_get` (with missing keys), and forward/reverse `KVScanner`, followed by a third live split combined with an active prewrite lock.
- `TestStaleEpoch` (`split_test.go:183-208`): already covered in unit tests by `pd::client::tests::on_region_epoch_not_match_updates_cache_without_pd_rpcs` (`src/pd/client.rs`), which populates split halves from `EpochNotMatch.current_regions` with PD RPCs disabled (`NoPdRpcRetryClient`).

### 3.4 SafePoint / GC (`tests/client_go_parity_tests.rs`, ref `integration_tests/safepoint_test.go`)

- `txn_safepoint_gc_monotonic_and_stale_read_validation` (`TestSafePoint`, `safepoint_test.go:99-149`): verifies PD GC safepoint advancement via `TransactionClient::gc`, monotonic non-regression (`client.gc(older_ts) == Ok(false)`), live `validate_read_ts` rejection of `u64::MAX` and future timestamps for stale reads, and normal reads after safepoint updates.
- **Bug fixed while enabling Slice 2 (`src/transaction/requests.rs`)**: `Shardable::apply_shard` for `kvrpcpb::ScanLockRequest` previously set only `self.start_key = shard.0` and left `self.end_key` unbounded (`vec![]`), causing any region error (`EpochNotMatch` during concurrent splits in `gc()` / `cleanup_locks()` / `scan_locks()`) to re-shard across all remaining regions in the cluster exponentially (OOM under active splitting). Now `apply_shard` sets both `self.start_key = shard.0` and `self.end_key = shard.1` (matching `shardable_range!`), guarded by `scan_lock_apply_shard_bounds_end_key_on_retry`.

---

## 4. Real-Cluster Suites (Slice 3: Isolation, Lock Resolution & Shared-Lock Coverage)

Mirrors `client-go/integration_tests/{isolation_test,lock_test,shared_lock_test}.go` in `tests/client_go_parity_tests.rs` (complementing existing real-cluster lock/heartbeat/cleanup tests in `tests/integration_tests.rs` and `tests/failpoint_tests.rs`).

### 4.1 Isolation (`tests/client_go_parity_tests.rs`, ref `integration_tests/isolation_test.go`)

- `txn_isolation_write_write_conflict` (`TestWriteWriteConflict`, `isolation_test.go:135-164`): runs 10 concurrent optimistic writers × 25 commits on a single contended key retrying write-write conflicts, asserting all committed `[start_ts, commit_ts]` intervals are strictly non-overlapping (`writes[i].commit_ts < writes[i+1].start_ts`).
- `txn_isolation_read_write_conflict` (`TestReadWriteConflict`, `isolation_test.go:166-226`): runs 8 concurrent snapshot-isolation readers against a sequential writer advancing versions `0..=15`, verifying every read sees the exact version committed prior to its `start_ts` (no dirty reads, no skipped or regressed versions).

### 4.2 Lock Resolution, TTL & Heartbeat (`tests/client_go_parity_tests.rs`, `src/request/plan.rs`, ref `integration_tests/lock_test.go`)

- **Bug fixed while enabling Slice 3 (`src/request/plan.rs`, `src/request/plan_builder.rs`, `src/transaction/transaction.rs`)**: Optimistic `Committer::prewrite` previously sent all `Locked` key errors through `ResolveLock` and waited out lock backoff (`ResolveLockError` after ~1.5 s, which `tidb-rs` mapped to non-retryable `LockTimeout`/`ResolveLockTimeout`) even when encountering a lock with `lock_version > start_version`. Now `PlanBuilder::resolve_lock_for_optimistic_prewrite` matches `client-go` `actionPrewrite.handleSingleBatch` (`txnkv/transaction/prewrite.go:443-499`): encountering any plain lock or `shared_lock_infos` member with `lock_version > start_ts` returns `Error::KeyError(WriteConflict { reason: Optimistic })` immediately with zero `CheckTxnStatus` RPCs (guarded by `optimistic_prewrite_early_write_conflict_on_larger_ts_plain_and_shared_lock`).
- `txn_lock_resolve_on_get_batch_get_scan_and_key_only` (`TestScanLockResolveWithGet`, `TestScanLockResolveWithSeek`, `TestScanLockResolveWithSeekKeyOnly`, `TestScanLockResolveWithBatchGet`, `TestCleanLock`, `lock_test.go:148-235`): seeds 4 disjoint alphabet subsets with both committed-primary/uncommitted-secondary locks (`Put` + `Delete` via `before-commit-secondary = return(0)`) and expired uncommitted prewrite locks (`after-prewrite = return`), plus a 5th subset locking all 26 keys `a..=z` as individual uncommitted primaries (`TestCleanLock`), then verifies lock resolution across `get`, `batch_get`, forward `KVScanner`, `key_only` `KVScanner`, and optimistic overwrite.
- `txn_lock_check_status_resolve_lock_info_and_heartbeat` (`TestZeroMinCommitTS` L2; `TestTxnHeartBeat`, `TestCheckTxnStatusTTL`, `TestCheckTxnStatus`, `TestResolveLocksForRead` L3; `lock_test.go:257-368, 581-608, 933-1007`): exercises explicit `Transaction::send_heart_beat` (including TiKV rejection after external lock rollback), `TransactionClient::mvcc_get_by_key`, `TestZeroMinCommitTS` (`min_commit_ts == 0` with both `caller_start_ts = 0` waiting and `caller_start_ts = u64::MAX` pushing `min_commit_ts` while keeping the lock intact), and `TransactionClient::resolve_lock_info` (`for_read = false/true`) across live and expired TTL.
- `txn_lock_prewrite_encounters_larger_ts_and_batch_resolve` (`TestPrewriteEncountersLargerTsLock`, `TestBatchResolveLocks`, `lock_test.go:514-569, 896-931`): verifies (a) while `t2` (`start_ts > t1.start_ts`) stays paused at `after-prewrite`, `t1.commit()` fails within `< 1 s` with `Error::KeyError(WriteConflict { reason: Optimistic })` and `t2` subsequently commits cleanly, and (b) multi-region `cleanup_locks` across a live PD split immediately resolves strictly UNEXPIRED locks (no TTL sleep), rolling back the 2PC transaction and recovering/committing the async-commit transaction.
- **Cross-referenced existing real-cluster coverage** (already in CI via `txn_*`):
  - Auto-heartbeat vs `NoHeartbeat` TTL expiry: `tests/integration_tests.rs::txn_pessimistic_heartbeat`, `tests/failpoint_tests.rs::txn_optimistic_heartbeat`.
  - Pessimistic lock contention, error recovery & rollback after prewrite: `tests/integration_tests.rs::{txn_lock_keys,txn_lock_keys_error_handle,txn_pessimistic_rollback}`, `tests/failpoint_tests.rs::{txn_pessimistic_rollback_clears_prewrite_locks,txn_pessimistic_rollback_retry_clears_prewrite_locks}`.
  - Batched `cleanup_locks`, `resolve_locks`, and async-commit lock recovery: `tests/failpoint_tests.rs::{txn_cleanup_locks_batch_size,txn_cleanup_async_commit_locks,txn_cleanup_range_async_commit_locks,txn_cleanup_2pc_locks,txn_resolve_locks,txn_read_recovers_expired_async_commit_locks}`.

### 4.3 Shared-Lock Coverage (`src/transaction/lock.rs`, `src/request/keyspace.rs`, ref `integration_tests/shared_lock_test.go`)

- `client-rust` does not yet expose `LockCtx.InShareMode` acquisition on `Transaction::lock_keys`, so live `InShareMode` acquisition tests from `client-go/integration_tests/shared_lock_test.go` cannot run against TiKV until shared-lock acquisition is implemented.
- Per TiKV's `kvrpcpb.LockInfo.shared_lock_infos` contract, `client-rust` enforces shared-lock wrapper refusal (`reject_shared_locks`) on `resolve_locks_impl`, `LockResolver::cleanup_locks`, and `CleanupLocks::execute`, coprocessor member expansion (`expand_shared_lock`), optimistic and pessimistic prewrite member expansion (with optimistic early `WriteConflict` detection), and API V2 keyspace conversion on `shared_lock_infos`, verified by:
  - `transaction::lock::tests::shared_lock_wrappers_are_refused_members_are_not` (`src/transaction/lock.rs`)
  - `transaction::lock::tests::resolve_locks_impl_refuses_shared_lock_wrapper_and_resolves_member` (`src/transaction/lock.rs`)
  - `request::plan::test::optimistic_prewrite_early_write_conflict_on_larger_ts_plain_and_shared_lock` (`src/request/plan.rs`)
  - `request::keyspace::tests::shared_lock_wrapper_keys_are_converted_alongside_their_members` (`src/request/keyspace.rs`)

---

## 5. Real-Cluster Suites & Protocol Fixes (Slice 4: 1PC, Async Commit, 2PC & Pessimistic)

Mirrors `client-go/integration_tests/{1pc_test,async_commit_test,2pc_test}.go` in `tests/client_go_parity_tests.rs` and fixes four prewrite / commit protocol bugs discovered during parity auditing and live 3-TiKV testing.

### 5.1 Protocol Bugs Fixed in Slice 4

1. **`PrewriteRequest::apply_shard` (`src/transaction/requests.rs`)**: previously checked `!self.mutations.iter().any(|m| m.key == self.primary_lock)` **before** assigning `self.mutations = shard`, so `self.mutations` still held the whole transaction and `self.secondaries` was never cleared on secondary shards; additionally, checking `try_one_pc` via `self.secondaries.len() + 1` broke when `secondaries` was cleared or omitted for 1PC-only requests. Now `apply_shard` checks `has_primary` on `shard`, disables `try_one_pc` when `!has_primary || shard.len() != self.mutations.len()` (before overwriting `self.mutations`), and clears `secondaries` whenever `!self.use_async_commit || !has_primary` (`Committer::prewrite` also only populates `secondaries` when `use_async_commit` is enabled, matching `prewrite.go:189-194`; guarded by `prewrite_apply_shard_clears_secondaries_and_one_pc_on_split_shards`).
2. **1PC & Async-Commit `min_commit_ts` / `max_commit_ts` linearizability (`src/transaction/transaction.rs`, ref `txnkv/transaction/2pc.go:1776-1801, 2112-2132`, `prewrite.go:121-125, 143-148`)**: previously `Committer::prewrite` left `min_commit_ts = 0` and `max_commit_ts = 0` (`// FIXME set max_commit_ts and min_commit_ts`), allowing a transaction with smaller `start_ts` that commits AFTER a concurrent transaction on disjoint keys to receive a smaller `commit_ts` from TiKV (reproduced directly by `Test1PCLinearizability` and `TestAsyncCommitLinearizability` on live 3-TiKV). Now `Committer::commit` fetches a fresh PD TSO before starting prewrite whenever `async_commit || try_one_pc` (so PD TSO errors before prewrite are never misclassified as `UndeterminedError`), sets `min_commit_ts = max(latest_ts + 1, max(start_ts, for_update_ts) + 1)` and `max_commit_ts = start_ts + (elapsed_ms + 2000) << 18`, and ensures pessimistic async-commit `lock_ttl` exceeds `max_commit_ts - start_ts` while keeping plain 2PC at `min_commit_ts = 0` with zero extra TSO RPCs (guarded by `one_pc_and_async_commit_prewrite_sets_min_and_max_commit_ts`).
3. **1PC & Async-Commit fallback to 2PC (`src/transaction/transaction.rs`, ref `txnkv/transaction/prewrite.go:378-420`)**:
   - Single-region `try_one_pc` previously returned `Err(Error::OnePcFailure)` when TiKV returned `one_pc_commit_ts == 0` (leaving prewrite locks uncommitted); now it validates `min_commit_ts == 0` (else `Error::ProtocolViolation`), disables `try_one_pc` and `async_commit`, and finishes cleanly via normal 2PC `commit_primary_with_retry` + `commit_secondary`.
   - `async_commit` previously ignored `min_commit_ts == 0` (`// FIXME: min_commit_ts == 0 => fallback to normal 2PC`), risking a commit at timestamp `0`; now if any shard returns `min_commit_ts == 0`, `async_commit` is cleared and `commit()` falls back to normal 2PC (guarded by `one_pc_and_async_commit_zero_ts_fall_back_to_2pc`).
4. **Pessimistic prewrite `shared_lock_infos` expansion (`src/request/plan.rs`, `src/request/plan_builder.rs`, `src/transaction/transaction.rs`, closes `dulao5/tidb-rs#650`)**: replaced `ResolveLock::optimistic_prewrite: bool` with `PrewriteLockMode::{None, Optimistic, Pessimistic}` and added `PlanBuilder::resolve_lock_for_pessimistic_prewrite`, so pessimistic prewrites expand non-empty `shared_lock_infos` into member locks before resolution (matching `prewrite.go:443-467`) without triggering the optimistic-only early `WriteConflict` exit.

### 5.2 Real-Cluster Suites (`tests/client_go_parity_tests.rs`)

- **Suite 7 — One-Phase Commit (`1pc_test.go`)**:
  - `txn_one_pc_basic_isolation_and_multi_region_fallback` (`Test1PC`, `Test1PCIsolation`, `Test1PCDisallowMultiRegion`, `Test1PCLinearizability`, `1pc_test.go:65-245`): verifies single-region multi-key 1PC commits bypass `commit_secondary` (0 locks even under `before-commit-secondary = return(0)`), atomic MVCC visibility at `commit_ts` vs `commit_ts - 1`, 1PC Snapshot Isolation, linearizability (`t2` committing before `t1` gets smaller `commit_ts`), and transparent 1PC→2PC fallback across a live PD region split.
- **Suite 8 — Async Commit (`async_commit_test.go`)**:
  - `txn_async_commit_repeatable_read_and_multi_region` (`TestRepeatableRead`, `TestAsyncCommitLinearizability`, `TestPessimisticTxnResolveAsyncCommitLock`, `async_commit_test.go:397-453, 595-611`): verifies repeatable read for both optimistic and pessimistic async-commit transactions, async-commit linearizability, and a pessimistic transaction recovering/committing an expired multi-region async-commit lock via `get_for_update`.
- **Suite 9 — 2PC & Pessimistic (`2pc_test.go`)**:
  - `txn_two_pc_commit_rollback_delete_your_writes_and_multi_region` (`TestCommitRollback`, `TestPrewriteRollback`, `TestDeleteAllYourWrites`, `TestCommitMultipleRegions`, `2pc_test.go:196-286, 1839-1857, 2620-2638`): exercises commit vs rollback + `OperationAfterCommitError`, delete-all-your-writes across 3 live-split regions (optimistic & pessimistic), and atomic 32-key multi-region 2PC commits (optimistic & pessimistic).
  - `txn_pessimistic_lock_values_primary_conflict_and_rollback` (`TestPessimisticLockReturnValues`, `TestPessimisticPrewriteRequest`, `TestPessimisticLockPrimary`, `2pc_test.go:676-688, 764-813, 2050-2085`): verifies `get_for_update` / `batch_get_for_update` advancing `for_update_ts` to read values committed after `start_ts` (and skipping missing keys), cross-region pessimistic contention & retry after holder commit, and zero residual locks on both mutated and lock-only keys via `scan_locks` and `mvcc_get_by_key`.

---

## 6. Known Differences

1. **Short lock TTL helper**: `client-go` uses an additional `twoPCShortLockTTL` failpoint (`integration_tests/snapshot_fail_test.go:168`) to shorten the lock TTL in `TestRetryMaxTsPointGetSkipLock`, whereas `client-rust` waits 4 s past the default 3 s prewrite lock TTL (`DEFAULT_LOCK_TTL = 3000 ms`, matching `txn_read_recovers_expired_async_commit_locks` in `tests/failpoint_tests.rs`).
2. **Callback-based pause gate**: `fail = "0.4"`'s built-in `"pause"` action holds `actions.read()` while blocked on its condvar, so `tests/failpoint_tests.rs` and `tests/client_go_parity_tests.rs` use a `PauseGate` helper via `fail::cfg_callback` (whose `Task::Callback` runs after `actions.read()` is dropped) wrapped in `tokio::task::block_in_place` under `#[tokio::test(flavor = "multi_thread", worker_threads = 4)]` so tasks just spawned into the worker's LIFO slot (such as `resolve_in_background`) keep making progress while the failpoint is paused.
3. **Draining background secondary commits**: `Transaction::commit()` spawns `commit_secondary` in a detached Tokio task; `tests/client_go_parity_tests.rs` polls `scan_locks` via `wait_for_no_locks` (plus a 20 ms heuristic grace period) before returning so Tokio runtime teardown does not cancel an in-flight secondary commit or leave residual locks.
4. **Unexposed `client-go` snapshot APIs**: `client-rust::Snapshot` does not yet expose `WithReturnCommitTS`, a snapshot read cache (`SnapCache`), `SnapshotRuntimeStats::FormatStats`, or a callback `ReplicaReadAdjuster`, so `TestGetAndBatchGetWithReturnCommitTS`, `TestSnapshotCache`, `TestSnapshotCacheBypassMaxUint64`, and `TestSnapshotRuntimeStats` (`snapshot_test.go:153-250, 368-421, 471-493`) are deferred until those APIs exist; replica-read routing is exercised directly via `Snapshot::set_replica_read` (`Leader` / `Follower` / `Mixed`).
5. **Client-side `SafePointCache` (`ErrGCTooEarly`)**: `client-go`'s `TestSafePoint` asserts client-side `SafePointCache::CheckVisibility` rejection (`ErrGCTooEarly` / `9001`). In this stack, `SafePointCache` currently lives in `tidb-rs/crates/store` rather than `client-rust::Snapshot`, so `txn_safepoint_gc_monotonic_and_stale_read_validation` exercises PD-side `gc()` monotonicity and `validate_read_ts()` directly.
6. **Unexposed `client-go` lock & status APIs**: `client-rust` does not yet expose custom `advise_lock_ttl` on `send_heart_beat`, raw `CheckTxnStatus` `TransactionStatus` (`action`/`commit_ts`) or `ResolveLocksForRead` (`resolved`/`committed` lists) on `TransactionClient`, `LockCtx.InShareMode` (shared-lock acquisition), `LockCtx.LockWaitTime` / `MaxExecutionDeadline` / `WaitChain` deadlock reporting, `AggressiveLocking`, `SetScope` (multi-DC txn scope), `TxnCommitCounter` metrics, `AssertionLevel`, or `Committer.SetMaxCommitTS` (forcing async-commit fallback via invalid `max_commit_ts`). Accordingly, `TestTxnHeartBeat`, `TestCheckTxnStatus*`, `TestResolveLocksForRead`, and `TestPessimisticLockPrimary` are mapped L3 in the live suite (with `CheckTxnStatus` / `ResolveLocksForRead` classification covered at L2 by `src/transaction/lock.rs::test_resolve_locks_for_read_classifies`), and `shared_lock_test.go`, `Test1PCWithMultiDC`, `TestAsyncCommitWithMultiDC`, `TestTxnCommitCounter`, `TestDeadlockReportWaitChain`, `TestLockWaitTimeLimit`, `TestAggressiveLocking*`, `TestPrewriteCheckForUpdateTS`, `TestPessimisticLockMaxExecutionTime`, and `Test*FallenBackFromAsyncCommit` are deferred until those APIs land in `client-rust`.

---

## 7. Traceability Matrix

| Reference | Location | `client-rust` location | Fidelity | Notes |
|---|---|---|---|---|
| `txnsnapshot.KVSnapshot.get` (`beforeSendPointGet`) | `txnkv/txnsnapshot/snapshot.go:839` | `src/transaction/transaction.rs` `get_at_max_ts` (`before-send-point-get`) | L1 | Pause/error hook before each MaxTS `Get` attempt |
| `integration_tests.TestRetryMaxTsPointGetSkipLock` | `integration_tests/snapshot_fail_test.go:156-214` | `tests/failpoint_tests.rs` `txn_max_ts_point_get_skip_lock` | L2 | Uses default 3 s TTL + 4 s wait instead of `twoPCShortLockTTL` |
| `integration_tests.TestRetryPointGetResolveTS` | `integration_tests/snapshot_fail_test.go:216-254` | `tests/failpoint_tests.rs` `txn_max_ts_point_get_does_not_push_min_commit_ts` | L2 | Pauses 2PC at `after-prewrite` and checks secondary key MaxTS read + commit |
| `tikv.KVStore.updateSafeTS` | `tikv/kv.go:755-820` | `src/pd/safe_ts.rs` `Inner::update_safe_ts` (`safe-ts-store-error`, `safe-ts-override`), `tests/failpoint_tests.rs` `txn_safe_ts_cache_failpoints` | L2 | Exercises store RPC failure, `u64::MAX` rejection, and monotonic regression skip |
| `internal/client.batchCommandsClient.batchRecvLoop` | `internal/client/client_batch.go:1019-1162` | `src/store/batch.rs` `BatchCommandsClient::run_stream` (`batch-commands-open-error`, `batch-commands-recv-error`), `tests/failpoint_tests.rs` `txn_batch_commands_stream_loss_recovery` | L2 | Exercises mid-flight stream loss, `fail_pending_requests`, and backoff stream recreation |
| `integration_tests.TestBatchGet` / `TestBatchGetNotExist` | `integration_tests/snapshot_test.go:135-151, 252-269` | `tests/client_go_parity_tests.rs` `txn_snapshot_batch_get_and_not_exist` | L2 | Multi-region `batch_get` across 1/100/191 rows vs full scan |
| `integration_tests.TestRCRead` | `integration_tests/snapshot_test.go:423-469` | `tests/client_go_parity_tests.rs` `txn_snapshot_rc_read_skips_uncommitted_lock` | L2 | `IsolationLevel::Rc` `get` + `batch_get` bypass live prewrite lock |
| `integration_tests.TestPointGetSkipTxnLock` | `integration_tests/snapshot_test.go:310-341` | `tests/client_go_parity_tests.rs` `txn_snapshot_point_get_skip_txn_lock` | L2 | `MaxTS` point get skips secondary prewrite lock and reads after commit |
| `integration_tests.TestSnapshotThreadSafe` | `integration_tests/snapshot_test.go:343-366` | `tests/client_go_parity_tests.rs` `txn_snapshot_concurrent_reads` | L2 | 5 concurrent tasks × 30 iterations of `get` + `batch_get` |
| `integration_tests.TestReplicaReadAdjuster` | `integration_tests/snapshot_test.go:495-553` | `tests/client_go_parity_tests.rs` `txn_snapshot_replica_read_modes` | L3 | Covers `Leader` / `Follower` / `Mixed` on 3-TiKV; adjuster callback not yet in `client-rust` |
| `integration_tests.TestScan` | `integration_tests/scan_test.go:103-198` | `tests/client_go_parity_tests.rs` `txn_scan_forward_reverse_key_only_and_rc` | L2 | Forward/reverse/bounded/`key_only`/RC scan across live region splits |
| `integration_tests.TestSplitBatchGet` / `TestBatchGetUsingAsyncAPI` | `integration_tests/split_test.go:99-181` | `tests/client_go_parity_tests.rs` `txn_split_region_live_get_batch_get_and_scan`, `tests/common/ctl.rs` | L2 | Live PD `split-region` without cache invalidation; exercises `EpochNotMatch` on `get`/`batch_get`/`scan` + lock |
| `integration_tests.TestStaleEpoch` | `integration_tests/split_test.go:183-208` | `src/pd/client.rs` `on_region_epoch_not_match_updates_cache_without_pd_rpcs` | L2 | Existing unit test verifying split-cache update from `current_regions` with PD RPCs disabled |
| `integration_tests.TestSafePoint` | `integration_tests/safepoint_test.go:99-149` | `tests/client_go_parity_tests.rs` `txn_safepoint_gc_monotonic_and_stale_read_validation` | L2 | Tests PD `gc()` monotonicity & `validate_read_ts()`; client-side `SafePointCache` lives in `tidb-rs/crates/store` |
| `integration_tests.TestWriteWriteConflict` | `integration_tests/isolation_test.go:135-164` | `tests/client_go_parity_tests.rs` `txn_isolation_write_write_conflict` | L2 | 10 concurrent optimistic writers × 25 commits; asserts non-overlapping `[start_ts, commit_ts]` |
| `integration_tests.TestReadWriteConflict` | `integration_tests/isolation_test.go:166-226` | `tests/client_go_parity_tests.rs` `txn_isolation_read_write_conflict` | L2 | 8 concurrent SI readers vs 15 sequential writes; asserts strict SI monotonicity without swallowing errors or `None` |
| `integration_tests.TestScanLockResolveWith{Get,Seek,SeekKeyOnly,BatchGet}` / `TestCleanLock` | `integration_tests/lock_test.go:148-235` | `tests/client_go_parity_tests.rs` `txn_lock_resolve_on_get_batch_get_scan_and_key_only` | L2 | Resolves committed-primary + expired-uncommitted locks via `get`/`batch_get`/`KVScanner`/`key_only`, plus 26-primary `TestCleanLock` |
| `integration_tests.TestZeroMinCommitTS` | `integration_tests/lock_test.go:581-608` | `tests/client_go_parity_tests.rs` `txn_lock_check_status_resolve_lock_info_and_heartbeat` | L2 | Asserts `min_commit_ts == 0` lock waits at `caller_start_ts = 0` and pushes `min_commit_ts` (`0`) at `u64::MAX` |
| `integration_tests.TestTxnHeartBeat` / `TestCheckTxnStatus*` / `TestResolveLocksForRead` | `integration_tests/lock_test.go:257-368, 933-1007` | `tests/client_go_parity_tests.rs` `txn_lock_check_status_resolve_lock_info_and_heartbeat`, `src/transaction/lock.rs` `test_resolve_locks_for_read_classifies` | L3 | Live heartbeat + external-rollback rejection, `mvcc_get_by_key`, `resolve_lock_info`; raw status/custom TTL APIs unexposed |
| `transaction.actionPrewrite.handleSingleBatch` / `TestPrewriteEncountersLargerTsLock` | `txnkv/transaction/prewrite.go:443-499`, `integration_tests/lock_test.go:896-931` | `src/request/plan.rs` `ResolveLock::execute`, `tests/client_go_parity_tests.rs` `txn_lock_prewrite_encounters_larger_ts_and_batch_resolve` | L1 / L2 | Immediate `WriteConflict` on larger-TS plain/shared locks without waiting for TTL; pessimistic prewrite expands shared locks (`#650`); live test keeps `t2` paused and asserts `< 1 s` `WriteConflict` |
| `integration_tests.TestBatchResolveLocks` | `integration_tests/lock_test.go:514-569` | `tests/client_go_parity_tests.rs` `txn_lock_prewrite_encounters_larger_ts_and_batch_resolve` | L2 | Multi-region `cleanup_locks` resolves strictly unexpired 2PC & async-commit locks immediately without TTL sleep |
| `txnlock.LockResolver.resolveLocks` (shared-lock refusal) | `txnkv/txnlock/lock_resolver.go:291, 605`, `integration_tests/shared_lock_test.go` | `src/transaction/lock.rs` `resolve_locks_impl_refuses_shared_lock_wrapper_and_resolves_member` | L2 | Unit coverage of shared-lock wrapper refusal & member resolution; live `InShareMode` acquisition deferred |
| `transaction.twoPhaseCommitter.execute` / `calculateMaxCommitTS` (1PC & AsyncCommit bounds) | `txnkv/transaction/2pc.go:1776-1801, 2112-2132`, `prewrite.go:121-125, 143-148` | `src/transaction/transaction.rs` `Committer::commit` / `prewrite` | L1 | Fetches fresh PD TSO before prewrite for `min_commit_ts` (`>= latest_ts + 1`) and `max_commit_ts` (`+ 2 s` safe window), preserving linearizability |
| `transaction.actionPrewrite.buildPrewriteRequest` / `handleSingleBatch` (1PC & AsyncCommit fallback) | `txnkv/transaction/prewrite.go:189-194, 378-420` | `src/transaction/requests.rs` `PrewriteRequest::apply_shard`, `src/transaction/transaction.rs` `Committer::prewrite` | L1 | Fixes `apply_shard` `secondaries`/`try_one_pc` gating & 1PC/async-commit zero-TS fallback to 2PC |
| `integration_tests.Test1PC` / `Test1PCIsolation` / `Test1PCDisallowMultiRegion` / `Test1PCLinearizability` | `integration_tests/1pc_test.go:65-245` | `tests/client_go_parity_tests.rs` `txn_one_pc_basic_isolation_and_multi_region_fallback` | L2 | Single-region 1PC bypasses `commit_secondary`, MVCC overwrite, SI, linearizability, and live multi-region split fallback to 2PC |
| `integration_tests.TestRepeatableRead` / `TestAsyncCommitLinearizability` / `TestPessimisticTxnResolveAsyncCommitLock` | `integration_tests/async_commit_test.go:397-453, 595-611` | `tests/client_go_parity_tests.rs` `txn_async_commit_repeatable_read_and_multi_region` | L2 | Optimistic & pessimistic async-commit repeatable read, linearizability, and pessimistic recovery of expired multi-region async-commit lock |
| `integration_tests.TestCommitRollback` / `TestPrewriteRollback` / `TestDeleteAllYourWrites` / `TestCommitMultipleRegions` | `integration_tests/2pc_test.go:196-286, 1839-1857, 2620-2638` | `tests/client_go_parity_tests.rs` `txn_two_pc_commit_rollback_delete_your_writes_and_multi_region` | L2 | Commit/rollback, `OperationAfterCommitError`, delete-all-your-writes across 3 regions, and 32-key atomic multi-region 2PC (optimistic & pessimistic) |
| `integration_tests.TestPessimisticLockReturnValues` / `TestPessimisticPrewriteRequest` / `TestPessimisticLockPrimary` | `integration_tests/2pc_test.go:676-688, 764-813, 2050-2085` | `tests/client_go_parity_tests.rs` `txn_pessimistic_lock_values_primary_conflict_and_rollback` | L2 / L3 | `get_for_update` / `batch_get_for_update` `for_update_ts` advancement, cross-region contention & commit/rollback lock cleanup (`TestPessimisticLockPrimary` L3 without `LockWaitTime`) |
