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

## 4. Known Differences

1. **Short lock TTL helper**: `client-go` uses an additional `twoPCShortLockTTL` failpoint (`integration_tests/snapshot_fail_test.go:168`) to shorten the lock TTL in `TestRetryMaxTsPointGetSkipLock`, whereas `client-rust` waits 4 s past the default 3 s prewrite lock TTL (`DEFAULT_LOCK_TTL = 3000 ms`, matching `txn_read_recovers_expired_async_commit_locks` in `tests/failpoint_tests.rs`).
2. **Callback-based pause gate**: `fail = "0.4"`'s built-in `"pause"` action holds `actions.read()` while blocked on its condvar, so `tests/failpoint_tests.rs` and `tests/client_go_parity_tests.rs` use a `PauseGate` helper via `fail::cfg_callback` (whose `Task::Callback` runs after `actions.read()` is dropped) wrapped in `tokio::task::block_in_place` under `#[tokio::test(flavor = "multi_thread", worker_threads = 4)]` so tasks just spawned into the worker's LIFO slot (such as `resolve_in_background`) keep making progress while the failpoint is paused.
3. **Unexposed `client-go` snapshot APIs**: `client-rust::Snapshot` does not yet expose `WithReturnCommitTS`, a snapshot read cache (`SnapCache`), `SnapshotRuntimeStats::FormatStats`, or a callback `ReplicaReadAdjuster`, so `TestGetAndBatchGetWithReturnCommitTS`, `TestSnapshotCache`, `TestSnapshotCacheBypassMaxUint64`, and `TestSnapshotRuntimeStats` (`snapshot_test.go:153-250, 368-421, 471-493`) are deferred until those APIs exist; replica-read routing is exercised directly via `Snapshot::set_replica_read` (`Leader` / `Follower` / `Mixed`).
4. **Client-side `SafePointCache` (`ErrGCTooEarly`)**: `client-go`'s `TestSafePoint` asserts client-side `SafePointCache::CheckVisibility` rejection (`ErrGCTooEarly` / `9001`). In this stack, `SafePointCache` currently lives in `tidb-rs/crates/store` rather than `client-rust::Snapshot`, so `txn_safepoint_gc_monotonic_and_stale_read_validation` exercises PD-side `gc()` monotonicity and `validate_read_ts()` directly.

---

## 5. Traceability Matrix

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
