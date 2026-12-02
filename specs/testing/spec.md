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

## 3. Known Differences

1. **Short lock TTL helper**: `client-go` uses an additional `twoPCShortLockTTL` failpoint (`integration_tests/snapshot_fail_test.go:168`) to shorten the lock TTL in `TestRetryMaxTsPointGetSkipLock`, whereas `client-rust` waits 4 s past the default 3 s prewrite lock TTL (`DEFAULT_LOCK_TTL = 3000 ms`, matching `txn_read_recovers_expired_async_commit_locks` in `tests/failpoint_tests.rs`).
2. **Callback-based pause gate**: `fail = "0.4"`'s built-in `"pause"` action holds `actions.read()` while blocked on its condvar, so `tests/failpoint_tests.rs` uses a `PauseGate` helper via `fail::cfg_callback` (whose `Task::Callback` runs after `actions.read()` is dropped) wrapped in `tokio::task::block_in_place` under `#[tokio::test(flavor = "multi_thread", worker_threads = 4)]` so tasks just spawned into the worker's LIFO slot (such as `resolve_in_background`) keep making progress while the failpoint is paused.

---

## 4. Traceability Matrix

| Reference | Location | `client-rust` location | Fidelity | Notes |
|---|---|---|---|---|
| `txnsnapshot.KVSnapshot.get` (`beforeSendPointGet`) | `txnkv/txnsnapshot/snapshot.go:839` | `src/transaction/transaction.rs` `get_at_max_ts` (`before-send-point-get`) | L1 | Pause/error hook before each MaxTS `Get` attempt |
| `integration_tests.TestRetryMaxTsPointGetSkipLock` | `integration_tests/snapshot_fail_test.go:156-214` | `tests/failpoint_tests.rs` `txn_max_ts_point_get_skip_lock` | L2 | Uses default 3 s TTL + 4 s wait instead of `twoPCShortLockTTL` |
| `integration_tests.TestRetryPointGetResolveTS` | `integration_tests/snapshot_fail_test.go:216-254` | `tests/failpoint_tests.rs` `txn_max_ts_point_get_does_not_push_min_commit_ts` | L2 | Pauses 2PC at `after-prewrite` and checks secondary key MaxTS read + commit |
| `tikv.KVStore.updateSafeTS` | `tikv/kv.go:755-820` | `src/pd/safe_ts.rs` `Inner::update_safe_ts` (`safe-ts-store-error`, `safe-ts-override`), `tests/failpoint_tests.rs` `txn_safe_ts_cache_failpoints` | L2 | Exercises store RPC failure, `u64::MAX` rejection, and monotonic regression skip |
| `internal/client.batchCommandsClient.batchRecvLoop` | `internal/client/client_batch.go:1019-1162` | `src/store/batch.rs` `BatchCommandsClient::run_stream` (`batch-commands-open-error`, `batch-commands-recv-error`), `tests/failpoint_tests.rs` `txn_batch_commands_stream_loss_recovery` | L2 | Exercises mid-flight stream loss, `fail_pending_requests`, and backoff stream recreation |
