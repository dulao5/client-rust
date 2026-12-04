# Transaction Write Path (2PC / Pessimistic / Async Commit / 1PC) Parity Spec

Baseline reference: `client-go` commit `c3b50791b9fb` (as pinned by TiDB v8.5.8).

This document records the behavior of `client-go` (`txnkv/transaction/`), the corresponding `client-rust` implementation (`src/transaction/transaction.rs`, `src/transaction/requests.rs`, `src/transaction/buffer.rs`), and known differences.

---

## 1. Two-Phase Commit (`twoPhaseCommitter.execute`)

### 1.1 `client-go` behavior

- `txnkv/transaction/2pc.go:1730-2135` (`twoPhaseCommitter.execute`, `calculateMaxCommitTS`, `checkSchemaValid`):
  - **Pre-prewrite timestamp setup (`:1776-1801`)**:
    - Every prewrite sets `min_commit_ts >= max(start_ts, for_update_ts) + 1` (`prewrite.go:121-125`).
    - When `useAsyncCommit || tryOnePC`, fetches a fresh PD TSO (`latestTS`) before prewrite begins (`minCommitTS = max(minCommitTS, latestTS + 1)`) and calls `calculateMaxCommitTS` (`:2112-2132`), computing `currentTS = startTS + ComposeTS(elapsedMs, 0)`, calling `checkSchemaValid(ctx, currentTS, schemaVer)`, and setting `maxCommitTS = currentTS + ComposeTS(SafeWindow, 0)` (default `SafeWindow = 2s`).
  - **Prewrite (`prewrite.go`)**:
    - Shards mutations by region (`groupKeysByRegion`), setting `secondaries` on the primary shard for async commit and `try_one_pc` only when the entire transaction fits in a single region (`len(batches) == 1`).
    - `is_retry_request` is set to `true` only on retry attempts after an error/retry (`send_times > 0`), NOT on clean multi-region fan-out.
    - If TiKV returns `one_pc_commit_ts != 0` on a single-region 1PC prewrite, the transaction is committed in 1 RTT. If `one_pc_commit_ts == 0` (1PC fallback), `min_commit_ts` must be `0` and the committer falls back to standard 2PC (`prewrite.go:378-389`).
    - If TiKV returns `min_commit_ts == 0` on any async-commit shard, the committer disables async commit and falls back to standard 2PC (`prewrite.go:407-420`).
    - Any unknown/gRPC outcome during async-commit or 1PC prewrite marks the transaction undetermined (`ErrResultUndetermined`).
  - **Primary commit (`commit.go`, `2pc.go:1910-1980`)**:
    - For standard 2PC (and fallbacks), fetches `commitTS` from PD, validates `checkSchemaValid(ctx, commitTS, schemaVer)` (`:1933-1938`), and sends `Commit` to the primary key.
    - On `KeyError.CommitTsExpired` (when `min_commit_ts - attempted_commit_ts <= 3600000 << 18`), retries `Commit` with a newly fetched `commitTS` (re-checking schema validity).
    - On `UndeterminedResult` or transport/gRPC error during primary commit, marks `undetermined = true` and returns `ErrResultUndetermined` without retrying.
  - **Secondary commit**:
    - Once primary commit (or async-commit prewrite) succeeds, commits secondary keys asynchronously in the background.

### 1.2 `client-rust` implementation

- `src/transaction/transaction.rs` (`Transaction`, `Committer`, `SchemaValidator`, `TransactionOptions`), `src/transaction/requests.rs` (`PrewriteRequest::apply_shard`):
  - **Schema-validity hook (`#59`)**:
    - `Transaction::set_schema_validator` / `clear_schema_validator` registers `SchemaValidator = Arc<dyn Fn(u64) -> Result<()> + Send + Sync>`.
    - `Committer::check_schema_valid(check_ts)` (with failpoint `fail-check-schema-valid`) is invoked at both `client-go` commit gates:
      1. Before prewrite in async-commit / 1PC mode with `current_ts` (`2pc.go:2112-2120`), aborting before any prewrite RPC is sent and without returning `UndeterminedError`.
      2. After fetching `commit_version` and before sending `Commit` on the primary key in `Committer::commit_primary` (`2pc.go:1933-1938`), covering normal 2PC, async-commit/1PC fallbacks, and `CommitTsExpired` retries.
  - **Prewrite (`Committer::prewrite` & `PrewriteRequest::apply_shard`)**:
    - Computes `min_floor = max(start_ts, for_update_ts) + 1`; fetches fresh PD `latest_ts` and computes `max_commit_ts = current_ts + (2_000 << 18)` when `async_commit || try_one_pc`.
    - Ensures pessimistic async-commit lock TTL exceeds `(max_commit_ts - start_ts) / ms + 1`.
    - `PrewriteRequest::apply_shard` preserves `secondaries` on the primary shard, clears `secondaries` on secondary shards, and disables `try_one_pc` whenever a transaction splits across regions.
    - Handles 1PC fallback (`one_pc_commit_ts == 0`, asserting `min_commit_ts == 0`) and async-commit fallback (`any(min_commit_ts == 0)`).
    - Marks unknown/gRPC prewrite failures as `Error::UndeterminedError` when `async_commit || try_one_pc`.
  - **Primary & secondary commit**:
    - `Committer::commit_primary_with_retry` retries `CommitTsExpired` (guarding primary key identity and `min_commit_ts - attempted_commit_ts <= 943718400000`), marks `self.undetermined = true` on unknown/gRPC errors, and spawns background `commit_secondary`.
  - **Auto-heartbeat**:
    - Spawns background `TxnHeartBeat` loop (`Transaction::start_auto_heartbeat`) for active optimistic/pessimistic transactions with fixed/default heartbeat intervals.

---

## 2. Pessimistic Locking & Rollback

### 2.1 `client-go` behavior

- `txnkv/transaction/pessimistic.go`, `txnkv/transaction/txn.go`:
  - `LockKeys` sends `PessimisticLock` with `for_update_ts`, `lock_ttl`, `return_values`, `wait_timeout`, `wake_up_mode`, resolving encountered locks and retrying `WriteConflict` with a refreshed `for_update_ts` (in RC/pessimistic retry loops).
  - `Rollback` sends `PessimisticRollback` for pessimistic locks and `BatchRollback` for prewritten keys.

### 2.2 `client-rust` implementation

- `src/transaction/transaction.rs` (`lock_keys`, `batch_get_for_update`, `pessimistic_lock`, `rollback`):
  - Tracks `TransactionKind::Pessimistic(for_update_ts)` and `prewritten: bool` so `rollback()` cleans both pessimistic locks and any prewritten 2PC locks even after status transitions to `StartedRollback`.
  - Verified against live 3-TiKV `client-go` ↔ `client-rust` interop (`tests/go_interop_tests.rs`) across crashed 2PC, committed-primary/crashed-secondary, crashed pessimistic locks, crashed full & partial 3-region async commit, 1PC, and reverse Rust→Go async-commit recovery.

---

## 3. Known Differences

1. **Upfront single-region 1PC gating (`checkOnePC`)**: `client-go` checks `len(batches) == 1` before dispatching 1PC prewrite so multi-region transactions never treat prewrite RPC errors as `UndeterminedError` on the 1PC path. `client-rust` disables `try_one_pc` inside `PrewriteRequest::apply_shard` during sharding, so an RPC error on a sharded `try_one_pc` prewrite conservatively reports `Error::UndeterminedError` (safe direction).
2. **Pipelined DML (`IsPipelined`) & binlog writes**: Not implemented in `client-rust` (unused by `tidb-rs` v8.5.8 baseline).
3. **`CommitTSUpperBoundCheck` & `MaxTxnTimeUse`**: `client-go` validates `IsExpired(startTS, MaxTxnTimeUse)` and an optional `commitTSUpperBoundCheck(commitTS)` hook (`2pc.go:1941-1952`). `client-rust` exposes `SchemaValidator` (which receives `check_ts` and can enforce any caller-side commit-TS bound check as well) without a separate `MaxTxnTimeUse` timer.
4. **Configurable async-commit `SafeWindow` & key/size caps**: `client-rust` uses `ASYNC_COMMIT_SAFE_WINDOW_MS = 2_000` (matching `client-go`'s default `2s`) without runtime config overrides for `SafeWindow`, `MaxKeyLimit`, or `TotalKeySizeLimit`.
5. **Schema validation on `CommitTsExpired` retries**: In `client-go` (`txnkv/transaction/commit.go:181-194`), `CommitTsExpired` retries fetch a newer `commitTS` and resend `Commit` without calling `checkSchemaValid` again. `client-rust` invokes `check_schema_valid(commit_version)` inside `Committer::commit_primary` on every attempt, deliberately re-validating against the newer `commit_ts` (strictly safer if a DDL committed before the retry).

---

## 3.1 Snapshot Read Path (`txnkv/txnsnapshot`, Group 2 Closed-Set Audit `dulao5/tidb-rs#598`)

Line-by-line audit of all **88** functions in `client-go/txnkv/txnsnapshot` (71 TiDB-called; **41 mapped** [`4 L1 / 31 L2 / 6 L3`], **26 gap** [`0 P0 / 4 P1 / 22 P2`], **21 X**; **61.2% parity**) is tracked in `dulao5/tidb-rs-tracker` `data/clientgo_funcs.tsv`. Newly identified P1 gaps and mapped-pair differences on `Snapshot`, `Buffer`, and `KVScanner`:

- **`#77` (P1, correctness/performance — `BatchGetResponse.error`, `MaxTS` caching, `5120`-key chunking)**:
  - `HasKeyErrors for BatchGetResponse` (`src/store/errors.rs:141-145`) ignores response-level `self.error`, and `pair_locks!` (`src/transaction/requests.rs:58-74`) ignores `self.error.locked` when `self.pairs` is non-empty.
  - `Buffer::update_cache` (`src/transaction/buffer.rs:64,109,169`) caches `u64::MAX` (`MaxTS`) reads instead of skipping (`snapshot.go:1132`; worked around in `tidb-rs` by rebuilding `Snapshot` per `MaxTS` read).
  - `shardable_keys!(BatchGetRequest)` omits Go's `batchGetSize = 5120` per-region key chunking (`appendBatchKeysBySize`), and `ResolveLock::execute` re-sends the full shard on partial lock hits rather than narrowing to locked keys.
- **`#78` (P1, correctness — `ReturnCommitTS` / `NeedCommitTs` / `checkCommitTSRequired`)**: `GetRequest` and `BatchGetRequest` never set `need_commit_ts`, responses discard `commit_ts`, and `Buffer` does not track `CommitTS` (blocking `ReturnCommitTS` and `RCCheckTS`).
- **`#79` (P1, performance — `SetIsStalenessReadOnly`)**: `apply_target_to_context` (`src/store/request.rs:206`) forces `ctx.stale_read = false`; stale-read `DataIsNotReady` and lock fallback (`DisableStaleReadMeetLock`) are unimplemented.
- **`#69` (P1, availability — `KVSnapshot.SetVars` / `Backoffer.CheckKilled`)**: `Snapshot`/`Transaction`/`Backoff` lack `Variables` (`Killed` polling and automatic `BackOffWeight` scaling).
- **Additional `L2`/`L3` snapshot & scanner differences**:
  - Empty values: `GetResponse` (`!not_found && value.is_empty()`) returns `Ok(Some(vec![]))` and `BatchGetResponse` keeps empty values (`tidb-rs` filters empty values to `NotExist`).
  - `get_at_max_ts` defaults unset `priority` to `CommandPri::High` (Go uses `PriorityNormal`); `execute_point_get` omits the `before-send-point-get` failpoint.
  - `ReadTimeout` (`src/request/plan.rs:150-154`) is consumed after round 1 rather than staying active across round-1 internal retries, and `per_region = true` re-arms `read_timeout` on `BatchGet` re-shard.
  - `KVScanner` is lazy on construction, returns `Option<KvPair>` instead of stateful `Key()`/`Value()`, allocates separate `for_read()` budgets per remote page and per `resolve_current_lock` (vs Go sharing one `20 s` `Next()` `Backoffer`), attaches `ReadLockHints` and `match_labels` to `ScanRequest`, and omits `SnapshotRuntimeStats` / `ExecDetailsV2` / `RPCInterceptor` / `ResourceGroupTagger` (`P2`).
  - Most snapshot context options (except `set_replica_read` and `ScanOptions`) are immutable via `TransactionOptions` rather than mutable `Snapshot` setters.

---

## 4. Traceability Matrix

| `client-go` Symbol | `client-go` Location (`c3b50791b9fb`) | `client-rust` Location | Fidelity | Notes |
|---|---|---|---|---|
| `transaction.KVTxn.SetSchemaLeaseChecker` | `txnkv/transaction/txn.go:1182` | `src/transaction/transaction.rs` `Transaction::set_schema_validator` | L2 | Registers `SchemaValidator` callback (`#59`) |
| `transaction.twoPhaseCommitter.checkSchemaValid` | `txnkv/transaction/2pc.go:2091-2110` | `src/transaction/transaction.rs` `Committer::check_schema_valid` | L2 | Failpoint `fail-check-schema-valid`; invoked before async/1PC prewrite and before 2PC primary commit |
| `transaction.twoPhaseCommitter.calculateMaxCommitTS` | `txnkv/transaction/2pc.go:2112-2132` | `src/transaction/transaction.rs` `Committer::commit` | L2 | Computes `current_ts`, checks schema, adds `ASYNC_COMMIT_SAFE_WINDOW_MS` (2 s) |
| `transaction.twoPhaseCommitter.execute` | `txnkv/transaction/2pc.go:1730-1990` | `src/transaction/transaction.rs` `Committer::commit` | L2 | Pre-prewrite TSO, 1PC/async fallback, 2PC primary commit, async secondary commit |
| `transaction.twoPhaseCommitter.prewriteMutations` | `txnkv/transaction/prewrite.go:121-425` | `src/transaction/transaction.rs` `Committer::prewrite`, `src/transaction/requests.rs` `PrewriteRequest::apply_shard` | L2 | `min_commit_ts` floor, `secondaries` sharding, 1PC/async fallback, `UndeterminedError` |
| `transaction.twoPhaseCommitter.commitMutations` | `txnkv/transaction/commit.go` | `src/transaction/transaction.rs` `Committer::commit_primary`, `commit_primary_with_retry`, `commit_secondary` | L2 | `CommitTsExpired` retry + 1-hour guard, terminal `UndeterminedError` |
| `transaction.twoPhaseCommitter.doActionOnBatches` (`is_retry_request`) | `txnkv/transaction/2pc.go` | `src/request/plan.rs`, `src/transaction/copr_sender.rs`, `src/transaction/transaction/scanner.rs` | L2 | `is_retry_request = true` only on actual retry attempts (`#60`) |
