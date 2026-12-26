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
    - Any unknown/gRPC outcome during async-commit or 1PC prewrite marks the transaction undetermined (`ErrResultUndetermined`). A reply lost by an earlier attempt counts as well, until a prewrite of the same keys succeeds (`prewrite.go:270-283`; `src/transaction/lost_replies.rs`).
  - **Primary commit (`commit.go`, `2pc.go:1910-1980`)**:
    - For standard 2PC (and fallbacks), fetches `commitTS` from PD, validates `checkSchemaValid(ctx, commitTS, schemaVer)` (`:1933-1938`), and sends `Commit` to the primary key.
    - On `KeyError.CommitTsExpired` (when `min_commit_ts - attempted_commit_ts <= 3600000 << 18`), retries `Commit` with a newly fetched `commitTS` (re-checking schema validity).
    - On `UndeterminedResult` or transport/gRPC error during primary commit, marks `undetermined = true` and returns `ErrResultUndetermined` without retrying. A reply lost by an earlier attempt counts as well, until TiKV evaluates a later commit request (`commit.go:114`, `:151-154`).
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
2. **Pipelined DML (`IsPipelined`) & binlog writes**: Binlog writes are deprecated/removed in TiDB v8.5.8 (`X`); Pipelined DML (`tidb_dml_type = "bulk"`, `WithPipelinedMemDB`/`IsPipelined`) is not yet implemented in `client-rust` (tracked as `gap (P2)` in `data/clientgo_funcs.tsv`, matching `AggressiveLocking`).
3. **`CommitTSUpperBoundCheck` & `MaxTxnTimeUse`**: `client-go` validates `IsExpired(startTS, MaxTxnTimeUse)` and an optional `commitTSUpperBoundCheck(commitTS)` hook (`2pc.go:1941-1952`). `client-rust` exposes `SchemaValidator` (which receives `check_ts` and can enforce any caller-side commit-TS bound check as well) without a separate `MaxTxnTimeUse` timer.
4. **Configurable async-commit `SafeWindow` & key/size caps**: `client-rust` uses `ASYNC_COMMIT_SAFE_WINDOW_MS = 2_000` (matching `client-go`'s default `2s`) without runtime config overrides for `SafeWindow`, `MaxKeyLimit`, or `TotalKeySizeLimit`.
5. **Schema validation on `CommitTsExpired` retries**: In `client-go` (`txnkv/transaction/commit.go:181-194`), `CommitTsExpired` retries fetch a newer `commitTS` and resend `Commit` without calling `checkSchemaValid` again. `client-rust` invokes `check_schema_valid(commit_version)` inside `Committer::commit_primary` on every attempt, deliberately re-validating against the newer `commit_ts` (strictly safer if a DDL committed before the retry).

---

## 3.1 Snapshot Read Path (`txnkv/txnsnapshot`, Group 2 Closed-Set Audit `dulao5/tidb-rs#598`)

Line-by-line audit of all **88** functions in `client-go/txnkv/txnsnapshot` (71 TiDB-called; **41 mapped** [`4 L1 / 31 L2 / 6 L3`], **27 gap** [`0 P0 / 4 P1 / 23 P2`], **20 X**; **60.3% parity**) is tracked in `dulao5/tidb-rs-tracker` `data/clientgo_funcs.tsv`. Newly identified P1 gaps and mapped-pair differences on `Snapshot`, `Buffer`, and `KVScanner`:

- **`#77` (P1, correctness/performance — `BatchGetResponse.error`, `MaxTS` caching, `5120`-key chunking)**:
  - `HasKeyErrors for BatchGetResponse` (`src/store/errors.rs:141-145`) ignores response-level `self.error`, and `pair_locks!` (`src/transaction/requests.rs:58-74`) ignores `self.error.locked` when `self.pairs` is non-empty.
  - `Buffer::update_cache` (`src/transaction/buffer.rs:64,109,169`) caches `u64::MAX` (`MaxTS`) reads instead of skipping (`snapshot.go:1132`; worked around in `tidb-rs` by rebuilding `Snapshot` per `MaxTS` read).
  - Chunking of `batchGetSize = 5120` keys per region and rereading only the missing keys after a lock are resolved.
- **`#78` (P1, correctness — `ReturnCommitTS` / `NeedCommitTs` / `checkCommitTSRequired`)**: `GetRequest` and `BatchGetRequest` never set `need_commit_ts`, responses discard `commit_ts`, and `Buffer` does not track `CommitTS` (blocking `ReturnCommitTS` and `RCCheckTS`).
- **`#79` (P1, performance — `SetIsStalenessReadOnly`)**: `apply_target_to_context` (`src/store/request.rs:206`) forces `ctx.stale_read = false`; stale-read `DataIsNotReady` and lock fallback (`DisableStaleReadMeetLock`) are unimplemented.
- **`#69` (P1, availability — `KVSnapshot.SetVars` / `Backoffer.CheckKilled`)**: `Snapshot`/`Transaction`/`Backoff` lack `Variables` (`Killed` polling and automatic `BackOffWeight` scaling).
- **Additional `L2`/`L3` snapshot & scanner differences**:
  - Empty values: `GetResponse` (`!not_found && value.is_empty()`) returns `Ok(Some(vec![]))` and `BatchGetResponse` keeps empty values (`tidb-rs` filters empty values to `NotExist`).
  - `get_at_max_ts` defaults unset `priority` to `CommandPri::High` (Go uses `PriorityNormal`).
  - `Get` and `BatchGet` follow `KVSnapshot.get` and `batchGetKeysByRegions` (`src/transaction/snapshot_read.rs`), with `ReadTimeoutShort` / `ReadTimeoutMedium` as the deadline of a request without `tikv_client_read_timeout`, which itself holds for one `SendReqCtx` as in client-go. Not ported, because nothing uses them yet: the snapshot cache (`Buffer` caches), commit timestamps (`#78`), the pipelined buffer tier, `busyThreshold`, `ReplicaReadAdjuster`.
  - `KVScanner` is lazy on construction, returns `Option<KvPair>` instead of stateful `Key()`/`Value()`, and follows `Scanner.getData` and `resolveCurrentLock`, with one budget for each `next`, as Go's `Next()`. Unlike client-go it sends `ReadLockHints`, so a lock found to be committed or rolled back is not resolved again for each page, and `match_labels`; and the point get that resolves the lock of one key is never a stale read, where `resolveCurrentLock` of a stale read snapshot starts as one (the rows are the same). `Transaction::scan` reads through it, one region after another. It omits `RPCInterceptor` / `ResourceGroupTagger` (`P2`; per-snapshot opt-in `SnapshotRuntimeStats` with `TimeDetail`, `ScanDetail`, per-command RPC counts/durations & error stats, `ResolveLockTime`, and per-type backoff stats for `Get` and `BatchGet` is wired via `Snapshot::set_runtime_stats`).
  - Most snapshot context options (except `set_replica_read` and `ScanOptions`) are immutable via `TransactionOptions` rather than mutable `Snapshot` setters.

---

## 3.2 Transaction Write Path (`txnkv/transaction`, Group 5 Closed-Set Audit `dulao5/tidb-rs#598`)

Line-by-line audit of all **387** functions in `client-go/txnkv/transaction` (256 TiDB-called; **80 mapped** [`2 L1 / 49 L2 / 29 L3`], **89 gap** [`1 P0 / 20 P1 / 68 P2`], **218 X**; **47.3% parity**) is tracked in `dulao5/tidb-rs-tracker` `data/clientgo_funcs.tsv`. Newly identified P0/P1 gaps and mapped-pair bugs on `Transaction`, `Committer`, `Buffer`, and write requests:

- **`#91` (P0, correctness — `Op::CheckNotExists` & `stripNoNeedCommitKeys`, resolved)**:
  - `Buffer::delete` (optimistic `Insert` -> `CheckNotExist`) and `Buffer::unlock` now recompute `primary_key` across primary-eligible (`Put`/`Del`/`Insert`/`Locked`) entries (`Buffer::recompute_primary_key`); `Buffer::put` (`CheckNotExist` -> `Insert`) restores `primary_key` if unset.
  - `Committer::prewrite` falls back to `mutations[0].key` for `primary_lock` on all-`CheckNotExists` transactions and excludes `Op::CheckNotExists` from async-commit `secondaries`; `Committer::strip_no_need_commit_keys` strips `Op::CheckNotExists` right after prewrite (returning `Ok(None)` without Phase 2 `Commit` when no mutations remain).
  - Empty-mutation `Transaction::commit()` transitions `status` from `StartedCommit` to `Committed` before returning `Ok(None)`.
- **`#92` (P0 atomicity / P1 availability — primary-first `BatchRollback` & automatic `cleanup()`, resolved)**:
  - `Committer::rollback` cleans the primary key synchronously first without `ResolveLocks` and aborts immediately without touching secondaries if the primary rollback fails (e.g. `Committed`).
  - `Committer::commit` spawns automatic background cleanup (`Committer::spawn_cleanup`, respecting `commitFailedSkipCleanup` failpoint) matching `client-go` `2pc.go:1668-1722`: `PessimisticRollback` on pessimistic pre-prewrite failures (`get_timestamp` / `check_schema_valid`) and single-region pessimistic 1PC determinate prewrite failures, no rollback RPCs on single-region optimistic 1PC determinate prewrite failures, and `BatchRollback` on non-1PC / multi-region 1PC fallback determinate prewrite and primary-commit failures (never on undetermined async-commit/1PC/2PC commit errors).
  - `BatchRollbackRequest`, `PessimisticRollbackRequest`, and `PessimisticLockRequest` chunk keys per region at `TXN_COMMIT_BATCH_SIZE` (`16 KiB`) via `Batchable`; `PessimisticRollback` skips `ResolveLocks` and ignores `PessimisticRollbackResponse.errors`, and both rollback paths set `max_execution_duration_ms = 20_000` (`MAX_WRITE_EXECUTION_TIME_MS`).
- **`#93` (P0/P1, correctness — `pessimistic_lock` TTL, re-lock rollback & dedup, `SharedLock` expansion, `keyMayBeLocked`, resolved)**:
  - `Transaction::pessimistic_lock` computes dynamic `lock_ttl = start_instant.elapsed() + MAX_TTL`, deduplicates input keys (`deduplicate_lock_keys`), filters already-locked `Buffer` keys (tracking `newly_locking` separately so partial failure never rolls back valid prior locks), and locks only the single `<= 16 KiB` primary-region chunk containing `primary_lock` synchronously before remaining primary-region overflow or secondary-region batches (`is_first_lock = !has_existing_primary && to_send.len() == 1`, preserving multi-key deadlock detection per `txn.go:1532`).
  - Uses `PlanBuilder::resolve_lock_for_pessimistic_lock` (`PrewriteLockMode::Pessimistic`) so `SharedLock` wrappers (`shared_lock_infos`) are expanded before lock resolution.
  - Cleans up newly-locking keys whenever `newly.len() > 1 || !is_definite_lock_rejection(&err)` (`keyMayBeLocked`), unconditionally unwraps `Error::PessimisticLockError` into the underlying key/lock/backoff error (`unwrap_pessimistic_lock_error`, matching `txn.go:1533`), logs and ignores rollback errors so the original lock error is never overwritten, only pushes `for_update_ts` after lock acquisition succeeds, and recomputes `Buffer.primary_key` on `Buffer::unlock`.
- **`#94` (P1, correctness/availability — `LockCtx` `WaitTimeout`/`MaxExecutionDeadline`, `hashInKeys`, `WakeUpModeForceLock`)**:
  - `new_pessimistic_lock_request` hardcodes `wait_timeout = 0` and `min_commit_ts = 0`, omitting `calculateEffectiveWaitTime`, `checkMaxExecutionTimeExceeded`, `CheckExistence` (`skipRetrievingValue`), `LockOnlyIfExists`, `InShareMode`, `CallerStartTS = 0` on pessimistic lock resolution, `skipResolveThresholdMs`, single-statement deadlock retry (`hashInKeys`), and fair locking (`WakeUpModeForceLock` / `handlePessimisticLockResponseForceLockMode`).
- **`#95` (P1, availability — auto-heartbeat lifecycle & error handling)**:
  - `Transaction::start_auto_heartbeat` omits `.extract_error()` (ignoring TiKV `KeyError` / `stopHeartBeat`), exits on the first transient RPC error instead of `maxConsecutiveFailure = 10`, lacks a close/cancellation channel (`ttlManager.close`, sleeping full `10s` post-commit and leaking on failed `commit()`), and omits `MaxTxnTTL` / `LockExpired`, PD-TSO physical uptime, `min_commit_ts`, and `ttlManager.reset`.
- **`#96` (P1, correctness — `AssertionLevel`, `KVFilter`, & `PrewriteRequest::apply_shard` `pessimistic_actions` slicing)**:
  - Omits `AssertionLevel`, per-mutation `Assertion` / `NeedConstraintCheckInPrewrite`, `checkAssertionByPessimisticLockResults`, `checkSchemaOnAssertionFail`, `AssertionFailed` error deprioritization, `KVFilter`, and slicing `pessimistic_actions` inside `PrewriteRequest::apply_shard`.
- **`#97` (P1, availability/ops — write-path `Context` fields & `preSplitRegion`)**:
  - `TransactionOptions` drops `priority`, `request_source`, `resource_group_tag`, and `resource_group_name` on all write/lock/rollback/heartbeat RPCs, lacks `disk_full_opt` (`SetDiskFullOpt`), `txn_source` (`SetTxnSource`), and `MaxWriteExecutionTime`, and omits `preSplitRegion` for large single-region batches (building on `#85`).
- **`#98` (P1, correctness — `KVTxn.GetMemBuffer`)**: `Transaction::buffer` is crate-private and omits statement-level `Staging`/`Release`/`Cleanup` savepoints and `KeyFlags`/`Len`/`Size` inspection.
- **Cross-referenced existing issues**: `#69` (`KVTxn.SetVars`, `actionPrewrite.isInterruptible`, `actionPessimisticLock.isInterruptible`), `#73` (`BoTxnLock`), `#83` (`RPCInterceptor` / RU throttling), `#85` (`SplitRegion`).
- **Additional `L2`/`L3` transaction write-path differences**:
  - `new_prewrite_request` hardcodes `txn_size = u64::MAX` (disabling `ResolveLockLite`), `calculateMaxCommitTS` preserves `start_version` logical bits in `current_ts`, `TransactionOptions::default()` defaults to Pessimistic (vs Go Optimistic) and options are immutable post-begin.
  - `commit_primary` commits only `primary_key` synchronously (not co-located primary-region secondaries), `commit_secondary` uses `DEFAULT_REGION_BACKOFF` instead of `CommitSecondaryMaxBackoff` (`41s`), and `RetryableMultiRegion` uses fixed `MULTI_REGION_CONCURRENCY = 16` without cancelling sibling prewrite tasks on error.
  - `Prewrite` `DiskFull` uses `BackoffType::DiskFull` inside `DEFAULT_REGION_BACKOFF` instead of `20s` `BoTiKVDiskFull` followed by abort; `ResolveLock` prioritizes `KeyError.locked` over `AlreadyExist` without `HasPresumeKeyNotExists` validation.
  - `Transaction::put`/`delete`/`batch_mutate` eagerly acquire pessimistic locks inline, allow empty `vec![]` values, and `Buffer::get_write_size()` omits `Locked`/`CheckNotExist` key sizes (`calc_txn_lock_ttl` uses strict `> 16 KiB`).
  - `Transaction::scanner` rejects reverse ranges (`scan_reverse` buffers in memory), `Buffer::batch_get_or_else` invokes the fetch closure even when `undetermined_keys` is empty, and 2PC counters/histograms (`tidb_tikvclient_txn_regions_num`, `CommitDetails`) are omitted (`P2`).

---

## 3.3 Core Runtime & Support Packages (`tikv`, `txnkv*`, `kv`, `config`, `error`, `metrics`, `internal/{latch,resourcecontrol}`, Group 6 `dulao5/tidb-rs#598`)

Summary of the remaining 10 Group 6 packages (`305` functions outside `internal/apicodec` in `specs/pd/spec.md` §5.2; `70 mapped`, `165 gap`, `70 X`):

- **`tikv` (`41/99` mapped = 41.4%, `19 P1`, `39 P2`, `55 X`)**: GC lock cleanup & `UnsafeDestroyRange` bugs tracked in **`#103`** (`specs/txnlock/spec.md` §4 #6); client-side GC SafePoint visibility guard (`CheckVisibility`/`EtcdSafePointKV`) tracked in **`#104`** (`specs/pd/spec.md` §5.2). Remaining P1s map to `#71`, `#73`, `#83`, `#85`, `#88`, `#89`. Notable `L2`/`L3` diffs: `TransactionClient::begin_*` always fetches TSO (no `WithStartTS`/`WithTxnScope`) and defaults to Pessimistic; `KVStore.Close` maps to `shutdown_liveness()` + RAII `Drop` (no `IsClose` or explicit blocking `close()`).
- **`txnkv` (`4/5` = 80.0%) & `txnkv/txnutil` (`1/1` = 100%)**: `Config::with_keyspace` implicitly enables API V2 without a standalone `WithAPIVersion` flag (keyspace-free V2 uses `new_with_config_api_v2_no_prefix`); `CommandPri` is not re-exported at crate root and only applies to reads (`#97`).
- **`config` (`6/11` = 54.5%), `error` (`11/23` = 47.8%), `kv` (`4/39` = 10.3%), `metrics` (`3/10` = 30.0%)**:
  - `Config::default` sets `timeout = 2 s` (Go `3 s`), `grpc_connection_count = 1` (Go `4`, `#82`), and omits `TiKVClient::Valid` / `txn_scope` / `ParsePath`; `SecurityManager` strictly rejects partial TLS credentials and omits `cluster-verify-cn` (`#82`).
  - `ExtractError` wraps `kvrpcpb::KeyError` into `Error::MultipleKeyErrors([Error::KeyError])` formatted via Debug rather than Go's priority-ordered typed `ErrDeadlock`/`ErrKeyExist`/`ErrWriteConflict`/`ErrRetryable`/`ErrAssertionFailed` with key redaction (`#76`); `optimistic_prewrite_write_conflict` (`error.NewErrWriteConflictWithArgs`) is downgraded from `L1` to `L3`.
  - `kv` P1 gaps (`KeyFlags`/`ApplyFlagsOps`, `NewLockCtx`, `WithReturnCommitTS`, `NewVariables`) are tracked in `#69`, `#73`, `#78`, `#94`, `#96`, `#98`; `Key::next_key` is `pub(crate)` and `TXN_COMMIT_BATCH_SIZE` is compile-time `const`.
  - `metrics` (`client-go-metrics` feature, off by default) hardcodes `tidb`/`tikvclient`, exports `17/81` families (`4` TiKV shortcut groups vs `136`), and omits `TxnCommitCounter`, `ObserveReadSLI`, and stale-store label GC (`P2`).
- **`internal/resourcecontrol` (`0/11`, `4 P1`, `7 P2`)**: `MakeRequestInfo`/`Bypass`/`MakeResponseInfo`/`getKVCPU` tracked in **`#83`**.
- **`internal/latch` (`0/21`, `21 P2`, `3 X`) & `txnkv/rangetask` (`0/15`, `15 P2`, `1 X`)**: Optional client-side optimistic commit latches (disabled by default in TiDB v8.5.8) and concurrent `RangeTaskRunner`/`DeleteRangeTask` are tracked as `P2` gaps.

---

## 3.4 Transaction MemBuffer & UnionStore (`internal/unionstore*`, Group 7 `dulao5/tidb-rs#598`)

Line-by-line audit of all **374** functions across `internal/unionstore` (114), `internal/unionstore/arena` (32), `internal/unionstore/art` (137), and `internal/unionstore/rbt` (91) (**48 mapped** [`0 L1 / 25 L2 / 23 L3`], **126 gap** [`0 P0 / 53 P1 / 73 P2`], **200 X**; **27.6% parity**):

- **`#106` (P1, correctness — pre-stage snapshot readers & checkpoint/stage-delta inspection)**: Extends `#98` with stage-pinned `SnapshotGetter` / `SnapshotIter` / `SnapshotIterReverse` (required by self-referencing SQL DML to avoid Halloween self-reads), arbitrary `Checkpoint` / `RevertToCheckpoint` (`SAVEPOINT`), `InspectStage`, and `SelectValueHistory`.
- **`#107` (P1, availability/correctness — `SetEntrySizeLimit`, `MaxKeyLen`, `BTreeMap::range` panic)**:
  - `Buffer::{put, insert, delete}` omit `MaxKeyLen` (`65535`) and `SetEntrySizeLimit` (`ErrEntryTooLarge` / `ErrTxnTooLarge`).
  - `Buffer::scan_and_fetch` (`src/transaction/buffer.rs`) and `Buffer::mutation_iter` pass unvalidated `BoundRange` directly to `BTreeMap::range`, panicking on inverted (`start > end`) or equal-excluded bounds.
  - `Buffer::scan_and_fetch` caches pre-`limit` pairs (`u64::MAX` read-cache skip and panic guard resolved in `#77`).
- **Cross-referenced existing issues**: `#77`, `#78`, `#91`, `#93`, `#96`, `#98`.
- **Additional `L2`/`L3` & `P2` notes**:
  - `Buffer` uses an owned `BTreeMap<Key, BufferEntry>` with `&mut self` exclusivity instead of Go's GC-avoiding `arena` + dual `ART`/`RBT` backends + `sync.RWMutex` (`200` internal allocator/tree-node/DFS-cursor helpers classified `X`).
  - `Buffer::get` collapses tombstones (`Del`/`CheckNotExist`/`Cached(None)`) and absent (`Undetermined`) into `None` (only private `get_from_mutations` separates them); `Buffer::batch_get_or_else` does not deduplicate cached keys; `Scanner` defers `KVScanner::next()` on `Equal` keys and rejects reverse ranges (`scan_reverse` materializes and sorts in memory); `PipelinedMemDB` (`pipelined_memdb.go` + `Flush`/`FlushWait`/`GetMetrics`) is tracked as `P2` gap per `tracker#176` `[SHOULD-1]`.

---

## 4. Traceability Matrix

| `client-go` Symbol | `client-go` Location (`c3b50791b9fb`) | `client-rust` Location | Fidelity | Notes |
|---|---|---|---|---|
| `transaction.KVTxn.SetSchemaLeaseChecker` | `txnkv/transaction/txn.go:317` | `src/transaction/transaction.rs` `Transaction::set_schema_validator` | L2 | Registers `SchemaValidator` callback (`#59`) |
| `transaction.twoPhaseCommitter.checkSchemaValid` | `txnkv/transaction/2pc.go:2091-2110` | `src/transaction/transaction.rs` `Committer::check_schema_valid` | L2 | Failpoint `fail-check-schema-valid`; invoked before async/1PC prewrite and before 2PC primary commit |
| `transaction.twoPhaseCommitter.calculateMaxCommitTS` | `txnkv/transaction/2pc.go:2112-2132` | `src/transaction/transaction.rs` `Committer::commit` | L2 | Computes `current_ts`, checks schema, adds `ASYNC_COMMIT_SAFE_WINDOW_MS` (2 s) |
| `transaction.twoPhaseCommitter.execute` | `txnkv/transaction/2pc.go:1730-1990` | `src/transaction/transaction.rs` `Committer::commit` | L2 | Pre-prewrite TSO, 1PC/async fallback, 2PC primary commit, async secondary commit |
| `transaction.twoPhaseCommitter.prewriteMutations` | `txnkv/transaction/prewrite.go:121-425` | `src/transaction/transaction.rs` `Committer::prewrite`, `src/transaction/requests.rs` `PrewriteRequest::apply_shard` | L2 | `min_commit_ts` floor, `secondaries` sharding, 1PC/async fallback, `UndeterminedError` |
| `transaction.twoPhaseCommitter.commitMutations` | `txnkv/transaction/commit.go` | `src/transaction/transaction.rs` `Committer::commit_primary`, `commit_primary_with_retry`, `commit_secondary` | L2 | `CommitTsExpired` retry + 1-hour guard, terminal `UndeterminedError` |
| `transaction.twoPhaseCommitter.stripNoNeedCommitKeys` | `txnkv/transaction/2pc.go:1891, 2052-2068` | `src/transaction/transaction.rs` `Committer::strip_no_need_commit_keys` | L2 | Strips `Op::CheckNotExists` after prewrite; all-`CheckNotExists` returns `Ok(None)` (`#91`) |
| `transaction.twoPhaseCommitter.cleanup` / `actionCleanup` | `txnkv/transaction/2pc.go:1622-1722`, `cleanup.go:64-104` | `src/transaction/transaction.rs` `Committer::spawn_cleanup`, `Committer::rollback` | L2 | Primary-first sync `BatchRollback` without `ResolveLocks`, `16 KiB` chunking, background cleanup (`#92`) |
| `transaction.actionPessimisticRollback.handleSingleBatch` | `txnkv/transaction/pessimistic.go:631-664` | `src/transaction/transaction.rs` `pessimistic_lock_rollback`, `Committer::rollback`, `src/transaction/requests.rs` | L2 | Skips `ResolveLocks`, ignores response `errors`, `16 KiB` chunking, `20 s` max execution (`#92`) |
| `transaction.KVTxn.lockKeys` / `pessimisticLockMutations` | `txnkv/transaction/txn.go:1395-1585`, `pessimistic.go` | `src/transaction/transaction.rs` `Transaction::pessimistic_lock`, `src/request/plan_builder.rs` | L2 | Dynamic TTL, dedup & buffer filter, `SharedLock` expansion, primary-first, `keyMayBeLocked` cleanup (`#93`) |
| `transaction.twoPhaseCommitter.doActionOnBatches` (`is_retry_request`) | `txnkv/transaction/2pc.go` | `src/request/plan.rs`, `src/request/region_request.rs` | L2 | `is_retry_request = true` only on actual retry attempts (`#60`) |
