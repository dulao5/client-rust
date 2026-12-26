# dulao5/client-rust: changes to offer back to tikv/client-rust

Written 2026-12-05 for tidb-rs#759. Fork `origin/master` = `1c5ae588`, upstream `upstream/master` = `2c72f21`.
All upstream line numbers below are from `git show upstream/master:<path>`.

## 1. Fork point and sync state

- Merge base: `1b883bf` ("chore: Add IDE components to pinned toolchain (#575)", 2026-10-19).
- The fork has 178 commits on top of it (fork PRs #1–#120, plus 5 commits from before the PRs: DAG coprocessor on snapshots,
  optional multiple gRPC connections per store, MaxTS point gets, `client-go-metrics`).
- Upstream commits since the merge base that the fork does not have: only `fb6a570` (#580, retry on
  `MaxTimestampNotSynced`) and `2c72f21` (#581, OWNERS sync).
- Already in both: #580's behaviour. The fork has its own version (fork #61, `BackoffType::MaxTimestampNotSynced`
  in `src/backoff.rs:747`). If the fork merges upstream, expect a textual conflict in `src/request/plan.rs`; there is nothing to upstream.
- No fork PR has been upstreamed: no upstream commit since the merge base matches a fork PR by title or diff.

## 2. Class A: bug fixes that also exist in upstream master

Ordered by value: correctness first, then availability and hangs, then edge cases. "Verified" means the buggy code
was read in `upstream/master`. Fork PRs are large because each one also carries client-go parity work, govec
vectors, specs and provenance markers. Every suggested upstream PR below is a **cut-down** of the fork diff.

### A1. Async-commit / 1PC: no `min_commit_ts`/`max_commit_ts`, broken prewrite sharding, no zero-ts fallback (fork #57)
- Bug: async-commit and 1PC prewrites are sent with `min_commit_ts = max_commit_ts = 0`. A transaction with a smaller
  start_ts that commits later can get a smaller commit_ts (linearizability; fork reproduced client-go `Test1PCLinearizability`
  and `TestAsyncCommitLinearizability` on a live cluster). Also, `PrewriteRequest::apply_shard` checks `self.mutations`
  *before* assigning the shard, so `secondaries` is never cleared on secondary shards, and the 1PC check uses the wrong length.
  Async commit with `min_commit_ts == 0` commits at ts 0, and 1PC with `one_pc_commit_ts == 0` fails with `OnePcFailure`
  instead of falling back to 2PC.
- Upstream (verified): `src/transaction/transaction.rs:1442` (`// FIXME set max_commit_ts and min_commit_ts`),
  `:1387-1388` (`// FIXME: min_commit_ts == 0 => fallback to normal 2PC`, then `min_commit_ts.unwrap()`),
  `:1464-1465` (`OnePcFailure`), `:1476` (`assert_eq!(r.one_pc_commit_ts, 0)`); `src/transaction/requests.rs:277-289` (`apply_shard`).
- Only affects opt-in modes: `async_commit`/`try_one_pc` default to `false` (`transaction.rs:1182-1183`).
- Suggested PR: medium (~300 lines of src plus tests). Fetch a TSO before prewrite when async/1PC, set min/max commit ts as in
  client-go `2pc.go:2112-2132`, fix `apply_shard`, add the zero-ts fallback. Does not need the fork's Backoffer.
  The shared-lock expansion part of #57 (`PrewriteLockMode`) is separate; upstream currently rejects shared locks.
- Risk: touches the commit path. Upstream has recent `UndeterminedError` logic in `commit()`; keep TSO errors before prewrite out of it.

### A2. BatchGet drops the response-level error and ignores locks when pairs are non-empty (fork #114)
- Bug: `HasKeyErrors for BatchGetResponse` only looks at `pairs[i].error`, so a top-level `BatchGetResponse.error`
  that is not a lock error is silently dropped. The keys then look absent: a silent wrong result. `pair_locks!` reads
  `error.locked` only when `pairs` is empty, so a response that has both pairs and a top-level lock never resolves that lock.
  No per-region chunking either (client-go: 5120 keys).
- Upstream (verified): `src/store/errors.rs:121-125`; `src/transaction/requests.rs:56-75` (`pair_locks!`), `:138` (`shardable_keys!(BatchGetRequest)`).
- Related in the same PR, also verified in upstream:
  - `Action::try_from(resp.action).unwrap()` panics on an unknown future TiKV action (`requests.rs:704`).
  - `cleanup_locks` resolves pessimistic locks through `BatchResolveLock` with commit_ts 0 instead of `PessimisticRollback`
    (`src/transaction/lock.rs:505-590`; client-go `lock_resolver.go:307-322`, tidb#42937/#45134).
  - `check_all_secondaries` is not gated on `use_async_commit` (`lock.rs:531-538`).
- Suggested PR: split into (a) the BatchGet error/lock extraction fix, small, ~50 lines plus tests; (b) the Action unwrap, tiny;
  (c) cleanup_locks pessimistic routing, small to medium; (d) chunking plus partial-lock key narrowing, medium. The narrowing
  is part of the fork's `SnapshotRead` (`src/transaction/snapshot_read.rs`), which upstream does not have, so adapt it rather than copy it.
- Risk: (a) and (b) are low. (d) changes retry semantics.

### A3. Optimistic `Insert`+`Delete` → `CheckNotExists` is still primary/committed; rollback not primary-first (fork #116)
- Bug: deleting an inserted key turns it into `CheckNotExist` (`buffer.rs:259-263`), but `primary_key` stays set.
  If the primary is a `CheckNotExists` mutation, prewrite writes no lock, and the primary commit then fails (TxnLockNotFound).
  `CheckNotExists` keys are also put in async-commit `secondaries` and sent in secondary commits.
  Rollback sends all keys in one batch instead of rolling back the primary first.
  `pessimistic_lock` always uses a fixed `MAX_TTL` and calls `push_for_update_ts` before the lock succeeds.
- Upstream (verified): `src/transaction/buffer.rs:252-264`; `src/transaction/transaction.rs:1436-1440` (secondaries),
  `:1631-1635` (commit_secondary keys), `:1662-1720` (rollback), `:888-893` (pessimistic lock TTL and for_update_ts).
- Suggested PR: (a) strip `CheckNotExists` after prewrite, recompute the primary, skip phase 2 when nothing remains: small to medium,
  self-contained in buffer.rs and transaction.rs. (b) primary-first rollback plus background cleanup: medium.
  (c) pessimistic_lock TTL/dedup/primary-first: medium.
- Risk: medium. Write-path semantics, so it needs upstream's failpoint tests. The fork diff is 1249 lines, so cut it down.

### A4. `ScanLockRequest::apply_shard` leaves `end_key` unbounded → exponential re-sharding and OOM (fork #55)
- Bug: on a region error, the retried shard `[region.start, +inf)` re-shards across all later regions. The fork saw
  >26k tasks and >15 GiB RSS during `gc()`/`cleanup_locks()` on a splitting cluster.
- Upstream (verified): `src/transaction/requests.rs:541-543` (only `self.start_key = shard.0`).
- Suggested PR: one line (`self.end_key = shard.1;`) plus the fork's unit test `scan_lock_apply_shard_bounds_end_key_on_retry`.
  No dependencies. **Best first PR.**
- Risk: none known.

### A5. RawKV multi-region `scan_reverse` walks the wrong way (fork #118)
- Bug: `scan_inner` locates the region of the lower bound (`region_for_key(&start_key)`) and steps forward through
  `region.end_key()`. A reverse scan over several regions therefore returns the lowest region's keys first: the global order
  is wrong and `limit` takes keys from the wrong end. `retryable_scan` also uses a hard-coded `DEFAULT_STORE_BACKOFF`, does not
  fail over on gRPC errors, and does not guard `start >= end` (same gap in `delete_range`).
- Upstream (verified): `src/raw/client.rs:754-811` (`scan_inner`, `current_key = start_key`, forward step), `:767`, `:820`.
- Suggested PR: (a) reverse traversal: medium. The fork uses `region_for_end_key` (added by fork #32, absent upstream);
  upstream needs that helper or a `GetPrevRegion`-based one. (b) empty/inverted range guards: tiny. (c) using `self.backoff`: tiny.
  Leave out the gRPC failover part: it depends on fork store liveness (#19) and `grpc_error_action`.
- Risk: low for (b) and (c). (a) needs a multi-region test; the fork has a live 3-region test and `ctl::split_region_at_raw_key`.

### A6. `TransactionStatusKind::from` panics with `unreachable!()` (fork #64)
- Bug: any `(commit_ts, ttl, lock_info)` combination outside three patterns panics, for example ttl != 0 with no lock_info, or
  commit_ts != 0 with lock_info. The fork follows client-go `getTxnStatus`: ttl first, then commit_ts.
  Whether current TiKV sends these combinations is unverified; the fork found them with govec vectors.
- Upstream (verified): `src/transaction/requests.rs:783-792`.
- Suggested PR: tiny (10 lines plus the fork's unit test). No dependencies. Risk: none.

### A7. gRPC receive limit: 4 MiB default for TiKV; PD clients ignore the setting (fork #10, #115)
- Bug: `DEFAULT_GRPC_MAX_DECODING_MESSAGE_SIZE = 4 MiB` makes large BatchGet, scan and coprocessor responses fail with
  "decoded message length too large" (client-go: `MaxInt64-1`). PD `PdClient`/`KeyspaceClient` are built without
  `.max_decoding_message_size`, so tonic's 4 MiB applies whatever the config says (large `ScanRegions`/`GetAllStores`).
- Upstream (verified): `src/config.rs:32`; `src/pd/cluster.rs:222-231` (connect builds clients with no limit set);
  the TiKV side honours the config (`src/store/client.rs:40`).
- Suggested PR: small. (a) pass the configured limit to the PD clients (clear bug). (b) change the default to unlimited
  (a policy change; offer it separately because upstream may prefer a larger finite default).
- Risk: (b) changes memory exposure for existing users.

### A8. A broken TSO stream is not reopened, and PD retries spin without sleeping (fork #17)
- Bug: `run_tso` exits on the first stream error or end. Every later `get_timestamp` fails until `RetryClient` reconnects.
  `retry_core!` never sleeps, and `reconnect` does nothing within 1 s of the last reconnect, so the 10 attempts burn out in
  milliseconds and the error reaches the caller.
- Upstream (verified): `src/pd/timestamp.rs:99-110`; `src/pd/retry.rs:76-101` (no sleep after a successful no-op reconnect),
  `:238-250`.
- Suggested PR: (a) a backoff sleep in `retry_core!`: small, independent, high value. (b) reopen the TSO stream and resend
  unanswered requests: medium (~350 lines).
- Related: fork #24 fixed a lost wakeup that fork #17 itself introduced (an extra async-mutex lock with no wake). Upstream's
  `run_tso` wakes after each locked section, so upstream is most likely not affected by #24 (not proven). Ship #24's
  `std::sync::Mutex` change together with (b).
- Also in fork #115, verified: the TSO request channel holds only 64 (`timestamp.rs:58`, `mpsc::channel(MAX_BATCH_SIZE)`),
  which adds backpressure; small.

### A9. A failed region-by-id lookup leaks `on_my_way_id` → later lookups of that region wait forever (fork #11)
- Bug: `read_through_region_by_id` registers a `Notify` and then `?`-returns on a PD error without removing the entry or
  notifying. Later `get_region_by_id(id)` calls wait on `notified()` forever.
- Upstream (verified): `src/region_cache.rs:142-161` (the `?` at `:150`), waiters at `:108-114`.
- Reach in upstream is limited: the only caller is `store_for_id` → raw `retryable_scan` (`src/raw/client.rs:821`). It turns
  a merged-away region (PD returns no region, fork #29) into a permanent hang there.
- Related in the same PR, verified: `Transaction::get` ignores `retry_options.region_backoff` and uses
  `DEFAULT_REGION_BACKOFF` (`src/transaction/transaction.rs:157`); also the lock resolver's own requests (`src/transaction/lock.rs:212, 651, 701`).
- Suggested PR: (a) leak fix: tiny, plus the fork test `failed_lookup_by_id_does_not_block_later_ones`.
  (b) use the caller's backoff in `get` and lock resolution: small. No dependencies on the fork Backoffer for the simple version.

### A10. Region-error classification: errors fall into "unknown" and drop the store cache (fork #61, #35, #44)
- Bug: `DataIsNotReady`, `DiskFull`, `RecoveryInProgress`, `IsWitness`, `MismatchPeerId`, `ReadIndexNotReady`,
  `ProposalInMergingMode`, `RegionNotInitialized`, `KeyNotInRegion` and the flashback errors all reach the last `else` branch.
  It invalidates the region **and store** caches and retries. Flashback errors retry until the budget is gone instead of failing
  (client-go treats them as terminal in Leader mode). `StaleCommand` invalidates the region cache; client-go retries in place.
  This is availability and performance, not wrong results.
- Upstream (verified): `src/request/plan.rs:956-958` (stale_command), `:980-992` (unknown branch).
- Suggested PR: small to medium. Add explicit arms using upstream's existing `Backoff`; leave out the fork's per-type
  `BackoffType` curves (#12) unless upstream wants them. The fork's govec `region_error.jsonl` vectors could serve as tests.
- Risk: low to medium. The behaviour change is visible in retry counts.

### A11. `add_region` keeps a stale overlapping tail region (fork #42)
- Bug: overlap removal stops at the first cached region whose `end_key` is not above the new start. A cached tail region
  (`end_key` empty = +inf) compares as smallest, so it is never removed when a region inside it is added. There is also no
  epoch check, so an older region can replace a newer one.
- Upstream (verified by reading; no test written): `src/region_cache.rs:182-197`.
- Effect: stale routing → extra EpochNotMatch round trips. Not a wrong result.
- Suggested PR: small (treat an empty end_key as +inf; add an epoch monotonicity guard). The rest of #42 (update the cache from
  `EpochNotMatch.current_regions`, upstream `plan.rs:1030` `TODO: finer grained processing`) is class B.

### A12. PD error handling: header errors and missing stores (fork #115, #29)
- `PdMessage::send` maps `header.error` to `internal_err!` (`src/pd/cluster.rs:363-364`), so callers cannot tell a PD error
  from an internal one.
- `get_store` does `resp.store.unwrap()` (`src/pd/retry.rs:178`): it panics if PD returns no store. Whether PD sends that
  without a header error is unverified.
- `NodeState::Removed` is not treated like Tombstone (`src/region_cache.rs:272` checks only `StoreState::Tombstone`).
- `get_region_by_id` retries and reconnects 10 times when PD says the region does not exist (`src/pd/retry.rs:162-171`; fork #29).
- Suggested PR: small, one per item. Medium value.

### A13. API V2 open-ended range for the maximum keyspace id wraps to keyspace 0 (fork #63)
- Bug: the end bound is `encode_keyspace(keyspace_id + 1)`, but `keyspace_prefix` overwrites byte 0 with the mode prefix.
  For `keyspace_id = 0x00ff_ffff`, `+1` = `0x0100_0000`, which wraps to `x\0\0\0`, so the end key is before the start key.
- Upstream (verified): `src/request/keyspace.rs:89-95`, `:265-272`.
- Suggested PR: tiny (`keyspace_end_prefix`: increment the full big-endian prefix). Edge case only; low risk.

### A14. Minor / lower confidence
- `UpdateGCSafePoint` result reduced to `bool` (`src/pd/retry.rs:200`). Exposing the returned u64 safepoint (fork #115) is an
  additive API, not a bug fix.
- MaxTS (u64::MAX) snapshots fill the read cache. Re-reads may then trip `assert!` in `buffer.rs:311-319` (fork #114).
  This only matters if a caller builds a MaxTS snapshot; unverified that upstream users do.

## 3. Class B: features and parity upstream may want (large or design-level)

- #12/#13 client-go Backoffer (per-error curves, shared 20 s budget): replaces the `Backoff` API used everywhere; public API change.
- #14/#15 per-request RPC timeouts plus the TiKV deadline (`max_execution_duration_ms`): touches every request type and the retry loop.
- #19/#20/#30 store liveness (gRPC health probes, skip an unreachable leader): background tasks and runtime handling. Overlaps with
  upstream #562 (follower fallback when the leader is unreachable), so reconcile the two first.
- #26 TiKV requests over BatchCommands streams: a new transport layer; big performance change, big review.
- #36–#40 ReplicaSelector and Follower/Mixed/PreferLeader replica read: a new routing subsystem; needs #35 and #12.
- #42 update the region cache from `EpochNotMatch.current_regions` (2.1k lines); #44–#47 region cache TTL/GC, batch region
  loading, store refresh, `Arc` regions: rewrites `region_cache.rs`.
- #66/#67 StaleCommand in-place retries, 50 s replica attempt cap, PD down_peers filtering: needs ReplicaSelector (#36).
- #49–#53 PD connect/GetMembers timeouts, init retry, TSO timing, reconnect coalescing: a PD client rework, builds on #17.
- #41/#48 HTTP/2 keepalive, CA-only TLS, TCP_USER_TIMEOUT: modest size but a behaviour and config surface change; a plausible
  medium PR if upstream wants keepalive.
- #60 plain-2PC `min_commit_ts = max(start, for_update)+1` and `Context.is_retry_request` on retries: small each, but they
  change the wire protocol; propose them together with A1.
- #25 run single-shard plans on the calling task (performance): small, but changes panic propagation (panic instead of `JoinError`).
- #1–#6, #8/#9 lock resolution for reads (lock hints, background resolve, TTL-capped backoff, lite resolve, shared status cache,
  low-resolution ts): large, depends on the fork's lock resolver structure.
- #31/#32/#33/#34 TransactionOptions context fields (priority, request_source, resource group), owned forward/reverse
  `KVScanner`, `get_prev_region`, `mvcc_get_by_key`, SafeTsCache: useful APIs, large surface. #32 also fixes per-pair
  `ScanResponse` error handling (not checked against upstream: unverified).
- #114 remaining parts (resolve_locks backoff, write timeouts) and #116 chunking of rollback/pessimistic requests: parity, medium.
- Pre-PR commits: multiple gRPC connections per store, MaxTS point gets with client-go lock handling: small to medium, optional.
- #21 make `proto` public (upstream has a private `mod proto`, `src/lib.rs:108`): a tiny API decision.

## 4. Class C: not candidates (tidb-rs specific)

- Coprocessor API for tidb-rs: #22, #23, #27, #117 (`CopSender`, retiring `Snapshot::coprocessor`, API v2 in CopSender) and the
  pre-PR DAG coprocessor commit. Shaped around tidb-rs `SendReqCtx` semantics.
- Observability parity for tidb-rs dashboards: `client-go-metrics` feature (pre-PR), #16, #18, #28 (client-go log formats).
- Provenance and spec docs: #74, #81, #86, #90, #99, #105, #108, #113, #119 (`// go:` markers, `specs/`).
- Test harnesses tied to client-go / tidb-rs: #54, #55 (test part), #56, #57/#60 (test parts), #62 (Go interop), #120, and the
  govec differential vectors in #61/#63/#64.
- Fork CI and hooks: #7 (CI for `tidb-rs/*` branches), #65 (SchemaValidator pre-commit hook for TiDB DDL), and tidb-rs failpoints.

## 5. Suggested order

1. A4 ScanLock end_key (1 line). 2. A6 status panic. 3. A9a on_my_way_id leak. 4. A8a retry sleep. 5. A7a PD decoding limit.
6. A2a/A2b BatchGet error + Action unwrap. 7. A13 keyspace end key. 8. A5 raw reverse scan. 9. A3a CheckNotExists.
10. A1 async-commit/1PC commit ts. Then A10, A11, A12, A8b, and the rest of A2/A3.
The small ones are independent and touch different files. A1 and A3 both edit `Committer` in `transaction.rs`: send them one after the other.
