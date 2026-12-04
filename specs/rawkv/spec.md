# RawKV Client & Batching (`rawkv`, `internal/kvrpc`) Parity Spec

Baseline reference: `client-go` commit `c3b50791b9fb` (as pinned by TiDB v8.5.8).

This document summarizes the Group 8 (`dulao5/tidb-rs#598` / `#43`) closed-set parity audit of `client-go/rawkv` (43 functions) and `client-go/internal/kvrpc` (2 functions) against `client-rust` (`src/raw/client.rs`, `src/raw/requests.rs`, `src/raw/lowering.rs`, `src/raw/mod.rs`, `src/request/shard.rs`).

---

## 1. Closed-Set Audit Summary

- **`rawkv` (`43` functions)**: `28 mapped` (`0 L1 / 10 L2 / 18 L3`), `7 gap` (`0 P0 / 1 P1 / 6 P2`), `8 X` (`5` `test_prob.go` probes, `3` Go option/nil-slice helpers) — **80.0% parity** (`28/35`).
- **`internal/kvrpc` (`2` functions)**: `1 mapped` (`AppendBatches` `L2`), `1 gap` (`AppendKeyBatches` `P1`).

---

## 2. Filed Issues & Known Differences

- **`#109` (P0, correctness/availability — `scan_reverse` multi-region bug, `retryable_scan` failover/backoff, `start < end` pre-guards, resolved)**:
  - `RawClient::scan_inner` & `retryable_scan` (`src/raw/client.rs`) now route reverse scans via `region_for_end_key(&end_key)` and step backward via `region.start_key()` (stopping on empty or `<= start_key`), preserving global descending order and early limit termination across multiple regions (both bounded and open-ended, V1 and API v2).
  - `retryable_scan` now uses `self.backoff.clone()` (not hardcoded `DEFAULT_STORE_BACKOFF`), retries transient gRPC errors with store-liveness check + cache invalidation + `BackoffType::TikvRpc` + `is_retry_request = true`, handles `EpochNotMatch` via `plan::on_region_epoch_not_match`, and routes all other region errors through `metrics::backoff_type_for_region_error` (failing fast on terminal region errors).
  - Both `scan_inner` and `delete_range` enforce Go's `is_empty_range` (`end.is_some_and(|e| !e.is_empty() && start >= e)`) pre-guard before dispatching any RPC.
- **`#110` (P1, correctness/availability — `batch_put_with_ttl` `ttls` panic/truncation, `APIVersion::V1ttl`, atomic-mode parity)**:
  - `new_raw_batch_put_request` (`src/raw/lowering.rs:55-56`) calls `ttls.take(pairs.len())` + `assert_eq!`, panicking on short/empty `ttls` and silently truncating extra entries (Go accepts empty `ttls`, returns an error on length mismatch, and sets legacy scalar `req.ttl = ttls[0]`).
  - `Config` lacks `WithAPIVersion` / `APIVersion::V1ttl` support (`Keyspace::api_version()` derives V1/V2 solely from `Config::keyspace`).
  - `batch_delete` and `delete_range` reject `self.atomic == true` (and `new_raw_batch_delete_request` omits `for_cas: self.atomic`); `with_atomic_for_cas` is one-way (`true` only) and `with_cf` cannot clear CF or accept arbitrary CF strings.
- **`#111` (P1, availability — 512-key `AppendKeyBatches` chunking & `20 s` `rawkv` defaults)**:
  - `RawBatchGetRequest` uses unchunked `shardable_keys!` and `RawBatchDeleteRequest` chunks by `16 KiB` key bytes rather than `512`-key `AppendKeyBatches`.
  - `RawClient::new_with_config` defaults to `DEFAULT_REGION_BACKOFF` (`~1.5 s` vs `rawkvMaxBackoff = 20 s`), writes use `30 s` `READ_TIMEOUT_SHORT` vs `20 s` `MaxWriteExecutionTime`, `batch_get` returns unordered `Vec<KvPair>` failing the whole batch on any `pair.error`, and `rawkv_*` metrics / per-call `RawOption` are omitted.
- **Additional `L2`/`L3` & `P2` notes**:
  - `RawClient::compare_and_swap` (`L2`) safely refuses retry on ambiguous outcomes (`retry_multi_region_terminal_on_ambiguous_outcome`).
  - `Batchable::batches` (`src/request/shard.rs:69`, `AppendBatches` `L2`) checks `size + item_size >= batch_size` before push (keeping multi-item batches strictly `< 16 KiB`) and preserves duplicate keys via sort instead of Go map overwrite.
  - `RawClient::{Checksum, Close, ClusterID, GetPDClient}`, `WithPDOptions`, and `WithGRPCDialOptions` are tracked as `P2` gaps.
