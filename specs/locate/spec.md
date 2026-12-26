# Locate / Region Cache Parity Spec

Baseline reference: `client-go` commit `c3b50791b9fb` (as pinned by TiDB v8.5.8).

This document records the behavior of `client-go` (`internal/locate/`), the corresponding `client-rust` implementation, and any known differences for the region-cache and region-error features covered in PRs A1/A2/A3/A4 (`#42`, `#44`, `#45`, and store-refresh / `#45` follow-up).

---

## 1. Idle TTL (600 s + up to 60 s Jitter) & Sliding Expiry

### 1.1 `client-go` behavior

- `internal/locate/region_cache.go:141-165, 185-188`:
  - `regionCacheTTLSec = 600`, `regionCacheTTLJitterSec = 60`.
  - `nextTTL(ts)` returns `ts + regionCacheTTLSec + rand.Int63n(regionCacheTTLJitterSec)` (range `[ts + 600, ts + 660)` in whole epoch seconds).
- `internal/locate/region_cache.go:431`: `newRegion` initializes `r.ttl = nextTTL(time.Now().Unix())`.
- `internal/locate/region_cache.go:448-478`:
  - `Region.isCacheTTLExpired(ts)`: returns `ts > atomic.LoadInt64(&r.ttl)`.
  - `Region.checkRegionCacheTTL(ts)`: atomic CAS loop:
    1. If `ts > ttl`, returns `false` (expired).
    2. If `r.checkSyncFlags(needExpireAfterTTL)` or `ttl > ts + regionCacheTTLSec` (still within the random jitter headroom above `ts + 600`), returns `true` without performing an atomic write.
    3. Otherwise computes `newTTL = nextTTL(ts)` once and updates `r.ttl` via `CompareAndSwapInt64` to slide idle expiration forward.
- Lookups checking TTL (`internal/locate/region_cache.go:915-919, 1054, 1561-1624, 1738-1763, 2032-2058`):
  - `searchCachedRegionByKey` (`LocateKey`, `LocateEndKey`, `TryLocateKey`), `searchCachedRegionByID` (`LocateRegionByID`), and `GetCachedRegionWithRLock` + `Region.isValid()` (`GetTiKVRPCContext`) all treat expired entries as misses and trigger PD reloads where applicable (`LocateKey`, `LocateEndKey`, `LocateRegionByID`) or return `nil` (`GetCachedRegionWithRLock`).

### 1.2 `client-rust` implementation

- Constants and entry state (`src/region_cache.rs`):
  - `DEFAULT_REGION_CACHE_TTL = 600s`, `DEFAULT_REGION_CACHE_JITTER = 60s`.
  - `CachedRegion` wraps `RegionWithLeader` with an atomic `ttl_ms: AtomicI64` stored in milliseconds relative to `RegionCacheCore::start` (`tokio::time::Instant::now()`).
  - `RegionCacheCore::next_ttl_ms(now_ms)` picks `now_ms + base_ttl_ms + rand(0..jitter_ttl_ms)` matching `nextTTL`'s `[base, base + jitter)` distribution at millisecond resolution.
  - `RegionCacheCore::check_entry_ttl(entry)` implements the same `now_ms > ttl` expiry predicate, the same `ttl > now_ms + base_ttl_ms` jitter-window CAS skip, and the same single-computation CAS loop to slide TTL on active lookups.
  - Every lookup method in `RegionCache` checks `check_entry_ttl`:
    - `get_region_by_key` -> falls through to `read_through_region_by_key` on expiry.
    - `get_region_by_end_key` -> falls through to `read_through_region_by_end_key` on expiry (and `read_through_region_by_end_key` skips expired tail entries when seeding its empty-key walk cursor).
    - `get_cached_region_by_ver_id` -> returns `None` on expiry (mirroring `GetCachedRegionWithRLock` + `isValid`).
    - `get_region_by_id` -> falls through to `on_my_way_id` singleflight / `read_through_region_by_id` on expiry.

### 1.3 Known differences

1. **Monotonic milliseconds vs wall-clock Unix seconds**: `client-rust` measures elapsed monotonic milliseconds (`tokio::time::Instant`) from cache construction instead of wall-clock `time.Now().Unix()` seconds. This avoids wall-clock NTP step sensitivity and supports deterministic `tokio::time::pause()`/`advance()` tests, while preserving `[600s, 660s)` semantics.
2. **`DownPeers` flag and store epoch / liveness freeze**: `client-go` sets `needExpireAfterTTL` when `DownPeers` are present (`region_cache.go:426-428`) or a backing store has stale epoch / non-reachable liveness (`region_cache.go:2877-2886`) so those regions expire after 600 s even while active. `client-rust` matches both: `RegionWithLeader::has_down_peers()` (populated from PD `GetRegionResponse.down_peers`, `ScanRegions`, and `BatchScanRegions`) seeds `NEED_EXPIRE_AFTER_TTL` in `CachedRegion::new`, and `check_entry_ttl` / `gc_round` also freeze TTL on store epoch bumps, `Tombstone` state, or non-reachable `StoreLiveness`.
3. **`get_region_by_key` / `get_region_by_id` no pre-delete on lookup expiry**: Matches `client-go` (`searchCachedRegionByKey` / `searchCachedRegionByID` only flag `expired = true` without mutating the map on read lock); `insert_region` overwrites once PD answers (even for the same `RegionVerId` since `preserve_existing_leader` is `false` on `add_region`), and background GC sweeps unaccessed expired entries.

---

## 2. Background Expired-Region GC (50 regions/sec)

### 2.1 `client-go` behavior

- `internal/locate/region_cache.go:783, 811-813, 2801-2889`:
  - `cleanCacheInterval = 1s`, `cleanRegionNumPerRound = 50`.
  - When `RegionsRefreshInterval == 0`, `NewRegionCache` schedules `gcRoundFunc(cleanRegionNumPerRound)` every 1s via `bgRunner`.
  - Each round starts at `cursor` (`[]byte("")` initially), takes `mu.RLock()`, walks `sorted.b.AscendGreaterOrEqual(cursor, ...)` for at most `limit` items (50), records expired entries via `isCacheTTLExpired(ts)`, advances `cursor` to the 51st item (or resets to `[]byte("")` on wraparound), and releases `mu.RLock()`.
  - If expired items were collected, acquires `mu.Lock()`, deletes them from `sorted.b`, and calls `removeVersionFromCache(verID, regionID)` directly without incrementing `InvalidateRegionFromCache`.
  - `Close()` cancels `bgRunner` context and waits for the goroutine to exit.

### 2.2 `client-rust` implementation

- `DEFAULT_GC_INTERVAL = 1s`, `DEFAULT_GC_REGION_NUM_PER_ROUND = 50`.
- `RegionCacheCore::gc_round` + `run_gc_loop`:
  - Holds a `Weak<RegionCacheCore>` and a `watch::Receiver<GcControl>`; never blocks sync construction outside a Tokio runtime (`Handle::try_current()`), supports runtime relocation via `PdRpcClient::set_liveness_runtime` -> `RegionCache::set_runtime`, and terminates promptly on `Drop` / `RegionCache::shutdown` via `GcControl { stopped: true }`.
  - Phase 1 acquires `region_cache.read().await`, scans `key_to_ver_id.range(cursor..)` up to `limit` items, captures the `(limit + 1)`-th start key as the next cursor (or `Key::EMPTY` on wrap), collects expired `RegionVerId`s, and drops the read guard.
  - Phase 2 (only if expired candidates exist) acquires `region_cache.write().await` and **re-checks `entry.is_ttl_expired(now_ms)` under the write lock** before calling `evict_expired_region` (`remove_region_entry`, verifying `id_to_ver_id` and `key_to_ver_id` still point to `ver_id` before deleting), without incrementing `InvalidateRegionFromCache`.

### 2.3 Known differences

1. **Re-check under write lock**: `client-rust` re-verifies `is_ttl_expired(now_ms)` under the write lock in `gc_round` before removing `ver_id`, closing a race where a concurrent PD reload inserts a fresh `CachedRegion` with the same `RegionVerId` between read-lock scan and write-lock deletion. (`client-go` calls `b.Delete(item)` unconditionally under `mu.Lock()`.)
2. **GC-phase `needDelayedReload*` sync flags**: `client-go` also promotes `needDelayedReloadPending` -> `needDelayedReloadReady` alongside store-epoch `needExpireAfterTTL` in `gcRoundFunc` (`region_cache.go:2866-2886`). `client-rust` updates `needExpireAfterTTL` in `gc_round` and `check_entry_ttl`; `needDelayedReload*` flags remain omitted.

---

## 3. `EpochNotMatch` Direct Update from `current_regions`

### 3.1 `client-go` behavior

- `internal/locate/region_cache.go:2636-2694` (`OnRegionEpochNotMatch`), `:1969-2029` (`insertRegionToCache`), `internal/locate/sorted_btree.go:1-151` (`removeIntersecting`), `internal/locate/region_request.go:862-864` (`IsFakeRegionError`), `:1916-1927`:
  - Empty `CurrentRegions`: invalidates cached region (`EpochNotMatch` reason) and returns `(false, nil)`.
  - TiKV behind (`meta.Id == ctx.Region.id` and `confVer < ctx.Region.confVer || version < ctx.Region.ver`): preserves cache and backs off `BoRegionMiss`, returning `(true, err)`.
  - Otherwise builds `newRegions` from `CurrentRegions`, switches each initial work leader to the store from `ctx.Store.storeID` (`OnRegionEpochNotMatch:2675-2677`, unless TiFlash), invalidates the old region unless unchanged, and calls `insertRegionToCache(r, true, true)`.
  - On KV callers (`txnkv/txnsnapshot/snapshot.go:561, 862`, `txnkv/txnsnapshot/scan.go:280`, `txnkv/transaction/{prewrite,pessimistic,commit,pipelined_flush,2pc}.go`), `BoRegionMiss` is skipped when `!IsFakeRegionError(regionErr)` (i.e., `len(CurrentRegions) > 0`).
  - On TiDB Coprocessor (`pkg/store/copr/coprocessor.go:1548-1570`), `handleCopResponse` sleeps `BoRegionMiss` on all returned `regionErr`s (including real `EpochNotMatch`) before calling `buildCopTasks`.

### 3.2 `client-rust` behavior & differences

- `RegionCache::on_region_epoch_not_match`, `PdRpcClient::on_region_epoch_not_match_with_codec`, `plan::on_region_epoch_not_match`, `CopSender::handle_cop_region_error`:
  - Validates `region_epoch.is_some()`, `start_key < end_key` (with empty `end_key` treated as `+inf`), electable voter presence (skipping witnesses/learners), epoch advancement over `ver_id`, and memcomparable key boundaries when `enable_codec` is active before inserting `current_regions` into `RegionCache` without PD calls (`EpochNotMatchOutcome::Updated`).
  - `insert_region` checks epoch monotonicity on both `id_to_ver_id` and intersecting `key_to_ver_id` ranges (including tail regions with `end_key.is_empty()`), logs stale rejections at `debug!` level, and returns `()`.
  - **Leader hint store (`leader_hint_store_id`)**: `plan::on_region_epoch_not_match` passes the cached leader's store ID (`region_with_leader.leader`) rather than the responding peer's store ID (`ctx.Store.storeID` in Go). They agree on leader reads; on follower/mixed replica reads this avoids installing a follower as the initial work leader on updated child/merged regions.
  - **Unusable non-empty `current_regions` (`EpochNotMatchOutcome::Invalidated`)**: For empty `current_regions`, both `client-go` (`IsFakeRegionError`) and `client-rust` back off `BoRegionMiss` before reloading from PD. For non-empty but unusable `current_regions` (missing epoch, `start >= end`, no electable voter, non-advancing epoch, or codec decode error), `client-go`'s `IsFakeRegionError` is `false` so KV callers reload without sleeping (or Go `OnRegionEpochNotMatch` may insert/resend without backoff), whereas `client-rust` invalidates `ver_id` and conservatively pays one `BoRegionMiss` (2 ms initial step) before reloading to prevent tight retry loops.

---

## 4. Merge-Phase `bo_regionMiss` & `region_not_found` / `StaleCommand` Root Cause

### 4.1 Observed `#42` Phase B discrepancy (29.43 s concurrent workload, 16 splits, 74 leader transfers, 21 merges)

| Metric | Go TiDB v8.5.8 | `tidb-rs` (`#42`) | Notes |
|---|---:|---:|---|
| Cop RPCs | 81,875 (2 threads) | 168,034 (4 threads) | ~2.05x Cop concurrency |
| `region_err_total{type="epoch_not_match"}` | 31 | 30 | Similar rate |
| `region_err_total{type="region_not_found"}` | 21 | 27 | Merged-away source regions |
| `region_err_total{type="stale_command"}` | 12 | 30 | Higher under 2x Cop rate & transfers/merges |
| `backoff_seconds_count{type="regionMiss"}` | 42 (0.090 s) | **88 (0.182 s)** | `30 + 27 + 30 = 87` vs Go `42` |
| `region_cache_ops{type="get_region_when_miss",ok}` / `pd_get_region` | 6 | **49** | Extra PD `GetRegion` misses |

### 4.2 Root-cause breakdown

1. **Primary bug fixed in A2 — `CopSender` `StaleCommand` double-penalty and cache invalidation (`src/transaction/copr_sender.rs`)**:
   - **Before A2**: `CopSender::handle_cop_region_error` called `handle_region_error` on `StaleCommand`, which **invalidated the region cache** (`plan.rs`), slept `BackoffType::StaleCommand`, and returned a pseudo `EpochNotMatch` (`epoch_not_match_resp()`). `tidb-rs` (`crates/store/src/copr/coprocessor.rs` `handle_cop_response_keep`) then slept **`BoRegionMiss` a second time** and rebuilt Cop tasks (`locate_key_ranges` -> cache miss -> **PD `GetRegion`**).
   - That single bug accounts for **~30** of `tidb-rs`'s 88 `bo_regionMiss` backoffs (`30 epoch_not_match + 27 region_not_found + 30 stale_command = 87`, matching `88` within 1 exhausted error) and **~30** of the 49 `pd_get_region` calls.
   - **What `client-go` does (`internal/locate/region_request.go:1969-1981`, `internal/locate/replica_selector.go:139-248, 709`)**:
     - With `replicaSelector != nil`, `StaleCommand` performs **zero backoff sleep** and **zero region cache invalidation**, returning `(true, nil)` so `replicaSelector` retries in place:
       - In `Leader` mode, `isLeaderCandidate` retries the cached leader up to `maxReplicaAttempt = 10` times, then steps through remaining voters (`1` attempt each, `replica_read = false`).
       - In non-`Leader` modes (`Follower`, `Mixed`, `PreferLeader`), `ReplicaSelectMixedStrategy` (`maxAttempt = 1`) immediately steps to the next untried replica.
       - Only if every candidate exhausts does `replicaSelector` invalidate the region and `SendReqCtx` return a pseudo `EpochNotMatch` (`region_request.go:968`).
   - **A2 fix**:
     - `ReplicaSelector::on_stale_command` (`src/request/replica.rs`) implements the bounded leader (`MAX_REPLICA_ATTEMPT = 10`) then voter / per-replica retry state.
     - `CopSender::handle_cop_region_error` (`src/transaction/copr_sender.rs`) records `metrics::region_error`, logs `debug!`, calls `selector.on_stale_command()`, and returns `ContinueRound` with 0 sleeps and 0 cache invalidation (relying on `finish_exhausted_round` only when all candidates exhaust).
     - `plan::handle_region_error` (`src/request/plan.rs`) no longer invalidates the region cache on `StaleCommand` (matching the non-selector `else` branch in `region_request.go:1975-1980`: backs off `BoStaleCmd` without invalidating cached regions).

2. **`RegionNotFound` matches Go 1:1**:
   - In `CopSender`, follower `RegionNotFound` in non-Leader mode invalidates cache and retries the cached leader once with 0 sleeps (`replica_selector.go:513-529`); Leader-mode `RegionNotFound` invalidates cache and returns `RegionNotFound` with 0 inner sleeps (`replica_selector.go:530-531`) so outer `tidb-rs` sleeps `BoRegionMiss` once (`coprocessor.go:1556`). There is no double backoff on `RegionNotFound`.

3. **Remaining structural reasons why Go had `bo_regionMiss = 42` and `pd_get_region = 6`**:
   - **Go `bo_regionMiss = 42 < 31 + 21 = 52`**: In Go, `StaleCommand` (12) incurred 0 `BoRegionMiss`, and Go KV callers (`snapshot.go:561, 862`) skipped `BoRegionMiss` when `!IsFakeRegionError(regionErr)` (real `EpochNotMatch` during concurrent PointGets), whereas Cop (`coprocessor.go:1556`) slept `BoRegionMiss` on all `regionErr`s returned by `SendReqCtx` (21 `region_not_found` + ~21 Cop `epoch_not_match` = 42).
   - **Remaining `pd_get_region` (~19 vs Go 6)**: Go `coprocessor.go:356` -> `BatchLocateKeyRanges` uses `BatchScanRegions` (`pd_scan_regions`, PR **A3**) when reloading after `region_not_found` / missing merged-away regions, whereas `client-rust` `CopSender::locate_key_ranges` loops with `region_for_key` (`pd_get_region`).
   - **Cop RPC ratio (168,034 vs 81,875, ~2.05x)**: `tidb-rs` ran 4 Cop threads vs Go TiDB's 2 in the `#42` benchmark, driving ~2x higher Cop concurrency during live merges.

---

## 5. `BatchLoadRegionsWithKeyRanges` / `BatchScanRegions` & `ScanRegions`

### 5.1 `client-go` behavior

- `internal/locate/region_cache.go:81, 1399`: `defaultRegionsPerBatch = 128`, `maxRangesPerBatch = 16 * defaultRegionsPerBatch`.
- **PD RPC layer** (`pd/client/client.go:994-1094`):
  - `ScanRegions(ctx, key, endKey, limit, opts...)` sends `pdpb.ScanRegionsRequest` (supporting both modern `resp.Regions` and legacy `resp.RegionMetas` + `resp.Leaders` responses) and records `pd_client_cmd_handle_cmds_duration_seconds{type="scan_regions"}` / `failed`.
  - `BatchScanRegions(ctx, ranges, limit, opts...)` sends `pdpb.BatchScanRegionsRequest` with `KeyRange`s, `Limit`, `ContainAllKeyRange`, and `NeedBuckets`, and records `pd_client_cmd_handle_cmds_duration_seconds{type="batch_scan_regions"}` / `failed`. Neither `client-go` nor Go `pd/client` permanently caches an `Unimplemented` flag; fallback is evaluated per call.
- **Codec translation** (`internal/locate/pd_codec.go:127-166`, `internal/apicodec/codec_v1.go:154-174`):
  - `EncodeRegionKey` encodes all keys (including empty start key) in APIv1/codec mode, whereas `EncodeRegionRange` preserves empty `EndKey` as `+inf` rather than encoding empty bytes.
- **RegionCache scan/batch helpers** (`internal/locate/region_cache.go`):
  - `tryFindRegionByKey` (`:1617-1660`) and `scanRegionsFromCache` (`:2222-2261`) read contiguous TTL-valid cached regions without PD calls.
  - `scanRegions` (`:2263-2335`), `batchScanRegions` (`:2338-2437`), and `batchScanRegionsFallback` (`:2491-2523`): call `BatchScanRegions` (falling back on `codes.Unimplemented` to sequential `ScanRegions` over remaining uncovered ranges with decremented `limit`), validate coverage with `regionsHaveGapInRanges` (`:2439-2489`), filter leaderless regions when `needLeader` is requested via `handleRegionInfos` (`:2525-2561`), and record `RegionCacheCounter` (`scan_regions` / `batch_scan_regions`, `ok` / `err`) and `LoadRegionCacheHistogram`. Note `BatchScanRegions` `err` is not incremented when falling back on `Unimplemented`.
  - `BatchLoadRegionsWithKeyRange` (`:1850-1874`) and `BatchLoadRegionsWithKeyRanges` (`:1876-1899`): batch-insert all returned regions via `insertRegionToCache` (`:806, 1969-2029`) under a single write-lock acquisition.
  - `LoadRegionsInKeyRange` (`:1827-1848`) and `BatchLoadRegionsFromKey` (`:1901-1907`): paginate in chunks of `defaultRegionsPerBatch` (`128`) until `endKey` is covered.
  - `BatchLocateKeyRanges` + `batchLocateRangesMerger` + `rangesAfterKey` (`:1336-1522`): scan contiguous cached regions first, collect only uncovered/expired sub-ranges (`maxRangesPerBatch` per RPC), batch-load missing regions from PD, merge cached + loaded regions in key order, and advance `uncachedRanges` past `last.EndKey` until covered.
  - `LocateKeyRange` (`:1266-1304`): delegates single-range location to `BatchLoadRegionsWithKeyRanges(..., defaultRegionsPerBatch, WithNeedRegionHasLeaderPeer())`.

### 5.2 `client-rust` implementation

- **PD RPC & Retry layer** (`src/pd/cluster.rs`, `src/pd/retry.rs`, `src/pd/mod.rs`):
  - Added `Cluster::scan_regions` (`pdpb::ScanRegionsRequest`), `Cluster::batch_scan_regions` (`pdpb::BatchScanRegionsRequest` with `key_ranges`, `limit`, `contain_all_key_range`, `need_buckets`), and corresponding `PdMessage` / `PdResponse` impls (changing `PdResponse::header` to `Option<&pdpb::ResponseHeader>`).
  - Added `RetryClientTrait::scan_regions` and `RetryClientTrait::batch_scan_regions` (with backwards-compatible `Err(Error::Unimplemented)` defaults) and `RetryClient<Cluster>` implementations. `RetryClient::batch_scan_regions` short-circuits immediately on `is_unimplemented_error` (`Error::Unimplemented` or `tonic::Code::Unimplemented`) without sleeping or reconnecting; `regions_from_scan_response` handles both `resp.regions` and legacy `resp.region_metas` + `resp.leaders`, normalizing zeroed `Peer { id: 0, store_id: 0 }` leaders to `None`.
- **`RegionCache` batch loading** (`src/region_cache.rs`):
  - Constants & options: `DEFAULT_REGIONS_PER_BATCH = 128`, `MAX_RANGES_PER_BATCH = 16 * 128`, `BatchLoadOptions { need_leader, need_buckets, contain_all_key_range }`.
  - Implemented `scan_regions`, `batch_scan_regions`, `batch_scan_regions_fallback` (logging at `warn!` level matching `client-go`), `batch_load_regions_with_key_range`, `batch_load_regions_with_key_ranges`, `load_regions_in_key_range`, `batch_load_regions_from_key`, `locate_key_range_batch`, `batch_locate_key_ranges`, `BatchLocateRangesMerger`, `regions_have_gap_in_ranges`, `ranges_after_key`, `handle_region_infos`, and `insert_regions_batch` (one write-lock acquisition with fresh `next_ttl_ms`, `#42` overlap eviction, and preservation of an existing `Some(leader)` if incoming `leader` is `None` for the exact same `RegionVerId`).
  - Retry parity & guards: `scan_regions` and `batch_scan_regions` retry all four recoverable failure conditions — transient non-`Unimplemented` PD RPC errors, empty results, uncovered gaps (`regions_have_gap_in_ranges`), and all-leaderless results when `need_leader = true` — using `BackoffType::PdRpc` (`"pdRPC"`, `500ms..3000ms` `EqualJitter`, matching `client-go` `config/retry/config.go:125`) driven by the caller's `Backoff` budget without a hardcoded attempt cap. `Unimplemented` errors short-circuit immediately into `batch_scan_regions_fallback`, `bo = None` fails after 1 attempt, and corrupted/non-monotonic bounds (`validate_monotonic_region_bounds`) plus cursor non-progress immediately fail without retrying.
- **Hot-path wiring & codec handling** (`src/pd/client.rs`, `src/transaction/copr_sender.rs`, `src/store/mod.rs`):
  - `PdClient` exposes `scan_regions`, `batch_scan_regions`, `batch_locate_key_ranges`, `batch_locate_key_ranges_with_backoff`, `locate_regions_in_range_batch`, and `prewarm_key_ranges` (with backwards-compatible defaults for mock/test `PdClient`s).
  - `PdRpcClient` implements all six methods against `RegionCache`, encoding input keys/ranges (`encode_region_key`, `encode_region_range`) and decoding returned `RegionWithLeader` bounds (`decode_region_with_codec`) when `enable_codec` is active. `PdRpcClient::{batch_locate_key_ranges, locate_regions_in_range_batch}` (and `prewarm_key_ranges`, backing `regions_for_range` and `group_ranges_by_region`) supply `DEFAULT_REGION_BACKOFF` (`Backoff::no_jitter_backoff(2, 500, 10)` recording `BackoffType::PdRpc`) so transient scan gaps recover automatically while bounded unit tests remain fast.
  - `PdClient::regions_for_range` paginates lazily in batches of `DEFAULT_REGIONS_PER_BATCH` via `locate_regions_in_range_batch` buffered in a `VecDeque`.
  - `PdClient::group_ranges_by_region` coalesces input ranges (`coalesce_key_ranges`) and calls `prewarm_key_ranges` once before grouping.
  - `CopSender::locate_key_ranges` (`src/transaction/copr_sender.rs`) delegates to `pd_client.batch_locate_key_ranges_with_backoff(bo, ranges)`. Both (and `RegionCache::batch_locate_key_ranges`) take `&[(K, K)]` with `K: AsRef<[u8]>`, so callers (`tidb-rs`) pass borrowed `(&[u8], &[u8])` ranges without copying the keys; owned `(Vec<u8>, Vec<u8>)` still works. Only the API v2 keyspace path builds owned (encoded) ranges.
- **Metrics** (`src/metrics.rs`):
  - Registered `BackoffType::PdRpc` (`"pdRPC"`, matching `metrics/shortcuts.go:233`), `PdCmd::ScanRegions` (`"scan_regions"`), `PdCmd::BatchScanRegions` (`"batch_scan_regions"`), and `RegionCacheOp::{ScanRegions, BatchScanRegions}` across `tidb_tikvclient_backoff_seconds`, `pd_client_cmd_handle_*`, `tidb_tikvclient_region_cache_operations_total`, and `tidb_tikvclient_load_region_cache_seconds`.

### 5.3 Known differences

1. **Default `need_leader = false` on range lookups**: `BatchLoadOptions::default()` sets `need_leader = false` (whereas `client-go`'s `LocateKeyRange` passes `WithNeedRegionHasLeaderPeer()`). This matches `client-rust`'s `RegionCache::get_region_by_key` / `RegionWithLeader` handling where replica selection and leader resolution occur per RPC rather than failing region location when PD reports a transiently empty leader. `BatchLoadOptions { need_leader: true, .. }` remains available when callers require leader-filtered regions.
2. **Codec translation boundary (`PdRpcClient` / `CodecRetryClient` vs `RegionCache`)**: Aligned with `client-go` (`CodecPDClient`): `CodecRetryClient` (`src/pd/client.rs`) encodes outgoing PD query keys/ranges and decodes incoming PD region bounds before storing decoded `Arc<metapb::Region>` entries in `RegionCache`, eliminating per-hit key encodings and region clones when `enable_codec = true` (`TransactionClient` / keyspace `RawClient`). See Section 7.
3. **Protocol corruption guards & default internal range backoff**: `scan_regions` / `batch_scan_regions` match `client-go` by retrying gaps, empty results, all-leaderless responses (`need_leader = true`), and transient PD RPC errors under `BackoffType::PdRpc` until the caller's `Backoff` budget is exhausted. Non-monotonic bounds (`start >= end`, region after empty `+inf` tail, backwards `end_key`) or missing `region_epoch` immediately return an error without retrying, and `PdRpcClient` methods without an explicit caller `Backoff` (`regions_for_range`, `group_ranges_by_region` prewarm, `batch_locate_key_ranges`) use `DEFAULT_REGION_BACKOFF` (`2ms..500ms`, `10` attempts) instead of a multi-second `time_budget` so persistent failures in tests stay bounded.
4. **Tail cached region preservation in `BatchLocateRangesMerger`**: `client-go` (`region_cache.go:1470, 1486`) compares `*m.lastEndKey >= m.cachedRegions[m.cachedIdx].EndKey()`, which treats an empty cached `EndKey` (`+inf`) as `<= lastEndKey` and drops the cached tail region. `client-rust`'s `BatchLocateRangesMerger` guards `!cached_end.is_empty()` so unbounded cached tail regions are preserved after earlier uncached sub-ranges.
5. **Buckets metadata**: stored, exposed and refreshed since the region-bucket change; see Section 11.
6. **`group_keys_by_region` unchanged**: Point-key batching (`BatchGet` / `Prewrite` / `Commit`) continues to use `region_for_key` (matching `client-go`'s `GroupKeysByRegion` / `LocateKey`); batch scan optimization targets multi-region range operations (`CopSender::locate_key_ranges`, `regions_for_range`, `group_ranges_by_region`).

---

## 6. Store 10 s Background Refresh & `needExpireAfterTTL`

### 6.1 `client-go` behavior

- `internal/locate/region_cache.go:754-787, 815-833, 2803`:
  - `refreshStoreListInterval = 10 * time.Second`; `NewRegionCache` schedules `storeCacheUpdater.tick` at `10s` (`region_cache.go:785-786`) alongside `checkAndResolve` at `StoresRefreshInterval/4` (`60s / 4 = 15s`, `config/config.go:56`) and on `CheckStoreEvent` triggers (`store_cache.go:202-209`).
- `internal/locate/store_cache.go:225, 265-273, 485-540, 1135-1213`:
  - `storeCacheUpdater.tick` (`:1142-1172`) calls `fetchAllStores` (`GetAllStores` with `WithExcludeTombstone()`) every 10 s to discover missing `Up`/`Offline` stores (`insertMissingStores`) and periodically cleans up stale store metrics every 60 s.
  - `Store.reResolve` (`:485-534`) calls `fetchStore` (`GetStore(id)`): if `isStoreNotFoundError(err)` (`:538-540`) or `store == nil || store.GetState() == StoreState_Tombstone`, increments `store.epoch` (`atomic.AddUint32(&s.epoch, 1)`) and marks the store `tombstone` (`:503-511`); otherwise refreshes `addr`, `peerAddr`, `saddr`, `storeType`, and `labels` (`updateMetadataFrom`, `:265-273, 518-531`, rejecting empty addresses at `:514`).
- `needExpireAfterTTL` and invalidation (`internal/locate/region_cache.go:192, 368, 414, 465-469, 955-968, 2877-2886`):
  - `newRegion` records `storeEpochs[i] = atomic.LoadUint32(&store.epoch)` per peer store (`:414`).
  - `gcRoundFunc` (`:2877-2886`) sets `needExpireAfterTTL` on cached regions whenever any backing store's `epoch != storeEpochs[i]` or `store.getLivenessState() != reachable`.
  - `checkRegionCacheTTL` (`:467`) skips sliding TTL forward once `needExpireAfterTTL` is set, so active regions expire after their remaining TTL instead of renewing indefinitely.
  - `GetTiKVRPCContext` (`:955-968`) invalidates cached regions referencing a `tombstone` store (empty resolved `addr`) or stale `store.epoch` and returns `nil` so callers reload from PD.

### 6.2 `client-rust` implementation

- **Periodic 10 s store refresh lifecycle** (`src/region_cache.rs`):
  - `DEFAULT_STORE_REFRESH_INTERVAL = 10s` (`RegionCacheConfig::store_refresh_interval`).
  - `RegionCacheCore::run_store_refresh_loop` shares the `BgControl` (`watch`) and `Weak<RegionCacheCore>` + `WeakStoreFetcher` lifecycle with `run_gc_loop`: starts automatically inside a Tokio runtime, relocates via `RegionCache::set_runtime`, and exits immediately on `shutdown` / `Drop` with zero reference cycles.
  - `RegionCacheCore::store_refresh_round`:
    - Queries `get_all_stores()` (`Cluster::get_all_stores` keeps `exclude_tombstone_stores = false`, returning `Up`, `Offline`, and `Tombstone` stores in one RPC). On PD error, logs at `warn!` and leaves cache state intact for the next tick.
    - Updates `store_cache` addresses, labels (`zone`, etc.), and store states (`Up`, `Offline`, `Tombstone`) while ignoring non-tombstone updates with empty addresses.
    - For any cached non-tombstone store ID absent from `get_all_stores()`, confirms via `get_store(id)`: updates if present, or marks `Tombstone` + bumps store epoch when `is_store_not_found_error` holds (`"invalid store ID" && "not found"`, `"not found in response"`, gRPC `NotFound`, or mock `"store ... not found"`), tolerating transient PD errors.
    - Bumps `StoreTrack::epoch` (and sets `tombstone` on `Tombstone`) whenever a cached store changes address, changes `StoreState`, or becomes `Tombstone`, proactively marks `NEED_EXPIRE_AFTER_TTL` on cached regions referencing those stores, and invokes `stale_addr_invalidator` so `PdRpcClient::kv_client_cache` drops superseded or tombstoned endpoints.
- **`needExpireAfterTTL`, `StoreLiveness` & `map_region_to_store`** (`src/region_cache.rs`, `src/pd/client.rs`, `src/store/liveness.rs`):
  - `CachedRegion` snapshots `(store_id, Arc<StoreTrack>, epoch)` at cache insertion (`CachedRegion::new`, plus `track_store` in `update_leader`) and stores `sync_flags: AtomicU32` (`NEED_EXPIRE_AFTER_TTL`).
  - `StoreLiveness::checker()` (`LivenessChecker`, holding `Weak<liveness::Inner>`) is wired via `RegionCache::set_store_liveness` when `PdRpcClient::store_liveness` initializes (keeping `Weak<RegionCache>` inside the liveness probe to avoid cycles).
  - `RegionCacheCore::check_entry_ttl`: skips sliding TTL when `entry.need_expire_after_ttl()` is set, or freezes (`set_need_expire_after_ttl()`) immediately before sliding TTL if `should_freeze_entry_ttl` sees a bumped store epoch, `tombstone` store, or `LivenessChecker::get != Liveness::Reachable`. Hot-path reads inside the jitter window remain lock-free atomics.
  - `RegionCacheCore::gc_round` checks `!entry.need_expire_after_ttl() && should_freeze_entry_ttl(entry)` during its 50/s read scan and sets `NEED_EXPIRE_AFTER_TTL`, evicting entries once `now_ms > ttl_ms`.
  - `PdRpcClient::map_region_to_store` rejects `Tombstone` or empty-address stores by invalidating the cached region and returning `Err(Error::LeaderNotFound { region })`.

### 6.3 Known differences

1. **Single `10s` `get_all_stores()` loop vs separate `10s` insert-missing tick + `15s` `GetStore` poll**: In `client-go`, `storeCacheUpdater.tick` (`store_cache.go:1142-1172`) only inserts missing stores via `insertMissingStores`, leaving updates to existing stores to `checkAndResolve`/`reResolve` (`15s` / event-driven `GetStore`). Because PD `GetAllStores(exclude_tombstone_stores=false)` returns all `Up`, `Offline`, and `Tombstone` stores in one RPC, `client-rust`'s `store_refresh_round` refreshes existing stores' labels, addresses, states, and tombstones in that single `10s` pass (bumping `StoreTrack::epoch` on address/state changes) and only issues individual `get_store(id)` RPCs for cached non-tombstone stores absent from `get_all_stores()` (`O(1)` PD load per 10 s in healthy clusters).
2. **`Up <-> Offline` and address changes also set `StoreTrack::epoch` / `needExpireAfterTTL`**: In `client-go`, `reResolve` only bumps `store.epoch` on `Tombstone` / removed stores (updating `addr` in place without invalidating cached regions). In `client-rust`, address changes and `Up <-> Offline` transitions also bump `StoreTrack::epoch` and stamp `NEED_EXPIRE_AFTER_TTL` so cached regions referencing draining or replaced stores stop renewing TTL indefinitely, while `map_region_to_store` still routes to `Offline` or updated-address stores without interruption until `Tombstone` or TTL expiry.
3. **`DownPeers` edge-case differences & deferred `needDelayedReload*` / `on_send_fail`**: `client-rust` populates `RegionWithLeader::has_down_peers()` from PD `down_peers` (`GetRegion` / `ScanRegions` / `BatchScanRegions`), filters down peers from `region.peers` whenever at least one selectable voter remains (falling back to the first remaining selectable voter if the reported leader itself was down, matching `region_cache.go:375, 392-424`), and seeds `NEED_EXPIRE_AFTER_TTL` in `CachedRegion::new` (`region_cache.go:426-428`). Three intentional/pre-existing differences remain:
   - **All-voters-down safety fallback**: when filtering `down_peers` would leave zero selectable voters (all voters down, or only `Learner`/`Witness` peers left), `client-go` returns `"no available peers"` without caching (`region_cache.go:418-420`), whereas `client-rust` preserves the original `region.peers` and caches the region with `NEED_EXPIRE_AFTER_TTL` so callers can retry and expire cleanly.
   - **`update_leader` with a hint absent from `region.peers`** (pre-existing): `client-go` invalidates and reloads the region from PD if a `NotLeader` hint names a peer outside the cached peer list (e.g., a previously filtered down peer that recovered before TTL expiry), whereas `RegionCache::update_leader` currently accepts the hinted peer directly.
   - **`needDelayedReloadPending/Ready` and `RegionCache::on_send_fail`**: remain deferred (`ReplicaSelector` handles in-round failover, and `StoreLiveness` / store refresh freeze TTL).

---

## 7. Shared `Arc<metapb::Region>` / `Arc<metapb::Store>` & Codec Boundary

### 7.1 `client-go` behavior

- `internal/locate/region_cache.go`: `RegionCache` indexes and returns shared `*Region` pointers (`meta *metapb.Region`, `sync.Mutex` / atomic store/leader state) rather than copying `metapb.Region` (`StartKey`, `EndKey`, `Peers`) on cache hits. `switchWorkLeaderToPeer` updates only the leader index without reallocating `metapb.Region`.
- `internal/locate/store_cache.go`: `Store` entries are shared by pointer across lookups rather than deep-copying store metadata (`Address`, `Labels`, build/version strings) per request.
- `internal/locate/pd_codec.go` (`CodecPDClient`): translates keys and decodes `metapb.Region` ranges in place once at the PD boundary before entries are inserted into `RegionCache`, so cache hits compare decoded keys with zero per-lookup encoding or cloning.

### 7.2 `client-rust` implementation

- **`Arc<metapb::Region>` sharing (`src/region.rs`, `src/region_cache.rs`)**:
  - `RegionWithLeader` stores `pub region: Arc<metapb::Region>` alongside `pub leader: Option<metapb::Peer>` (`metapb::Peer` contains only fixed-width scalar fields and no heap allocations), with `RegionWithLeader::new(impl Into<Arc<metapb::Region>>, Option<metapb::Peer>)` and `switch_peer(&mut self, Option<metapb::Peer>)`.
  - Borrowed-slice helpers (`start_key_bytes`, `end_key_bytes`, `contains_bytes`, `contains_by_end_bytes`) and `BTreeMap::range::<[u8], _>` lookups allow `get_region_by_key`, `get_region_by_end_key`, `get_cached_region_by_ver_id`, `get_region_by_id`, `try_find_cached_region_by_key`, `scan_regions_from_cache`, `locate_key_range_batch`, `batch_locate_key_ranges`, `insert_region`, `remove_region_entry`, and `update_leader` to hit the cache without deep-cloning `metapb::Region` or allocating temporary `Key` buffers.
- **`Arc<metapb::Store>` & `Arc<KvClient>` sharing (`src/region_cache.rs`, `src/pd/client.rs`, `src/store/mod.rs`)**:
  - `RegionCache::store_cache` caches `Arc<metapb::Store>`, `PdRpcClient::kv_client_cache` caches `Arc<KvC::KvClient>`, and `RegionStore` holds `pub store: Option<Arc<metapb::Store>>` with `store_address(&self) -> &str`, avoiding `metapb::Store` (`labels`, `address`, `version`, etc.) and `KvClient` clones on `map_region_to_store`.
- **`CodecRetryClient` boundary (`src/pd/client.rs`)**:
  - `CodecRetryClient<C>` wraps `RetryClient` below `RegionCache`, encoding outgoing PD query keys/ranges (`encode_region_key`, `encode_region_range`) and decoding incoming `RegionWithLeader` bounds (`decode_region_with_codec` via `Arc::make_mut` once at insertion) when `enable_codec = true`. `on_region_epoch_not_match_with_codec` validates encoded ranges and decodes `current_regions` in place before insertion into `RegionCache`.
- **Lazy `ReplicaSelector` (`src/request/replica.rs`)**:
  - `ReplicaSelector::new_with_mode` defers allocating `Vec<Replica>` until `Leader`-mode fallback/retry/error state is needed (initializing eagerly only for follower-read modes), so happy-path `Leader` point-gets execute with zero `Vec<Replica>` heap allocations regardless of peer count.

---

## 8. Replica Selector (`ReplicaSelector`) & Differential Vectors

### 8.1 `client-go` behavior

- `internal/locate/replica_selector.go:101-588` (`replicaSelector`, `ReplicaSelectLeaderStrategy`, `ReplicaSelectMixedStrategy`, `calculateScore`, `onNotLeader`, `onDataIsNotReady`, `onRegionNotFound`, `onFlashbackInProgress`, `onReadReqConfigurableTimeout`):
  - **Scoring bit weights** (`storeSelectionScore`, `:356-361`): `NotSlow (1<<4) > LabelMatches (1<<3) > PreferLeader (1<<2) > NormalPeer (1<<1) > NotAttempted (1<<0)`, with uniform random selection among peers tied at the highest score.
  - **`calculateScore` (`:393-432`)**:
    - `ReplicaReadFollower`: leader receives neither `PreferLeader` nor `NormalPeer`; followers receive `NormalPeer`. A label-matching leader still outranks non-matching followers (`LabelMatches > NormalPeer`).
    - `ReplicaReadMixed`: when `len(labels) == 0`, leader and followers both receive `NormalPeer` (uniform across all voters); when `len(labels) > 0`, leader receives `PreferLeader` so a label-matching leader outranks a label-matching follower.
    - `ReplicaReadPreferLeader`: non-slow leader receives `PreferLeader` (outranking followers with the same label match; a label-matching follower still outranks a non-matching leader).
  - **Failover transitions**:
    - `NotLeader` with leader hint: updates cached leader and switches to `ReplicaReadLeader`.
    - `NotLeader` without hint: marks current replica `notLeaderFlag` and tries remaining voters.
    - Short read timeout (`DeadlineExceeded` with `MaxExecutionDurationMs < ReadTimeoutShort` on a read request): sets `deadlineErrUsingConfTimeoutFlag` and fails over to followers with `req.ReplicaRead = true`.
    - Follower `RegionNotFound` / `FlashbackInProgress`: switches to `ReplicaReadLeader` to retry the cached leader once (`RegionNotFound` hard-invalidates the region cache immediately).
    - Follower `DataIsNotReady`: sets `dataIsNotReadyFlag`, allowing non-leader followers up to `maxAttempt = 2` (`:326-331`) before cascading to remaining followers and finally the leader.

### 8.2 `client-rust` implementation & known differences

- `src/request/replica.rs` (`ReplicaSelector`, `calculate_score`, `is_labels_match`, `on_not_leader`, `on_read_timeout`, `on_data_is_not_ready`, `on_stale_command`, `switch_to_leader_mode*`):
  - Verified by **26 differential vectors** in `tests/vectors/client_go_v2/replica_selector.jsonl` (`govec_replay_replica_selector_vectors`: 17 initial selection/label-scoring cases + 9 error failover sequences), plus 8 stale-read sequences (§12).
  - `on_data_is_not_ready` mirrors `client-go`'s `maxAttempt = 2` for non-leader followers (`data_is_not_ready` flag) so a uniquely label-matched follower gets one retry before cascading to other followers and the leader, while remaining strictly bounded.
- **Coprocessor requests, point gets and batch gets no longer use `ReplicaSelector`**: they go through `RegionRequestSender` (`src/request/region_request.rs`, `src/request/send_selector.rs`), which has none of differences 1 and 2 below; all 53 sequences of `tests/vectors/client_go_v2/send_sequence.jsonl` match client-go. Its own differences: a store that failed or was busy is remembered by this request only (client-go also bumps the store's epoch and slow score, which other requests see), and proxy forwarding, busy threshold and learner reads are not ported. A point get and a batch get hand the region they just located to the first send, which then skips client-go's second cache lookup (`SendReqCtx`, `GetCachedRegionWithRLock`): a region that another request dropped from the cache in between is still sent to once, and TiKV answers with a region error if it is wrong. On a batch get over 70 regions the lookup costs CPU for nothing nearly always.
- **Known differences** (scan, lock resolution, writes):
  1. **Non-sticky `replica_read` after follower `NotLeader` hint**: In `client-go`, when a follower read receives `NotLeader(leader)` and `onNotLeader` switches to `ReplicaReadLeader`, `nextForReplicaReadLeader` does not reset `req.ReplicaRead` back to `false` (leaving `replica_read = true` on the leader retry). `client-rust` freshly computes `replica_read = false` when retrying the hinted leader.
  2. **Deterministic voter order on Leader-mode `NotLeader(nil)` fallback**: Outside short read-timeout deadline failover, `client-rust` (`select_next_idx_leader`) walks remaining voters deterministically in region peer order (`replica_read = false`) rather than selecting randomly among tied followers as `client-go`'s `ReplicaSelectMixedStrategy` does.
  3. **Slow-store EWMA scoring (`FLAG_NOT_SLOW`)**: `client-rust` sets `FLAG_NOT_SLOW` unconditionally because per-store `healthStatus.IsSlow()` is not yet tracked.
  4. **Learner peers**: `client-rust` excludes learner peers from `for_each_selectable_peer` (and omits `ReplicaReadType::Learner`), whereas `client-go` supports `ReplicaReadLearner`. Stale reads (§12) do select learners, as client-go does.

### 8.3 While reads and writes behave differently

Coprocessor requests, point gets and batch gets follow client-go's `RegionRequestSender`; the others still use the older retry code and move over one by one (`specs/request-sender/spec.md` §5). They share the region cache, the store cache and the liveness state:

| Shared state | What the older code does | Effect on a request that uses the new sender |
|---|---|---|
| Liveness of a store | runs the same check when a connection fails; it only turns "reachable" into "unreachable" | none: only the health check loop turns it back |
| Leader in the region cache | writes a `NotLeader` hint only if the hinted store is reachable, as client-go; after an ignored hint a write waits and asks the cached leader again (client-go's selector tries another replica) | none |
| Region cache | drops the region on any connection error | the next read loads the region from PD |
| Store cache and connection | drops the connection on any connection error | the next read connects again; requests in flight keep the old connection |

Remove this table when writes have moved.

---

## 9. Known Go Gaps (Remaining from `#44` / A2 & `#46` / A4)

The following `client-go` parity gaps from `#44` (A2) and `#46` (A4) have been closed or remain open:

1. **KV `StaleCommand` backoff routing — CLOSED**: `RetryableMultiRegion` (`src/request/plan.rs`) and `KVScanner` (`src/transaction/transaction/scanner.rs`) now route `StaleCommand` in-place through `ReplicaSelector::on_stale_command()` with 0 ms backoff and 0 cache invalidation until all candidates exhaust (matching `CopSender` and `client-go` `region_request.go:1969-1981`), verified by `govec_replay_region_error_vectors`.
2. **50 s `maxReplicaAttemptTime` cap in `ReplicaSelector::on_stale_command` — CLOSED**: `ReplicaSelector` (`src/request/replica.rs`) now tracks cumulative `attempted_time` per replica via `record_attempt_duration` (wired in `plan.rs`, `copr_sender.rs`, and `scanner.rs`) and caps Leader-mode in-place retries at both `MAX_REPLICA_ATTEMPT = 10` and `MAX_REPLICA_ATTEMPT_TIME = 50 s` (`region_request.go:620-628, 709-713`).
3. **Store refresh scope (`#46` / A4, intentional minor difference)**: `RegionCacheCore::store_refresh_round` refreshes labels/state for all stores returned by `get_all_stores()` on each 10 s tick (whereas `client-go`'s `storeCacheUpdater.tick` inserts missing stores only and relies on `Store.reResolve` for existing store updates).
4. **Region `DownPeers` `needExpireAfterTTL` & peer filtering (`#46` / A4) — CLOSED**: `build_region_with_leader` (`src/pd/retry.rs`) populates `RegionWithLeader::has_down_peers()` from PD `GetRegionResponse.down_peers`, `ScanRegions`, and `BatchScanRegions`, filters PD-reported down peers out of `region.peers` whenever at least one selectable voter remains (falling back to the first remaining selectable voter if the reported leader was down), and `CachedRegion::new` (`src/region_cache.rs`) seeds `NEED_EXPIRE_AFTER_TTL`, matching `client-go` `newRegion` (`region_cache.go:375, 392-428`). `RegionCacheMap::insert_region` bypasses its same-`ver_id` `refresh_ttl` fast path when `has_down_peers` or `peers` changed and never resurrects a filtered-out down leader via `preserved_leader`.

### 9.1 Group 1 Closed-Set Parity Audit (`dulao5/tidb-rs#598`)

Line-by-line audit of all **359** functions in `client-go/internal/locate` (319 TiDB-called; 187 mapped [31 L1 / 135 L2 / 21 L3], 76 gap [0 P0 / 16 P1 / 60 P2], 96 X; **71.1% parity**) is tracked in `dulao5/tidb-rs-tracker` `data/clientgo_funcs.tsv`. Newly identified P1 gaps and mapped-pair discrepancies are filed as:

- **`#68` (P1, correctness)**: `RegionRequestSender.validateReadTS` is not invoked automatically on read dispatch (`src/transaction/copr_sender.rs`, `src/request/plan.rs`).
- **`#70` (P1, availability)**: `ReplicaSelector` omits `replica.isEpochStale` (`StoreTrack::epoch` / `region.isValid()` mid-round check) and never increments `REPLICA_SELECTOR_FAILURE`.
- **`#71` (P1, performance/availability)**: `StoreHealthStatus` / `SlowScoreStat` / `HealthFeedback` slow-store EWMA scoring (`FLAG_NOT_SLOW`) is not implemented.
- **`#72` (P1, performance)**: `Store.updateServerLoadStats` / `EstimatedWaitTime` is not parsed from TiKV RPC responses (`store_estimated_wait_time` is hardcoded to `Duration::ZERO`).
- **`#73` (P1, mapped-pair discrepancies)**:
  1. Keyspace startup validation (`src/transaction/client.rs`, `src/raw/client.rs`): lacks `KeyspaceState::Enabled`, `id <= 0xFFFFFF`, and `"" -> "DEFAULT"` normalization. (`decode_region_with_codec` now decodes `Buckets.Keys`, Section 11.)
  2. `SafeTsCache` (`src/pd/safe_ts.rs`): calls `read_through_all_stores()` (PD `GetAllStores` RPC every 2 s) instead of reading local `store_cache` (and skips `get_all_stores` fallback on error).
  3. Unknown region error handling (`src/request/plan.rs`): falls through to `handle_region_error` and invalidates both region and store caches instead of ignoring/retrying conservatively. (`BucketVersionNotMatch` now follows client-go, Section 11.)
  4. Leader `NotLeader(hint)` backoff (`src/request/plan.rs`, `src/transaction/transaction/scanner.rs`): charges `BoRegionMiss` on leader hint update, and `CopSender` probes followers on Leader-mode `NotLeader(None)`.
  5. `is_deadline_exceeded_server_is_busy` (`src/request/plan.rs`): checks only `server_is_busy.reason`, ignoring top-level `region_error.message` (`"Deadline is exceeded"`).
  6. `onUpdateLeader` / `switch_to_leader_mode_with_hint` (`src/request/replica.rs`): refuses switching when `not_leader`/`deadline` flags are already set and allows `Liveness::Unknown` without liveness gate.
  7. `RegionCache::get_region_by_key` (`src/region_cache.rs`): `Error::RegionForKeyNotFound` does not retry under `BoPDRPC`.
  8. `RegionCacheMap::insert_region` (`src/region_cache.rs`): does not increment `InvalidateRegionFromCache` on evicted overlapping regions or return a stale `bool`.
  9. `RegionCache::read_through_store_by_id` (`src/region_cache.rs`): lacks per-store singleflight and `is_store_not_found_error` -> `Tombstone` transition.
- **Additional minor L2/L3 notes recorded in `data/clientgo_funcs.tsv`**:
  - `StoreLiveness` (`src/store/liveness.rs`) uses a 1 s tick calling `get_store_by_id` (instead of 30 s forced `reResolve`), maps `ProbeOutcome::Invalid` separately, deduplicates by `store_id`, and omits `TiKVStoreLivenessGauge` / `StatusCount`.
  - Three batch scan helpers (`batch_load_regions_with_key_range`, `load_regions_in_key_range`, `batch_load_regions_from_key`) are currently `#[cfg(test)]`-gated.
  - `PdClient::group_keys_by_region` (`src/pd/client.rs`) streams contiguous same-region runs (requires sorted input keys, unlike Go's map-based `GroupKeysByRegion`).

---

## 10. Traceability Matrix (A1 + A2 + A3 + A4 + B3 + ReplicaSelector Touched Functions)

| `client-go` (`c3b50791b9fb`) | Go location | `client-rust` location | Fidelity | Notes |
|---|---|---|---|---|
| `locate.NewRegionCache` | `region_cache.go:718-788` | `src/region_cache.rs` `RegionCache::with_config` | L2 | Starts background GC + 10 s store refresh when Tokio runtime is active |
| `locate.nextTTL` | `region_cache.go:159-165` | `src/region_cache.rs` `RegionCacheCore::next_ttl_ms` | L1 | Monotonic ms vs Unix secs |
| `locate.Region.isCacheTTLExpired` | `region_cache.go:448-450` | `src/region_cache.rs` `CachedRegion::is_ttl_expired` | L1 | `now_ms > ttl_ms` |
| `locate.Region.checkRegionCacheTTL` | `region_cache.go:453-478` | `src/region_cache.rs` `RegionCacheCore::check_entry_ttl` | L1 | Enforces `needExpireAfterTTL` + `StoreTrack` / `StoreLiveness` freeze |
| `locate.Region.{checkSyncFlags,setSyncFlags}` | `region_cache.go:494-510` | `src/region_cache.rs` `CachedRegion::{need_expire_after_ttl,set_need_expire_after_ttl}` | L1 | Atomic `NEED_EXPIRE_AFTER_TTL` bit |
| `locate.RegionCache.gcRoundFunc` | `region_cache.go:2814-2889` | `src/region_cache.rs` `RegionCacheCore::gc_round`, `run_gc_loop`, `evict_expired_region` | L2 | Re-checks expiry under write lock; sets `needExpireAfterTTL` via `StoreTrack` & `StoreLiveness` |
| `locate.RegionCache.Close` | `region_cache.go:811-813` | `src/region_cache.rs` `RegionCache::shutdown`, `Drop` | L2 | `watch` shutdown + `Weak` ref for GC & store refresh |
| `locate.refreshStoreListInterval` | `region_cache.go:2803` | `src/region_cache.rs` `DEFAULT_STORE_REFRESH_INTERVAL` | L1 | `10s` default, configurable in `RegionCacheConfig` |
| `locate.{storeCacheUpdater.tick,checkAndResolve}` | `store_cache.go:485-540,1142-1172`, `region_cache.go:817-833` | `src/region_cache.rs` `RegionCacheCore::store_refresh_round`, `run_store_refresh_loop` | L2 | `get_all_stores` + missing-store `get_store` confirmation; updates labels/addr/state & bumps `StoreTrack::epoch` |
| `locate.isStoreNotFoundError` | `store_cache.go:538-540` | `src/region_cache.rs` `is_store_not_found_error` | L1 | Matches PD `"invalid store ID ... not found"`, empty response, gRPC `NotFound` |
| `locate.RegionCache.GetTiKVRPCContext` | `region_cache.go:955-968` | `src/pd/client.rs` `PdRpcClient::map_region_to_store` | L2 | Rejects `Tombstone`/empty-addr store, invalidates cached region |
| `locate.Store.getLivenessState` | `store_cache.go:625-627` | `src/store/liveness.rs` `StoreLiveness::checker`, `LivenessChecker::get` | L2 | Weak handle wired into `RegionCacheCore::should_freeze_entry_ttl` |
| `locate.RegionCache.searchCachedRegionByKey` | `region_cache.go:1561-1615,2032-2040` | `src/region_cache.rs` `RegionCache::get_region_by_key` | L2 | Uses `check_entry_ttl` |
| `locate.RegionCache.LocateEndKey` | `region_cache.go:1548-1567,2032-2040` | `src/region_cache.rs` `RegionCache::get_region_by_end_key`, `read_through_region_by_end_key` | L2 | Checks TTL; `Key::EMPTY` walks monotonically |
| `locate.RegionCache.GetCachedRegionWithRLock` | `region_cache.go:916-919,2549-2554` | `src/region_cache.rs` `RegionCache::get_cached_region_by_ver_id` | L2 | Enforces `check_entry_ttl` like `isValid` |
| `locate.RegionCache.LocateRegionByID` | `region_cache.go:1738-1780,2043-2058` | `src/region_cache.rs` `RegionCache::get_region_by_id` | L2 | `check_entry_ttl` + `on_my_way_id` singleflight |
| `locate.regionIndexMu.insertRegionToCache` | `region_cache.go:1969-2029` | `src/region_cache.rs` `RegionCacheMap::insert_region` | L2 | Monotonic epoch check across ID & intersecting ranges; snapshots `StoreTrack` epochs |
| `locate.regionIndexMu.removeVersionFromCache` | `region_cache.go:1957-1962` | `src/region_cache.rs` `RegionCacheMap::remove_region_entry` | L2 | Guards `id_to_ver_id` & `key_to_ver_id` ownership |
| `locate.RegionCache.InvalidateCachedRegion` | `region_cache.go:1910-1921` | `src/region_cache.rs` `RegionCacheMap::invalidate_region`, `RegionCache::invalidate_region_cache` | L2 | Counts `InvalidateRegionFromCache` |
| `locate.RegionCache.UpdateLeader` | `region_cache.go:1924-1953` | `src/region_cache.rs` `RegionCache::update_leader` | L2 | Updates cached leader under write lock and tracks new leader store |
| `locate.RegionCache.OnRegionEpochNotMatch` | `region_cache.go:2636-2694` | `src/region_cache.rs`, `src/pd/client.rs` `on_region_epoch_not_match*` | L2 | Uses `leader_hint_store_id`; codec range validation |
| `locate.Region.switchWorkLeaderToPeer` | `region_cache.go:3039-3063` | `src/region_cache.rs` `select_initial_leader_peer` | L2 | Skips witness/learner; prefers `leader_hint_store_id` |
| `locate.isLeaderCandidate` / `maxReplicaAttemptTime` | `replica_selector.go:233-248`, `region_request.go:620-628,709-713` | `src/request/replica.rs` `ReplicaSelector::on_stale_command`, `record_attempt_duration` | L2 | `MAX_REPLICA_ATTEMPT = 10` and `MAX_REPLICA_ATTEMPT_TIME = 50 s` wired across `plan.rs`, `copr_sender.rs`, `scanner.rs`; omits `isEpochStale()` (`#70`) and tries `Liveness::Unknown` leader after followers |
| `locate.RegionRequestSender.onRegionError` | `region_request.go:1789-2070` | `src/transaction/copr_sender.rs` `handle_cop_region_error`, `src/request/plan.rs` `execute_candidate_round_inner`, `src/transaction/transaction/scanner.rs` `scan_round_inner` | L2 | `StaleCommand` and `DataIsNotReady` retried in place via `ReplicaSelector` with 0 ms backoff across all 3 senders |
| `retry.BoPDRPC` | `config/retry/config.go:125`, `metrics/shortcuts.go:233` | `src/metrics.rs`, `src/backoff.rs` `BackoffType::PdRpc` | L1 | `"pdRPC"`, `500ms..3000ms` `EqualJitter` |
| `pd.client.ScanRegions` | `pd/client/client.go:994-1042` | `src/pd/cluster.rs` `Cluster::scan_regions`, `src/pd/retry.rs` `RetryClient::scan_regions`, `regions_from_scan_response` | L2 | Supports modern `regions` and legacy `region_metas` + `leaders`; `pd_cmd` metric |
| `pd.client.BatchScanRegions` | `pd/client/client.go:1044-1094` | `src/pd/cluster.rs` `Cluster::batch_scan_regions`, `src/pd/retry.rs` `RetryClient::batch_scan_regions`, `regions_from_batch_scan_response` | L2 | Fast-fails without reconnect/sleep on `codes.Unimplemented`; `pd_cmd` metric |
| `locate.CodecPDClient.{ScanRegions,BatchScanRegions}` | `pd_codec.go:127-166` | `src/pd/client.rs` `PdRpcClient::{scan_regions, batch_scan_regions}` | L2 | Falls back per call to `scan_regions` on `Unimplemented` |
| `apicodec.{EncodeRegionKey,EncodeRegionRange}` | `codec_v1.go:154-174` | `src/pd/client.rs` `encode_region_key`, `encode_region_range` | L1 | Encodes non-empty & empty start keys; preserves empty `+inf` end key |
| `locate.RegionCache.tryFindRegionByKey` | `region_cache.go:1617-1660` | `src/region_cache.rs` `RegionCache::try_find_cached_region_by_key` | L2 | Enforces `check_entry_ttl` and optional `has_leader` |
| `locate.RegionCache.scanRegionsFromCache` / `SortedRegions.AscendGreaterOrEqual` | `region_cache.go:2222-2261`, `sorted_btree.go:165-177` | `src/region_cache.rs` `RegionCache::scan_regions_from_cache` | L2 | Contiguous TTL-valid scan; breaks on hole/expired/leaderless |
| `locate.RegionCache.scanRegions` | `region_cache.go:2263-2335` | `src/region_cache.rs` `RegionCache::scan_regions` | L2 | Retries PD RPC errors, empty results, gaps, and all-no-leader with `BackoffType::PdRpc` until `bo` exhausts |
| `locate.RegionCache.batchScanRegions` | `region_cache.go:2338-2437` | `src/region_cache.rs` `RegionCache::batch_scan_regions` | L2 | Retries PD RPC errors, empty results, gaps, and all-no-leader with `BackoffType::PdRpc`; falls back on `Unimplemented` |
| `locate.RegionCache.batchScanRegionsFallback` | `region_cache.go:2491-2523` | `src/region_cache.rs` `RegionCache::batch_scan_regions_fallback` | L2 | Logs `warn!`, trims/skips covered sub-ranges, and decrements `limit` |
| `locate.regionsHaveGapInRanges` | `region_cache.go:2439-2489` | `src/region_cache.rs` `regions_have_gap_in_ranges` | L1 | Also checks first region covers `ranges[0].start_key` |
| `locate.RegionCache.handleRegionInfos` | `region_cache.go:2525-2561` | `src/region_cache.rs` `handle_region_infos` | L2 | Treats `None` or `(id == 0 && store_id == 0)` as leaderless |
| `locate.RegionCache.BatchLoadRegionsWithKeyRange` | `region_cache.go:1850-1874` | `src/region_cache.rs` `RegionCache::batch_load_regions_with_key_range` | L2 | Single write-lock batch insert (`insert_regions_batch`) |
| `locate.RegionCache.BatchLoadRegionsWithKeyRanges` | `region_cache.go:1876-1899` | `src/region_cache.rs` `RegionCache::batch_load_regions_with_key_ranges` | L2 | Batch load + single write-lock batch insert |
| `locate.RegionCache.LoadRegionsInKeyRange` | `region_cache.go:1827-1848` | `src/region_cache.rs` `RegionCache::load_regions_in_key_range` | L2 | Paginates in `128`-region batches with non-advancing cursor guard |
| `locate.RegionCache.BatchLoadRegionsFromKey` | `region_cache.go:1901-1907` | `src/region_cache.rs` `RegionCache::batch_load_regions_from_key` | L1 | Returns last loaded region's `end_key` |
| `locate.RegionCache.BatchLocateKeyRanges` | `region_cache.go:1336-1421` | `src/region_cache.rs`, `src/pd/client.rs`, `src/transaction/copr_sender.rs` `locate_key_ranges` | L2 | Zero-RPC cache fast path, `MAX_RANGES_PER_BATCH = 2048` chunking, default `DEFAULT_REGION_BACKOFF` when unparameterized |
| `locate.{newBatchLocateRegionMerger,batchLocateRangesMerger}` | `region_cache.go:1423-1493` | `src/region_cache.rs` `BatchLocateRangesMerger` | L2 | Preserves cached empty `+inf` tail (`!cached_end.is_empty()` guard) |
| `locate.rangesAfterKey` | `region_cache.go:1498-1522` | `src/region_cache.rs` `ranges_after_key` | L1 | Advances/slices uncovered sub-ranges past `split_key` |
| `locate.RegionCache.LocateKeyRange` | `region_cache.go:1266-1304` | `src/pd/client.rs` `PdClient::regions_for_range`, `locate_regions_in_range_batch` | L2 | Lazy 128-region batched streaming with `DEFAULT_REGION_BACKOFF` recovery |
| `locate.Region` | `region_cache.go:404-439` | `src/region.rs` `RegionWithLeader` | L2 | Shares immutable `Arc<metapb::Region>` across hits and leader updates |
| `locate.newRegion` / `isSamePeer` | `region_cache.go:392-428, 3176-3178` | `src/pd/retry.rs` `build_region_with_leader`, `is_same_peer`; `src/region_cache.rs` `CachedRegion::new` | L2 | Filters PD-reported `down_peers` from `region.peers` when healthy peers remain and seeds `NEED_EXPIRE_AFTER_TTL` |
| `locate.Region.{Contains,ContainsByEnd,StartKey,EndKey}` | `region_cache.go:494-525` | `src/region.rs` `contains_bytes`, `contains_by_end_bytes`, `start_key_bytes`, `end_key_bytes` | L1 | Zero-allocation slice comparisons on cached bounds |
| `locate.CodecPDClient` | `pd_codec.go:52-204` | `src/pd/client.rs` `CodecRetryClient`, `decode_region_with_codec` | L2 | Encodes PD queries and decodes PD regions in place before `RegionCache` |
| `locate.RegionCache.OnBucketVersionNotMatch` | `region_cache.go:2614-2632` | `src/region_cache.rs` `RegionCache::on_bucket_version_not_match`; `src/request/plan.rs` `handle_region_error` | L2 | See Section 11 |
| `locate.RegionCache.UpdateBucketsIfNeeded` | `region_cache.go:2769-2799` | `src/region_cache.rs` `RegionCache::update_buckets_if_needed`; `src/transaction/copr_sender.rs` `CopSender::update_buckets_if_needed` | L2 | Tokio task instead of goroutine |
| `locate.KeyLocation.{Buckets,GetBucketVersion}` | `region_cache.go:1165,1179-1186` | `src/transaction/copr_sender.rs` `RegionLocation::buckets`; `src/region.rs` `RegionWithLeader::{buckets,bucket_version}` | L1 | |
| `apicodec.codecV1.DecodeBucketKeys`, `codecV2.DecodeBucketKeys` | `codec_v1.go:219-229`, `codec_v2.go:988-1015` | `src/pd/client.rs` `decode_bucket_keys_in_place`; `src/request/keyspace.rs` `decode_bucket_keys` | L2 | |

---

## 11. Region Buckets

### 11.1 `client-go` behavior

- `regionStore.buckets` (`internal/locate/region_cache.go:266-268`) holds PD's `metapb.Buckets`; `newRegion` keeps `router.Region.Buckets` (`:369`). `loadRegion` and `loadRegionByID` always ask PD for buckets (`opt.WithBuckets()`, `:2134`, `:2196`); `batchScanRegions` asks only with `WithNeedBuckets()` (`:2358-2360`), which TiDB's coprocessor passes when it splits by bucket (TiDB `store/copr/region_cache.go:185-187`). `scanRegions` never asks (`:2263-2335`).
- `CodecPDClient.decodeRegionKeyInPlace` decodes bucket keys with the region bounds (`pd_codec.go:193-204`, `codecV1.DecodeBucketKeys` / `codecV2.DecodeBucketKeys`).
- Every `KeyLocation` carries the cached region's buckets (`Buckets: r.getStore().buckets`), whether the region came from the cache or was just loaded (read after `insertRegionToCache`).
- `insertRegionToCache` keeps the first intersected region's buckets when the new region has none or older ones (`:2011-2014`). `OnRegionEpochNotMatch` gives every new region the old region's buckets (`:2652-2667`).
- `OnBucketVersionNotMatch` (`:2614-2632`) replaces the cached buckets with TiKV's `{version, keys}` when newer; `onRegionError` calls it and returns the error to the caller without retrying (`region_request.go:1929-1939`). The codecs do not decode these keys (`codecV1.decodeRegionError`, `codec_v1.go:181-201`).
- `UpdateBucketsIfNeeded` (`:2769-2799`): when TiDB sees a `latest_buckets_version` newer than the task's (`store/copr/coprocessor.go:1545-1547`) and newer than the cached one, a goroutine reloads the region by ID (20 s backoff budget, no singleflight) and inserts it; failures are logged (`"failed to update buckets"`).
- TiDB sets `kvrpcpb.Context.buckets_version` itself; client-go never sets it.

### 11.2 `client-rust` implementation

- `RegionWithLeader::buckets: Option<Arc<metapb::Buckets>>`, `with_buckets`, `bucket_version` (`src/region.rs`). `build_region_with_leader` callers attach `GetRegionResponse.buckets` / `pdpb.Region.buckets` (`src/pd/retry.rs`); `Cluster::{get_region, get_prev_region, get_region_by_id}` set `need_buckets = true` (`src/pd/cluster.rs`); `decode_region_with_codec` decodes bucket keys (`src/pd/client.rs`).
- `RegionCacheMap::insert_region` inherits buckets from the intersecting region with the smallest start key at or after the new start key, skips the same-epoch TTL-refresh shortcut when the incoming buckets are newer, and returns the buckets the region was cached with; `insert_regions_batch` writes them back so batch-located regions carry them. `on_region_epoch_not_match` passes the old buckets to the new regions.
- `PdClient::{batch_locate_key_ranges_with_options, on_bucket_version_not_match, update_buckets_if_needed}` (defaults: ignore buckets / no-op, for clients without a region cache); `PdRpcClient` forwards to `RegionCache`. `handle_region_error` handles `bucket_version_not_match` (both `CopSender` and plan paths), returning `Ok(false)`.
- `CopSender::locate_key_ranges_with_options(bo, ranges, need_buckets)` returns `RegionLocation { buckets, .. }`; `CopSender::update_buckets_if_needed`. `Context.buckets_version` set by the caller is sent unchanged (`set_target` touches only routing fields).

### 11.3 Known differences

1. **Background task**: the bucket reload runs on the current Tokio runtime; outside a runtime it is skipped (client-go always has goroutines).
2. **API v2 keyspace**: region bounds are decoded from the keyspace at `CopSender::locate_key_ranges_with_options`, so bucket keys are decoded there too (`decode_bucket_keys`), including keys stored from a `BucketVersionNotMatch` error, which client-go keeps raw. TiDB does not use keyspaces with this client; not observable there.
3. **Inheritance source**: `RegionCacheMap::insert_region` also removes intersecting regions that start before the new start key; only those at or after it are candidates for inheritance, matching client-go's `AscendGreaterOrEqual` walk.

## 12. Stale Read (opt-in)

### 12.1 `client-go` behavior

- `KVSnapshot.SetIsStalenessReadOnly(true)` makes `Get` and `BatchGet` call `req.EnableStaleWithMixedReplicaRead()` (`StaleRead = true`, `ReplicaReadType = Mixed`, `ReplicaRead = false`; `tikvrpc/tikvrpc.go:335-339`, `txnsnapshot/snapshot.go:627, :821`). The `Scanner` never does (`txnsnapshot/scan.go:245`). TiDB's coprocessor does the same per request, or `DisableStaleReadMeetLock()` (`StaleRead = false`, `ReplicaReadType = Leader`) once a task met a lock (`store/copr/coprocessor.go:1375-1379`).
- `replicaSelector` with `isStaleRead` (`internal/locate/replica_selector.go:167-213`): attempt 1 is the `Mixed` scorer over every TiKV peer but witnesses, learners included, sent as a stale read, except to a non-leader whose store does not match the labels (a replica read); attempt 2 is the leader as a leader read if it was not tried yet and is a leader candidate; later attempts are the `Mixed` scorer as replica reads. `DataIsNotReady` marks the replica (`maxAttempt = 2` for a non-leader) and retries at once with no backoff (`region_request.go:2056-2070`).
- After a lock, `Get` sends the rest of the read with `DisableStaleReadMeetLock()` (`snapshot.go:893-897`) and a `BatchGet` region rebuilds its request without stale (`:679-682`), so both read from the leader (with the default `Leader` policy).
- Metrics: `stale_read` label on the RPC families; `stale_read_counter{result=hit|miss}` per `SendReqCtx` still marked stale at the end (`region_request.go:1415-1421`); `stale_read_req_counter` / `stale_read_bytes` per RPC (`internal/client/metrics_collector.go`).

### 12.2 `client-rust` implementation

- `TransactionOptions::stale_read(bool)` (read-only transactions only; a writing transaction ignores it), `Snapshot::{set_stale_read, is_stale_read}`; `PlanBuilder::stale_read(bool, per_region)`; `CopSender::send_with_stale_read(.., CopStaleRead)` with `CopStaleRead::{Off, StaleWithMixed, MeetLockFallback}`. All default off; off, every request is built and routed as before.
- Coprocessor requests, point gets and batch gets keep client-go's request state in `RequestState` (`src/request/region_request.rs`): shared by a whole `Get`, new for each `BatchGet` region request, and `disable_stale_read_meet_lock` after a lock (`src/transaction/snapshot_read.rs`). The next three items describe the older code, which no stale read uses any more; it goes away with it.
- `ReplicaSelector::new_with_stale_read` / `next_stale` (`src/request/replica.rs`); `SelectedReplica::stale_read` is set on the request after `set_target` (`Request::set_stale_read`) and before `patch_request_source`. A stale attempt to a non-leader never updates the cached leader (`onSendSuccess`'s `!req.StaleRead`).
- `Dispatch::stale_read` (`StaleRead`) is client-go's `req` for the read: shared by a whole `Get` (client-go reuses one `req` across `SendReqCtx` calls, `snapshot.go:832-860`) and fresh per `BatchGet` region request (rebuilt with `EnableStaleWithMixedReplicaRead` per `batchGetSingleRegion`, `:610-627`). Its phase (`Plan::stale_read_phase`) picks the next selector: `Active` → stale selector; `Cleared` (a stale selector sent a non-stale attempt, which clears `req.StaleRead`) → `Mixed` selector over all peers without stale attempts (`StaleSelect::Cleared`); `MetLock` → the plain selector, with the `Leader` policy for a `Get`.
- After a lock, `ResolveLock` calls `Plan::disable_stale_read_meet_lock`, which sets `MetLock` and moves the lock retry to the leader (a `Get` also switches its policy to `Leader`, as `DisableStaleReadMeetLock`). The round loop then replaces the region's stale selector with the plain one client-go's next `SendReqCtx` builds (`ReplicaSelector::leave_stale_after_lock`, the retried peer counted as attempted), so later region errors in that round are handled without stale or `Mixed` attempts.
- `CopSender` builds the selector from the caller's `CopStaleRead` on each call, as TiDB builds a new `req` per cop task attempt (`store/copr/coprocessor.go:1375-1379`): a re-split task is stale again unless it met a lock. Its in-call rebuild after `ServerIsBusy` with a new leader (`ReplicaSelector::rebuild_for_region`) keeps the stale-read progress, as client-go keeps one selector per `SendReqCtx` (`internal/locate/region_request.go:833-838`).
- Metrics: `stale_read_counter` from `ReplicaSelector`'s drop; `stale_read_req_counter` / `stale_read_bytes` at dispatch from the encoded sizes.
- Verified by 8 `stale_read_sequence` vectors in `replica_selector.jsonl` (generated with `SendReqCtx` from client-go) and the unit tests in `replica.rs`, `transaction.rs` and `copr_sender.rs`.

### 12.3 Known differences

1. **Access location**: the fork does not resolve `req.AccessLocation` (zone label vs. the client's zone), so `stale_read_req_counter` / `stale_read_bytes` count all traffic as `local`, as client-go does for `AccessUnknown`.
