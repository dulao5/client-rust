# Locate / Region Cache Parity Spec

Baseline reference: `client-go` commit `c3b50791b9fb` (as pinned by TiDB v8.5.8).

This document records the behavior of `client-go` (`internal/locate/`), the corresponding `client-rust` implementation, and any known differences for the region-cache and region-error features covered in PRs A1/A2 (`#42` + `#43` follow-up).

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
2. **`needExpireAfterTTL` / `DownPeers` / store liveness freeze**: `client-go` sets `needExpireAfterTTL` when `DownPeers` are present or a backing store has stale epoch / non-reachable liveness (`region_cache.go:426-428, 2877-2886`) so those regions expire after 600s even while active. `RegionWithLeader` in `client-rust` does not track `DownPeers` or store epochs yet (store 10s background refresh is deferred to A4).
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
2. **GC-phase sync flags (`needDelayedReload*`, `needExpireAfterTTL`)**: `client-go` also updates `needDelayedReloadPending` -> `needDelayedReloadReady` and store-epoch `needExpireAfterTTL` in `gcRoundFunc` (`region_cache.go:2866-2886`); omitted in `client-rust` alongside A4 store tracking.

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

## 5. Traceability Matrix (A1 + A2 Touched Functions)

| `client-go` (`c3b50791b9fb`) | Go location | `client-rust` location | Fidelity | Notes |
|---|---|---|---|---|
| `locate.NewRegionCache` | `region_cache.go:718-788` | `src/region_cache.rs` `RegionCache::with_config` | L2 | Starts background GC when Tokio runtime is active |
| `locate.nextTTL` | `region_cache.go:159-165` | `src/region_cache.rs` `RegionCacheCore::next_ttl_ms` | L1 | Monotonic ms vs Unix secs |
| `locate.Region.isCacheTTLExpired` | `region_cache.go:448-450` | `src/region_cache.rs` `CachedRegion::is_ttl_expired` | L1 | `now_ms > ttl_ms` |
| `locate.Region.checkRegionCacheTTL` | `region_cache.go:453-478` | `src/region_cache.rs` `RegionCacheCore::check_entry_ttl` | L2 | Without `needExpireAfterTTL` / failpoint |
| `locate.RegionCache.gcRoundFunc` | `region_cache.go:2814-2889` | `src/region_cache.rs` `RegionCacheCore::gc_round`, `run_gc_loop`, `evict_expired_region` | L2 | Re-checks expiry under write lock; no A4 store check |
| `locate.RegionCache.Close` | `region_cache.go:811-813` | `src/region_cache.rs` `RegionCache::shutdown`, `Drop` | L2 | `watch` shutdown + `Weak` ref |
| `locate.RegionCache.searchCachedRegionByKey` | `region_cache.go:1561-1615,2032-2040` | `src/region_cache.rs` `RegionCache::get_region_by_key` | L2 | Uses `check_entry_ttl` |
| `locate.RegionCache.LocateEndKey` | `region_cache.go:1548-1567,2032-2040` | `src/region_cache.rs` `RegionCache::get_region_by_end_key`, `read_through_region_by_end_key` | L2 | Checks TTL; `Key::EMPTY` walks monotonically |
| `locate.RegionCache.GetCachedRegionWithRLock` | `region_cache.go:916-919,2549-2554` | `src/region_cache.rs` `RegionCache::get_cached_region_by_ver_id` | L2 | Enforces `check_entry_ttl` like `isValid` |
| `locate.RegionCache.LocateRegionByID` | `region_cache.go:1738-1780,2043-2058` | `src/region_cache.rs` `RegionCache::get_region_by_id` | L2 | `check_entry_ttl` + `on_my_way_id` singleflight |
| `locate.regionIndexMu.insertRegionToCache` | `region_cache.go:1969-2029` | `src/region_cache.rs` `RegionCacheMap::insert_region` | L2 | Monotonic epoch check across ID & intersecting ranges |
| `locate.regionIndexMu.removeVersionFromCache` | `region_cache.go:1957-1962` | `src/region_cache.rs` `RegionCacheMap::remove_region_entry` | L2 | Guards `id_to_ver_id` & `key_to_ver_id` ownership |
| `locate.RegionCache.InvalidateCachedRegion` | `region_cache.go:1910-1921` | `src/region_cache.rs` `RegionCacheMap::invalidate_region`, `RegionCache::invalidate_region_cache` | L2 | Counts `InvalidateRegionFromCache` |
| `locate.RegionCache.UpdateLeader` | `region_cache.go:1924-1953` | `src/region_cache.rs` `RegionCache::update_leader` | L2 | Updates cached leader under write lock |
| `locate.RegionCache.OnRegionEpochNotMatch` | `region_cache.go:2636-2694` | `src/region_cache.rs`, `src/pd/client.rs` `on_region_epoch_not_match*` | L2 | Uses `leader_hint_store_id`; codec range validation |
| `locate.Region.switchWorkLeaderToPeer` | `region_cache.go:3039-3063` | `src/region_cache.rs` `select_initial_leader_peer` | L2 | Skips witness/learner; prefers `leader_hint_store_id` |
| `locate.isLeaderCandidate` | `replica_selector.go:233-248` | `src/request/replica.rs` `ReplicaSelector::on_stale_command` | L2 | `MAX_REPLICA_ATTEMPT = 10` in Leader mode |
| `locate.RegionRequestSender.onRegionError` | `region_request.go:1789-2070` | `src/transaction/copr_sender.rs` `handle_cop_region_error`, `src/request/plan.rs` `handle_region_error`, `on_region_epoch_not_match` | L2 | `StaleCommand` retried in place (Cop) / no invalidation (`plan.rs`) |
