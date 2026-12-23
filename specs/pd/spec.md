# PD Client (`pd`) Parity Spec

Baseline reference: `pd/client` commit `85a975a5ca78` and `client-go` commit `c3b50791b9fb` (as pinned by TiDB v8.5.8).

This document records the behavior of Go's `pd/client` (TSO batching, service discovery/reconnect, region & store RPCs) and `client-go`'s `SafeTsCache`, the corresponding `client-rust` implementation (`src/pd/`), and known differences.

> Note: TSO layout (`ComposeTS`/`ExtractPhysical`/`ExtractLogical`), `LowResolutionTs`, `ValidateReadTS`, and `GetStaleTimestamp` are specified in `specs/oracle/spec.md`. Region-cache TTL, GC, `BatchScanRegions` / `ScanRegions`, and 10 s store refresh are specified in `specs/locate/spec.md`.

---

## 1. Connection, Member Discovery & Reconnect (`Cluster` / `RetryClient`)

### 1.1 Go `pd/client` behavior

- `pd/client/servicediscovery/pd_service_discovery.go` (`Init`, `ScheduleCheckMemberChanged`, `updateMember`, `switchLeader`):
  - Connects to configured PD endpoints, queries `GetMembers` to discover cluster ID, current leader client URLs, and member list, and periodically refreshes membership (`checkMembershipCh`, ~1 min interval) to follow leader switches without waiting for an RPC error.
  - On unary RPC errors (`GetRegion`, `GetPrevRegion`, `GetRegionByID`, `ScanRegions`, `BatchScanRegions`, `GetStore`, `GetAllStores`, `UpdateGcSafePoint`), triggers leader rediscovery/reconnect and retries within the caller's context/retry budget.
  - Fast-fails `BatchScanRegions` on `codes.Unimplemented` without reconnecting so callers fall back to `ScanRegions`.

### 1.2 `client-rust` implementation

- `src/pd/cluster.rs` (`Connection`, `Cluster`), `src/pd/retry.rs` (`RetryClient`, `RetryClientTrait`):
  - `RetryClient::connect` / `connect_with_retry` discovers the PD cluster ID and leader via `GetMembers`, establishes a `tonic::transport::Channel` with keepalive and security settings, and spawns a background `run_background_reconnect` loop (`MemberUpdateInterval = 60s` periodic refresh + lossless `watch::Sender<Option<u64>>` wake signal, cleanly stopped on `Drop` via `watch` shutdown signal and `Weak` ref). On periodic refresh or error-triggered probes, `Connection::refresh_members_or_reconnect` queries `GetMembers` on the existing connection first and refreshes the member list in place without rebuilding gRPC channels, resetting the TSO stream, or emitting a `WARN` whenever the leader is unchanged and the TSO oracle is still alive.
  - Unary RPC helpers wrap a single attempt in `retry_core!` / `retry_uncounted!` (recording `pd_client_cmd_handle_cmds_duration_seconds` metrics): on transport/leader error (excluding logical empty-region misses, `Unimplemented`, and store-not-found), they call non-blocking `schedule_reconnect(epoch)` (throttled to at most once per `RECONNECT_INTERVAL_SEC = 1s` after a completed probe, and skipping stale epochs) and return the RPC error immediately so caller `BackoffType::PdRpc` (`BoPDRPC`) loops incur 1x RPC timeout per attempt rather than stacking a synchronous reconnect timeout (`dulao5/tidb-rs#1460`).
  - `RetryClient::batch_scan_regions` short-circuits immediately on `Error::Unimplemented` or `tonic::Code::Unimplemented` without scheduling a reconnect.
  - `RetryClient::update_safepoint` wraps PD `UpdateGCSafePoint`.

---

## 2. Batched TSO Streaming (`TimestampOracle`)

### 2.1 Go `pd/client` behavior

- `pd/client/clients/tso/dispatcher.go` (`tsoDispatcher`, `processRequests`, `processTSOResponses`):
  - Batches concurrent `GetTS` callers into a single bidirectional gRPC `Tso` stream (`TsoRequest { count }` → `TsoResponse { timestamp, count }`), distributing `logical - count + 1 ..= logical` monotonically to waiters.
  - Enforces a per-batch RPC timeout (`option.Timeout`, default `3s`, `opt/option.go:27`) via `deadlineWatcher` so a hung PD leader breaks the stream and triggers reconnect.
  - Logs slow TSO RPCs exceeding `slowDist` (`30ms`, `oracle/oracles/pd.go`).

### 2.2 `client-rust` implementation

- `src/pd/timestamp.rs` (`TimestampOracle`):
  - Drains concurrent TSO waiters in batches up to `MAX_BATCH_SIZE = 64` onto a bidirectional `PdClient::tso` gRPC stream, using an mpsc queue of capacity `MAX_PENDING_COUNT = 65536`, distributing monotonic logical timestamps to each caller's `oneshot::Sender<Timestamp>` and recording `metrics::tso_wait` (`tso_async_wait` / `wait`).
  - Enforces `TSO_BATCH_DEADLINE = 3s` per in-flight batch (`dispatcher.go:324` parity) and reconnects the TSO stream up to `MAX_STREAM_FAILURES = 3` times with exponential backoff (`10ms..1s`) before failing the oracle so `RetryClient` reconnects to a new PD leader.
  - Enforces a `TSO_WAIT_LIMIT = 15s` upper backstop on `get_timestamp` so callers never hang indefinitely even without an external statement deadline.
  - Logs TSO requests exceeding `SLOW_TSO_THRESHOLD = 30ms` and records `pd_client_cmd_handle_cmds_duration_seconds{type="tso"}`.

---

## 3. Store Safe-TS Cache (`SafeTsCache`)

### 3.1 `client-go` behavior

- `tikv/kv.go` (`KVStore.updateSafeTS`, `KVStore.updateGlobalTxnScopeTSFromPD`, `isValidSafeTS`, `GetMinSafeTS`, `storeSafeTs`) and `pd/client/http/interface.go` (`GetMinResolvedTSByStoresIDs`):
  - Periodically (default `2s` interval, `SafeTsUpdateInterval`) attempts PD's cluster-level HTTP `GET /pd/api/v1/min-resolved-ts` first when `txnScope == "global"`. If PD returns `is_real_time == true` and a valid TS (`!= 0 && != u64::MAX`), monotonically updates `minSafeTS["global"]` and returns early without issuing any TiKV `StoreSafeTS` RPCs.
  - Because `tikv/kv.go:850-852` binds the `store="cluster"` metric handles at Go package init time before TiDB calls `InitMetrics("tidb", "tikvclient")`, Go TiDB v8.5.8 never exposes `store="cluster"` series in `tidb_tikvclient_safets_update_counter` or `tidb_tikvclient_min_safets_gap_seconds` when the PD cluster shortcut succeeds.
  - When `txnScope != "global"` or PD's cluster shortcut fails / returns `is_real_time == false` / `0` / `MaxUint64`, queries active stores via PD's per-store `GET /pd/api/v1/min-resolved-ts?scope=id1,id2,...` and falls back to per-store TiKV `StoreSafeTS` gRPCs for any store missing or returning `0`/`MaxUint64`, recording per-store `safets_update_counter` and `min_safets_gap_seconds` and computing `GetMinSafeTS(txnScope)` across matching stores.
  - Supports dynamic interval updates and pausing/resuming background refresh.

### 3.2 `client-rust` implementation

- `src/pd/safe_ts.rs` (`SafeTsCache`), `src/pd/http.rs` (`PdHttpClient::get_min_resolved_ts_by_stores_ids`), wired into `RetryClient` (`src/pd/retry.rs`) and `PdRpcClient` (`src/pd/client.rs`):
  - Implements pure-Rust HTTP/1.1 + rustls (CA-only and mTLS via `SecurityManager`) `GET /pd/api/v1/min-resolved-ts` (cluster-level and `?scope=...` per-store), reusing an open keep-alive TCP/TLS connection and parsed `rustls::ClientConfig` across periodic refreshes while transparently reconnecting (within the remaining per-URL timeout budget) on mid-flight close, error, or PD leader changes (`RetryClient::reconnect` resets the cached connection). Because the parsed `rustls::ClientConfig` is reloaded on connection error or `reset()`, a rotated certificate takes effect once the existing connection fails or resets. Iterates PD leader client URLs first then follower URLs with `no_need_retry` fast-fail on 400/403/404 and `is_real_time == false` rejection.
  - Mirrors `updateGlobalTxnScopeTSFromPD` early return when `txn_scope == "global"` (default) and PD returns a valid cluster TS, skipping `store_fetcher`, `StoreSafeTS` gRPCs, and `tidb_tikvclient_safets_*` metric emissions for Go TiDB v8.5.8 `/metrics` parity (`dulao5/tidb-rs#1098`).
  - Falls back to per-store PD HTTP lookup and per-store TiKV `StoreSafeTS` gRPCs on PD error / `is_real_time == false` / `0` / `u64::MAX` or non-global `txn_scope`, tracking per-store `safe_ts`, global/scoped `get_min_safe_ts(txn_scope)`, `safe_ts_for_store(store_id)`, configurable `txn_scope` (`set_txn_scope`), `update_interval` (`set_update_interval`), pause/resume (`set_refresh_enabled`), runtime relocation (`set_runtime`), and on-demand `update_safe_ts()`.
  - Uses `Weak` references and a stop watch channel so background refresh terminates cleanly on client drop without reference cycles.
  - Covered by HTTP/HTTPS/mTLS keep-alive, unit, failpoint, and mock PD+TiKV end-to-end tests (`src/pd/http.rs`, `src/pd/safe_ts.rs`, `src/transaction/client.rs`); `SafeTsCache` itself also has live-cluster tests in `tests/integration_tests.rs`.

---

## 4. `PdClient` Facade & Codec Wrapper (`PdRpcClient`, `CodecRetryClient`)

- `src/pd/client.rs`:
  - `CodecRetryClient<C>` wraps `RetryClient` beneath `RegionCache`, encoding outgoing PD query keys/ranges (`encode_region_key`, `encode_region_range`) and decoding incoming `RegionWithLeader` bounds once at cache insertion (`decode_region_with_codec`) when `enable_codec = true`.
  - `PdRpcClient` owns `Arc<RetryClient>`, `RegionCache`, `KvClient` pool (`kv_client_cache`), `StoreLiveness`, `LowResolutionTs`, and `SafeTsCache`, exposing `PdClient` for transactional, raw, and coprocessor layers.

---

## 5. Known Differences

1. **TSO wait backstop (`TSO_WAIT_LIMIT = 15s`)**: Go `pd/client` bounds total `GetTS` wait by the caller's `context.Context` deadline; `client-rust` additionally applies a 15 s wall-clock backstop (`> 4 × 3s` stream retries) because Rust `PdClient::get_timestamp(&self)` does not take a `Context` parameter.
2. **TSO batch sizing (`MAX_BATCH_SIZE = 64`)**: `client-rust` caps each `TsoRequest` batch at 64 waiters and does not implement `pd/client`'s adaptive batch-wait timer (`MaxTSOBatchWaitInterval`).
3. **PD microservice / independent TSO service discovery**: `client-rust` connects to monolithic PD leader endpoints (`GetMembers`); PD microservice split (dedicated TSO / Scheduling keyspace-group service discovery) is not ported.
4. **Follower-handle region reads from PD**: `client-rust` routes region queries to the PD leader (`allow_follower_handle` is not set).

### 5.1 Group 4 Closed-Set Parity Audit (`dulao5/tidb-rs#598`, all 106 TiDB-called `pd-client` functions)

Line-by-line audit of all **106** TiDB-called functions across all 10 `pd/client` packages (`21 mapped` [`1 L1 / 14 L2 / 6 L3`], `77 gap` [`0 P0 / 24 P1 / 53 P2`], `8 X`; **21.4% overall**, **51.7%** on core gRPC `pd-client/.`) is tracked in `dulao5/tidb-rs-tracker` `data/clientgo_funcs.tsv` (**0 P0 gaps**).

- **Resolved & open P1 issues**:
  - **`#87` (P1, resolved — PD gRPC client bugs & diffs)**:
    - `Connection::connect` (`src/pd/cluster.rs`) applies `Config::grpc_max_decoding_message_size` (default `usize::MAX`) to both `PdClient` and `KeyspaceClient`.
    - `TimestampOracle::new` (`src/pd/timestamp.rs`) allocates `mpsc::channel(MAX_PENDING_COUNT)` (`65536`) and records `metrics::tso_wait` (`PdCmd::TsoAsyncWait` / `PdCmd::Wait`) per completed TSO wait.
    - `PdMessage::send` (`src/pd/cluster.rs`) classifies PD `header.error` as `Error::PdClientError` (retried by `Error::is_pd_rpc_error()` / `BoPDRPC`, while store-not-found fast-fails without retrying).
    - `RetryClient::get_store` maps `NodeState::Removed` to `Ok(None)` (`handle_store_response`) and `RegionCache` / `SafeTsCache` treat `NodeState::Removed` as tombstone; `RetryClient::update_safepoint` / `PdClient::update_safepoint` / `TransactionClient::update_gc_safepoint` return `Result<u64>` (`new_safe_point`, preserving `TransactionClient::gc -> Result<bool>`).
  - **`#88` (P1, availability — PD Region-Meta Circuit Breaker)**: `circuitbreaker.{NewCircuitBreaker, CircuitBreaker.ChangeSettings, FromContext, WithCircuitBreaker}` are absent (blocks PD overload fast-fail and `tidb-rs` `ChangePDMetadataCircuitBreakerErrorRateThresholdRatio` hook).
  - **`#89` (P1, availability/correctness — `pd/client/http` client, 13 P1 funcs)**: `client-rust` implements `1 / 48` `pd/client/http` functions (`GetMinResolvedTSByStoresIDs` in `src/pd/http.rs` via pure-Rust `hyper` + `rustls`, wired into `SafeTsCache` for `dulao5/tidb-rs#1098`; `reqwest` in `Cargo.toml` remains dev-only):
    - Bootstrap, TLS & lifecycle (4 P1, 4 P2): `NewClientWithServiceDiscovery`, `NewClient`, `WithTLSConfig`, `Close`.
    - HTTP Region inspection & dedup (6 P1): `GetRegionByID`, `GetRegionByKey`, `GetRegions`, `GetRegionsByKeyRange`, `GetRegionsByStoreID`, `RegionsInfo.Merge` (`TIKV_REGION_STATUS`, `TIKV_REGION_PEERS`, `SHOW TABLE ... REGIONS`, `ADD INDEX`).
    - Store & region-status stats (3 P1): `GetStores`, `GetStore`, `GetRegionStatusByKeyRange` (`TIKV_STORE_STATUS`, `TABLE_STORAGE_STATS`, `ANALYZE`, `ADD INDEX` / `IMPORT INTO` disk check).
    - Remaining 32 P2 + 2 X HTTP functions cover placement rules/groups & region labels (14 funcs: 12 P2, 2 X) and schedulers/affinity/diagnostics (16 P2); `GetMinResolvedTSByStoresIDs` is now implemented in `src/pd/http.rs`.
- **Cross-referenced existing P1 issues**:
  - **`#80`**: `client.GetExternalTimestamp`, `client.SetExternalTimestamp`.
  - **`#83`**: `resource_group/controller` (`NewResourceGroupController`, `Start`, `OnRequestWait`, `OnResponseWait`, `IsBackgroundRequest`).
- **Additional `L2`/`L3` & `P2` notes**: `Config::default().timeout` is `2 s` (vs Go `3 s`; `tidb-rs` overrides via `pd_server_timeout`); `PdRpcClient` relies on RAII `Drop` rather than explicit `Close()`; `GetOperator` (`Cluster::get_operator`, `RetryClient::get_operator`, `DiagClient::get_operator`, and `DiagClient::check_region_in_scattering`) and `DiagClient::load_regions_in_key_range` are implemented on `DiagClient`; `DiagHttpClient` (`src/pd/diag_http.rs`, backing `DiagClient::http_get_node` and `DiagClient::pd_http_get`) formats transport dial (resolved IP), DNS (cgo-resolver wording without pure-Go's ` on <ns>:53` suffix), TLS EOF, header/body timeouts, EOF, and socket I/O errors using Go `net/http` / `net.OpError` / `syscall.Errno` wording (`dulao5/tidb-rs#1491`; non-I/O rustls certificate/alert errors keep rustls wording); `GetServiceDiscovery`, `UpdateOption`, `StoreGlobalConfig`, `UpdateServiceGCSafePoint`, `ScatterRegions`, `WithForwardingOption`, and ResourceManager write CRUD (`Get`/`Add`/`Modify`/`DeleteResourceGroup`) remain tracked as `P2` gaps.

### 5.2 Group 6 Closed-Set Audit (`dulao5/tidb-rs#598`, `internal/apicodec` + `tikv` SafeTS/SafePoint)

Line-by-line audit of `internal/apicodec` (**64** functions: `40 mapped` [`3 L1 / 23 L2 / 14 L3`], `20 gap` [`4 P0 / 9 P1 / 7 P2`], `4 X`; **66.7% parity**) and `tikv` SafeTS / SafePoint (`KVStore.{updateSafeTS, CheckVisibility, runSafePointChecker}`, `tikv/safepoint.go`):

- **`#100` (P0, availability — `CopSender` API v2 keyspace support, resolved)**: `CopSender::new` (`src/transaction/copr_sender.rs`) now accepts all `Keyspace` variants (`Disable`, `Enable { keyspace_id }`, `ApiV2NoPrefix`); `src/request/keyspace.rs` implements `encode_cop_range` / `decode_cop_range` / `encode_cop_ranges` / `encode_store_batch_tasks` / `decode_lock_info_checked` / `decode_region_error_checked` with cross-keyspace clamping and out-of-bound rejection; `CopSender::locate_key_ranges` encodes logical query ranges and decodes physical `RegionLocation` bounds; `CopSender::send_with_options` populates `Context.api_version` + `Context.keyspace_id`, encodes outgoing `ranges`/`tasks` once, keeps internal `RegionCache` updates on physical bounds, and decodes incoming `region_error`/`locked`/`range` at the return boundary; `CopSender::resolve_lock` re-encodes expanded `LockInfo`s before calling `resolve_locks_for_read`.
- **`#101` (P1, correctness — API v2 error-path prefix decoding & `TruncateKeyspace` validation)**: `Error::KeyError` / `MultipleKeyErrors`, `Error::ResolveLockError(locks)`, and `RegionError::KeyNotInRegion` keep raw 4-byte keyspace prefixes (`decodeKeyError`/`decodeKeyErrors`/`decodeLockInfos`/`decodeRegionError`); `pretruncate_bytes::<4>` (`src/request/keyspace.rs:297`) panics via `assert!(vec.len() >= 4)` without `checkV2Key` mode/keyspace checks or `DecodeRange` cross-keyspace clamping.
- **`#102` (P1, correctness — `StoreSafeTsRequest` keyspace scoping & `Context.keyspace_id`)**: `SafeTsCache::update_safe_ts` (`src/pd/safe_ts.rs:275`) sends empty `KeyRange` (all keyspaces on store) instead of `[prefix, endKey)` (`codecV2.encodeKeyRange`), `StoreSafeTsRequest::set_api_version` is a no-op, and wire requests leave `Context.keyspace_id = 0` (`setAPICtx`).
- **`#104` (P1, correctness — client-side GC SafePoint visibility guard)**: Standalone `client-rust` omits `EtcdSafePointKV`, `runSafePointChecker`, `UpdateSPCache`, and `CheckVisibility` (`99s` cache-staleness `ErrPDServerTimeout` / `startTS < safePoint` `ErrGCTooEarly`); currently mitigated externally in `tidb-rs` via `crates/store/src/driver/safepoint.rs`.
- **Cross-referenced existing issues**: `#73` (`BuildKeyspaceName`, `keyspace_id <= 0xFFFFFF`, `DecodeBucketKeys`, `SafeTsCache` `GetAllStores`), `#85` (`SplitRegion` / `decodeRegions`), `#89` (`pdHttpClient` `GetMinResolvedTSByStoresIDs`).
- **Additional `L2`/`L3` diffs**: `SafeTsCache` background refresh is opt-in (off by default), excludes `TiFlash`/`TiFlashCompute`, connects via `store.address` (not `peer_address`), replaces `min_safe_ts` atomically post-`join_all` (evicting vanished stores), normalizes `""` to `"global"`, and logs `StoreSafeTsRequest` metrics with `store_id = 0`. `decode_bytes_in_place` returns `Ok(())` on empty `[]` (Go errors); `mvcc_get_by_key_with_pd` applies 4-byte prefix without memcomparable encoding; `BoundRange::encode_keyspace` treats `..=vec![]` as `endKey`.

---

## 6. Traceability Matrix

| Go Symbol (`pd/client` `85a975a5ca78` / `client-go` `c3b50791b9fb`) | Go Location | `client-rust` Location | Fidelity | Notes |
|---|---|---|---|---|
| `servicediscovery.pdServiceDiscovery.Init` | `pd/client/servicediscovery/pd_service_discovery.go` | `src/pd/retry.rs` `RetryClient::connect`, `connect_with_retry` | L2 | `GetMembers` bootstrap + retry |
| `servicediscovery.pdServiceDiscovery.ScheduleCheckMemberChanged` | `pd/client/servicediscovery/pd_service_discovery.go` | `src/pd/retry.rs` `RetryClient::schedule_reconnect`, `run_background_reconnect` | L2 | Non-blocking 1-slot signal channel to background `updateMemberLoop` (`60s` periodic refresh + epoch-guarded immediate probe on RPC failure) |
| `tso.tsoDispatcher` (`processRequests`, `deadlineWatcher`) | `pd/client/clients/tso/dispatcher.go:324` | `src/pd/timestamp.rs` `TimestampOracle` | L2 | Batched `Tso` stream, `3s` batch deadline, `15s` wait backstop |
| `pd.client.ScanRegions` / `BatchScanRegions` | `pd/client/client.go:994-1094` | `src/pd/cluster.rs`, `src/pd/retry.rs` `scan_regions`, `batch_scan_regions` | L2 | Fast-fail on `Unimplemented`; modern & legacy response decoding |
| `pd.handleRegionsResponse` / `handleBatchRegionsResponse` | `pd/client/client.go` | `src/pd/retry.rs` `regions_from_scan_response`, `regions_from_batch_scan_response` | L2 | Normalizes zeroed `Peer { id: 0, store_id: 0 }` leaders to `None` |
| `tikv.KVStore.updateSafeTS` / `updateGlobalTxnScopeTSFromPD` / `isValidSafeTS` / `GetMinSafeTS` | `tikv/kv.go:621-888` | `src/pd/safe_ts.rs` `SafeTsCache` | L2 | PD cluster-level `min-resolved-ts` early return + per-store PD HTTP / TiKV `StoreSafeTS` fallback |
| `http.client.GetMinResolvedTSByStoresIDs` / `noNeedRetry` | `pd/client/http/interface.go:1009-1040`, `http/client.go:183-187` | `src/pd/http.rs`, `src/pd/retry.rs` | L2 | Pure-Rust HTTP/1.1 + rustls (CA/mTLS) client over leader-first PD member URLs |
| `pd.client.GetOperator` / `tikv.KVStore.CheckRegionInScattering` | `pd/client/client.go:1345-1364`, `tikv/split_region.go:320-338` | `src/pd/cluster.rs`, `src/pd/retry.rs`, `src/transaction/diag.rs` `DiagClient::{get_operator, check_region_in_scattering}` | L2 | Raw `GetOperatorResponse` (preserves `"operator not found"` without erroring) + 20 s `RegionMiss` retry |
| `locate.RegionCache.LoadRegionsInKeyRange` | `internal/locate/region_cache.go:1827-1872` | `src/region_cache.rs`, `src/transaction/diag.rs` `DiagClient::load_regions_in_key_range` | L2 | Preserves full `metapb::Region` (`peers`, epoch) and leader peer with API v2 keyspace encode/decode |
| `locate.CodecPDClient` | `internal/locate/pd_codec.go:52-204` | `src/pd/client.rs` `CodecRetryClient` | L2 | Encodes PD queries and decodes region bounds once on insert |
