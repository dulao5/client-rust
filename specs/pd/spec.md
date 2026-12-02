# PD Client (`pd`) Parity Spec

Baseline reference: `pd/client` commit `85a975a5ca78` and `client-go` commit `c3b50791b9fb` (as pinned by TiDB v8.5.8).

This document records the behavior of Go's `pd/client` (TSO batching, service discovery/reconnect, region & store RPCs) and `client-go`'s `SafeTsCache`, the corresponding `client-rust` implementation (`src/pd/`), and known differences.

> Note: TSO layout (`ComposeTS`/`ExtractPhysical`/`ExtractLogical`), `LowResolutionTs`, `ValidateReadTS`, and `GetStaleTimestamp` are specified in `specs/oracle/spec.md`. Region-cache TTL, GC, `BatchScanRegions` / `ScanRegions`, and 10 s store refresh are specified in `specs/locate/spec.md`.

---

## 1. Connection, Member Discovery & Reconnect (`Cluster` / `RetryClient`)

### 1.1 Go `pd/client` behavior

- `pd/client/servicediscovery/service_discovery.go` (`Init`, `ScheduleCheckMemberChanged`, `updateMember`, `switchLeader`):
  - Connects to configured PD endpoints, queries `GetMembers` to discover cluster ID, current leader client URLs, and member list, and periodically refreshes membership (`checkMembershipCh`, ~1 min interval) to follow leader switches without waiting for an RPC error.
  - On unary RPC errors (`GetRegion`, `GetPrevRegion`, `GetRegionByID`, `ScanRegions`, `BatchScanRegions`, `GetStore`, `GetAllStores`, `UpdateGcSafePoint`), triggers leader rediscovery/reconnect and retries within the caller's context/retry budget.
  - Fast-fails `BatchScanRegions` on `codes.Unimplemented` without reconnecting so callers fall back to `ScanRegions`.

### 1.2 `client-rust` implementation

- `src/pd/cluster.rs` (`Connection`, `Cluster`), `src/pd/retry.rs` (`RetryClient`, `RetryClientTrait`):
  - `RetryClient::connect` / `connect_with_retry` discovers the PD cluster ID and leader via `GetMembers`, establishes a `tonic::transport::Channel` with keepalive and security settings, and spawns a background membership-watcher loop (`ScheduleCheckMemberChanged` equivalent) that detects PD leader changes proactively and triggers `reconnect()`.
  - Unary RPC helpers wrap calls in `retry_call` (with `reconnect` on transport/leader errors and `pd_client_cmd_handle_cmds_duration_seconds` metrics).
  - `RetryClient::batch_scan_regions` short-circuits immediately on `Error::Unimplemented` or `tonic::Code::Unimplemented` without sleeping or reconnecting.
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
  - Uses a bounded mpsc channel (`MAX_PENDING_COUNT = 65536`) drained in batches up to `MAX_BATCH_SIZE = 64` onto a bidirectional `PdClient::tso` gRPC stream, distributing monotonic logical timestamps to each caller's `oneshot::Sender<Timestamp>`.
  - Enforces `TSO_BATCH_DEADLINE = 3s` per in-flight batch (`dispatcher.go:324` parity) and reconnects the TSO stream up to `MAX_STREAM_FAILURES = 3` times with exponential backoff (`10ms..1s`) before failing the oracle so `RetryClient` reconnects to a new PD leader.
  - Enforces a `TSO_WAIT_LIMIT = 15s` upper backstop on `get_timestamp` so callers never hang indefinitely even without an external statement deadline.
  - Logs TSO requests exceeding `SLOW_TSO_THRESHOLD = 30ms` and records `pd_client_cmd_handle_cmds_duration_seconds{type="tso"}`.

---

## 3. Store Safe-TS Cache (`SafeTsCache`)

### 3.1 `client-go` behavior

- `tikv/kv.go` (`KVStore.updateSafeTS`, `GetMinSafeTS`, `storeSafeTs`):
  - Periodically (default `2s` interval, `SafeTsUpdateInterval`) queries every non-tombstone TiKV store via `StoreSafeTS` RPC, updates per-store `safe_ts`, and computes `GetMinSafeTS(txnScope)` as the minimum `safe_ts` across matching stores (returning `0` when unavailable or stale).
  - Supports dynamic interval updates and pausing/resuming background refresh.

### 3.2 `client-rust` implementation

- `src/pd/safe_ts.rs` (`SafeTsCache`), wired into `PdRpcClient` (`src/pd/client.rs`):
  - Tracks per-store `safe_ts` and global/scoped `get_min_safe_ts(txn_scope)`, `safe_ts_for_store(store_id)`, configurable `update_interval` (`set_update_interval`), pause/resume (`set_refresh_enabled`), runtime relocation (`set_runtime`), and on-demand `update_safe_ts()`.
  - Uses `Weak` references and a stop watch channel so background refresh terminates cleanly on client drop without reference cycles.
  - Covered by failpoint and live-cluster tests (`src/pd/safe_ts.rs`, `tests/integration_tests.rs`).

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

---

## 6. Traceability Matrix

| Go Symbol (`pd/client` `85a975a5ca78` / `client-go` `c3b50791b9fb`) | Go Location | `client-rust` Location | Fidelity | Notes |
|---|---|---|---|---|
| `servicediscovery.pdServiceDiscovery.Init` | `pd/client/servicediscovery/service_discovery.go` | `src/pd/retry.rs` `RetryClient::connect`, `connect_with_retry` | L2 | `GetMembers` bootstrap + retry |
| `servicediscovery.pdServiceDiscovery.ScheduleCheckMemberChanged` | `pd/client/servicediscovery/service_discovery.go` | `src/pd/retry.rs` member watcher loop | L2 | Background leader-change detection & reconnect |
| `tso.tsoDispatcher` (`processRequests`, `deadlineWatcher`) | `pd/client/clients/tso/dispatcher.go:324` | `src/pd/timestamp.rs` `TimestampOracle` | L2 | Batched `Tso` stream, `3s` batch deadline, `15s` wait backstop |
| `pd.client.ScanRegions` / `BatchScanRegions` | `pd/client/client.go:994-1094` | `src/pd/cluster.rs`, `src/pd/retry.rs` `scan_regions`, `batch_scan_regions` | L2 | Fast-fail on `Unimplemented`; modern & legacy response decoding |
| `pd.handleRegionsResponse` / `handleBatchRegionsResponse` | `pd/client/client.go` | `src/pd/retry.rs` `regions_from_scan_response`, `regions_from_batch_scan_response` | L2 | Normalizes zeroed `Peer { id: 0, store_id: 0 }` leaders to `None` |
| `tikv.KVStore.updateSafeTS` / `GetMinSafeTS` | `tikv/kv.go` | `src/pd/safe_ts.rs` `SafeTsCache` | L2 | Periodic `StoreSafeTS` refresh + `get_min_safe_ts` |
| `locate.CodecPDClient` | `internal/locate/pd_codec.go:52-204` | `src/pd/client.rs` `CodecRetryClient` | L2 | Encodes PD queries and decodes region bounds once on insert |
