# Transport & Keepalive Parity (`client-go` / `grpc-go` Reference)

Reference: `client-go` commit `c3b50791b9fb` (`internal/client/client.go`, `config/config.go`) and `grpc-go` (`internal/transport/http2_client.go`, `internal/syscall/syscall_linux.go`).

---

## 1. HTTP/2 Keepalive & Linux `TCP_USER_TIMEOUT`

### 1.1 `client-go` / `grpc-go` behavior

- `client-go` (`internal/client/client.go`, `config/config.go`):
  - Configures gRPC client channels with `keepalive.ClientParameters{ Time: 10s, Timeout: 3s, PermitWithoutStream: false }` by default (`grpc-keepalive-time = 10`, `grpc-keepalive-timeout = 3`).
- `grpc-go` (`internal/transport/http2_client.go:261-275`, `internal/syscall/syscall_linux.go:71-89`):
  - Whenever keepalive is enabled (`kp.Time != infinity`), calls `isyscall.SetTCPUserTimeout(conn, kp.Timeout)` on the underlying TCP socket before the TLS handshake.
  - On Linux, `SetTCPUserTimeout` sets `IPPROTO_TCP` / `TCP_USER_TIMEOUT` to `int(timeout / time.Millisecond)` (`3000` ms by default); on non-Linux platforms, it is a no-op.
  - During a blackhole network drop (e.g. `iptables DROP`) with active traffic writing frames to the socket, the Linux kernel aborts the dead TCP socket after `TCP_USER_TIMEOUT` (`3s`) of unacknowledged segments rather than waiting `keepalive_time + keepalive_timeout` (`10s + 3s = 13s`) for an HTTP/2 PING timeout, matching `tidb-rs#620`.

### 1.2 `client-rust` implementation

- **`SecurityManager` (`src/common/security.rs`)**:
  - Defaults `keepalive_time = 10s` (`DEFAULT_GRPC_KEEPALIVE_TIME`) and `keepalive_timeout = 3s` (`DEFAULT_GRPC_KEEPALIVE_TIMEOUT`), with `keep_alive_while_idle` left at `tonic`'s default `false` (`PermitWithoutStream: false`).
  - `SecurityManager::resolved_tcp_user_timeout`: returns `Some(keepalive_timeout.max(1ms))` when both `keepalive_time > 0` and `keepalive_timeout > 0`, and `None` otherwise.
  - On `linux` / `android`, `SecurityManager::connect_endpoint` connects via `Endpoint::connect_with_connector(TcpUserTimeoutConnector::new(...))` whenever `resolved_tcp_user_timeout()` is `Some(_)`. `TcpUserTimeoutConnector` wraps `hyper_util::client::legacy::connect::HttpConnector` (mirroring `tonic::transport::Endpoint::connect` defaults for `enforce_http(false)`, `nodelay(true)`, `tcp_keepalive`, and `connect_timeout`) and applies `socket2::SockRef::from(stream).set_tcp_user_timeout(Some(timeout))` on every opened TCP socket (initial connect and reconnects), while `tonic` still wraps the connector with configured TLS (`CA`-only or `mTLS`) and connect timeout.
  - On non-Linux/non-Android targets (or when keepalive / keepalive timeout is disabled), `SecurityManager::connect_endpoint` calls `Endpoint::connect()` directly (no-op for `TCP_USER_TIMEOUT`).

### 1.3 Known differences

1. **Sub-millisecond non-zero `keepalive_timeout`**: `grpc-go` truncates `int(timeout / time.Millisecond)` (so sub-ms timeouts become `0`, disabling `TCP_USER_TIMEOUT`), whereas `client-rust` clamps non-zero `keepalive_timeout` to at least `1ms` (`keepalive_timeout.max(Duration::from_millis(1))`) while treating `Duration::ZERO` as disabled (`None`).
2. **`keepalive_timeout == 0` with `keepalive_time > 0`**: `grpc-go` substitutes `defaultClientKeepaliveTimeout` (`20s`) before setting `TCP_USER_TIMEOUT`, whereas `client-rust` leaves both `hyper`'s keepalive timeout default and the OS `TCP_USER_TIMEOUT` default (`0`) untouched when `keepalive_timeout` is explicitly zero.

---

## 2. PD RPC Timeout, Clean Errors & `BoPDRPC` Retry Parity (`tidb-rs#639`)

### 2.1 `client-go` / `pd/client` behavior

- `pd/client` (`opt/option.go:27`, `servicediscovery/pd_service_discovery.go`): bounds every PD RPC (`GetMembers`, `GetRegion`, `GetTS` batch) by `option.Timeout` (`3s` default, configured via TiDB `pd-server-timeout`).
- `client-go` (`tikv/kv.go:404, 474, 504-525`, `txnkv/transaction/2pc.go:1619`): wraps TSO allocation (`GetTimestampWithRetry`) in a `Backoffer` with `TsoMaxBackoff = 15_000 ms` retrying under `BoPDRPC` (`500..3000 ms`, `EqualJitter`), and wraps region loads (`RegionCache.loadRegion` / `loadRegionByID`, `internal/locate/region_cache.go:2137, 2190`) in the caller's `Backoffer` under `BoPDRPC`. Exhaustion returns `tikverr.ErrPDServerTimeout` (mapped by TiDB to MySQL `9001` `"PD server timeout: "` with no source-file paths).

### 2.2 `client-rust` implementation

- **`Connection::connect` timeout, shared channel & concurrent leader probe (`src/pd/cluster.rs`)**:
  - Connects once via `SecurityManager::connect_with_timeout(addr, timeout, |ch| ch)` (sharing `Channel::clone()` between `PdClient` and `KeyspaceClient`) and sets `req.set_timeout(timeout)` on `GetMembersRequest` so a hung (`SIGSTOP`ped) PD fails after `timeout` (`3s`) instead of hanging until keepalive/TCP timeout.
  - `try_connect_leader` probes all known PD member URLs concurrently (`FuturesUnordered`) so a multi-PD outage fails in a single `timeout` (`3s`) rather than multiplying by `members.len() * timeout` (`9s` on 3-PD), and reuses the established connection immediately when the first responding member is already the current leader.
  - Replaces `internal_err!` source-path + raw `Member` struct dumps in `try_connect_leader`, `validate_endpoints`, `connect_cluster_with_retry`, and `TimestampOracle` (`src/pd/timestamp.rs`) with `Error::PdClientError(String)` carrying only endpoint URLs / clean messages.
- **TSO stream-open pending batch deadline (`src/pd/timestamp.rs`)**:
  - `run_tso` races `pd_client.tso(request_stream)` against `wait_for_pending_deadline(&shared)` so a hung (`SIGSTOP`ped) PD that never returns HTTP/2 response headers still hits `TSO_BATCH_DEADLINE` (`3s`) once a batch is in flight (while idle streams with no pending requests wait passively, preserving Go `grpc-go` lazy-header compatibility). After `MAX_STREAM_FAILURES + 1` failures (~12.2s), `run_tso` closes its request channel so subsequent `get_timestamp` retries fall directly into `reconnect` + `BoPDRPC`.
- **Lock-free PD RPC dispatch & coalesced `RetryClient::reconnect` (`src/pd/cluster.rs`, `src/pd/retry.rs`)**:
  - `Cluster` RPC methods take `&self` and clone cheap multiplexed `tonic` handles (`Channel`-backed `PdClient` / `KeyspaceClient` / `TimestampOracle`); `RetryClient` stores `RwLock<Arc<Cluster>>`, clones the `Arc` under a short read lock, and drops the guard before `.await`, so slow or hung PD RPCs (such as the 10 s background `get_all_stores` refresh) never hold a write lock or stall concurrent foreground `get_timestamp` / `get_region` calls.
  - `MAX_REQUEST_COUNT = 1` (`try_connect_leader` already probes all cluster members concurrently with `self.timeout`), letting the outer `BackoffType::PdRpc` budget drive retries across prolonged PD outages instead of multiplying per-attempt reconnect waits.
  - `RetryClient::reconnect` serializes probes under a dedicated `reconnect_state` mutex (without holding `cluster.write()` during network I/O) and records `last_failed: Option<(Instant, String)>`: concurrent callers that arrived while a failed reconnect was in flight (`failed_at >= reconnect_begin`) receive the coalesced `Error::PdClientError` immediately instead of stacking redundant `3 s` probes, while callers arriving after the failure still probe fresh.
- **`BoPDRPC` backoff on TSO, region & store loads (`src/pd/client.rs`, `src/region_cache.rs`, `src/request/plan.rs`, `src/transaction/transaction/scanner.rs`)**:
  - `PdRpcClient::get_timestamp` (`client-go` `KVStore.CurrentTimestamp` / `Begin`) retries via `get_timestamp_with_retry` with `Backoff::time_budget(TSO_DEFAULT_BACKOFF_MS)` (`30_000 ms` = `TsoMaxBackoff(15_000) * DefaultVars.BackOffWeight(2)`, matching `client-go` `NewBackofferWithVars(ctx, TsoMaxBackoff, nil)`, `config/retry/backoff.go:87, 108-109`) and `BackoffType::PdRpc`, returning `Error::BackoffExhausted { kind: BackoffType::PdRpc, last }` on exhaustion.
  - `PdRpcClient::get_timestamp_silent` (`client-go` `oracle.GetTimestampAsync().Wait()`, `oracle/oracles/pd.go:236-250`) issues a single PD TSO attempt without `TsoMaxBackoff` `BoPDRPC` retries so TiDB's `txnFuture.wait` -> `store.Begin` fallback does not run `getTimestampWithRetry` twice.
  - `RegionCache::{read_through_region_by_key, read_through_region_by_end_key, read_through_region_by_id, read_through_store_by_id, read_through_all_stores}` retry `Error::is_pd_rpc_error()` failures under `BackoffType::PdRpc` (`DEFAULT_PD_RPC_BACKOFF_MS = 20_000 ms`, matching `client-go` `locate.RegionCache.loadRegion` / `loadRegionByID` and `locate.Store.initResolve`, `store_cache.go:472`), so callers outside `RetryableMultiRegion` (lock resolution, `CopSender`, raw client) survive transient PD leader elections cleanly and exhaust as `Error::BackoffExhausted { kind: BackoffType::PdRpc, .. }` without double-retrying in outer handlers. Background 10 s store refresh (`WeakStoreFetcher`) continues to fail fast per tick and retry on the next tick.
  - `RetryableMultiRegion::single_plan_handler` and `KVScanner` (`PdClient::locate_key`, `locate_end_key`) back off `Error::is_pd_rpc_error()` shard/region lookup failures under `BackoffType::PdRpc` on the caller's `Backoff` budget (`Error::BackoffExhausted { kind: BackoffType::PdRpc, .. }` on exhaustion).

### 2.3 Known differences

1. **Hung-PD total wall time (~90–105 s vs Go ~100–122 s)**: Both run a single async TSO attempt in `txnFuture.wait` followed by `getTimestampWithRetry` with `30_000 ms` effective `BoPDRPC` sleep (`500..3000 ms` `EqualJitter`, ~15 sleeps / ~16 attempts) and `3 s` PD RPC timeout (bounded to a single `3 s` per attempt regardless of PD cluster size via concurrent member probing), returning the same MySQL error code (`9001 "PD server timeout: "`). Minor variance (±15 s) comes from `EqualJitter` randomness and `TimestampOracle` closing after 4 streams (~12.2 s) on the first hung-PD call vs Go's `streamLoopTimer` (~3–5 s per attempt).

---

## 3. PD Startup Connection & TLS Retry Parity (`tidb-rs#624`)

### 3.1 `pd/client` behavior

- `pd/client` (`opt/option.go:28`, `servicediscovery/pd_service_discovery.go:474-526, 814-839`):
  - Defaults `maxInitClusterRetries = 100` (configurable via `opt.WithMaxRetryTimes`).
  - `pdServiceDiscovery.Init()` wraps `initClusterID` and `updateMember` in `initRetry(f)` using a `1s` ticker (`time.NewTicker(time.Second)`) up to `MaxRetryTimes` attempts.
  - On each failed `GetMembers` probe during `initClusterID` (including TLS handshake failure on wrong CA or plaintext/TLS mismatch, connection refused, or timeout), logs `log.Warn("[pd] failed to get cluster id", zap.String("url", url), errs.ZapError(err))` and keeps retrying. On success, logs `log.Info("[pd] init cluster id", zap.Uint64("cluster-id", c.clusterID))`.
  - Static invalid TLS file paths (unreadable/malformed CA/cert/key) still fail fast before `initRetry` during `SecurityOption.ToTLSConfig()`.

### 3.2 `client-rust` implementation

- **`Config` (`src/config.rs`)**:
  - Adds `pd_init_max_retries: usize` (default `100`, `DEFAULT_PD_INIT_MAX_RETRIES`, `with_pd_init_max_retries` clamped to `>= 1`) and `pd_init_retry_interval: Duration` (default `1s`, `DEFAULT_PD_INIT_RETRY_INTERVAL`, `with_pd_init_retry_interval`).
- **`Connection::connect_cluster_with_retry` (`src/pd/cluster.rs`, wired from `RetryClient::connect_with_retry` and `PdRpcClient::connect`)**:
  - Validates static endpoint input (non-empty, no duplicate endpoints) before retrying.
  - Wraps both `validate_endpoints` (`initClusterID`) and `try_connect_leader` (`updateMember`) in `init_retry(max_retries, retry_interval, ...)` using `tokio::time::interval` with `MissedTickBehavior::Delay` (matching Go's 1-buffered `time.NewTicker(time.Second)` — 1 attempt/sec on fast TLS errors, no extra 1 s sleep after a 3 s timeout).
  - Emits `warn!(url = ep.as_str(), error:% = e; "[pd] failed to get cluster id")` per failed endpoint probe, `warn!(error:% = e; "[pd] failed to update member")` per failed leader connect, and `info!("cluster-id" = id; "[pd] init cluster id")` on success.
  - Because `SecurityManager::tls_channel` reloads CA/cert/key files on each connect attempt, replacing a wrong CA file on disk during the 100-attempt startup window lets the client recover automatically without restarting.

### 3.3 Known differences

1. **Trailing tick on final failure**: Go's `initRetry` waits one final `1s` tick after the 100th failed attempt before returning the error, whereas `client-rust` returns immediately after the final attempt (`attempt + 1 == attempts`).

---

## 3.1 Group 3 Closed-Set Parity Audit (`dulao5/tidb-rs#598`: `internal/client`, `tikvrpc`, `tikvrpc/interceptor`)

Line-by-line audit of all **242** functions across `internal/client` (129 funcs: 60 mapped [`6 L1 / 36 L2 / 18 L3`], 42 gap [`0 P0 / 9 P1 / 33 P2`], 27 X — **58.8%**), `tikvrpc` (96 funcs: 44 mapped [`1 L1 / 8 L2 / 35 L3`], 21 gap [`0 P0 / 4 P1 / 17 P2`], 31 X — **67.7%**), and `tikvrpc/interceptor` (17 funcs: 0 mapped, 10 gap [`0 P0 / 0 P1 / 10 P2`], 7 X — **0.0%**) is tracked in `dulao5/tidb-rs-tracker` `data/clientgo_funcs.tsv` (**0 P0 gaps**).

### Filed P1 Issues & Key Discrepancies

- **`#82` (P1, performance/availability — HTTP/2 windows, cold-miss dial race, `BatchCommands` timing)**:
  - `connArray.Init` (`src/common/security.rs`, `src/store/client.rs`): omits 128 MiB HTTP/2 initial stream/conn flow-control windows (leaves tonic/hyper 64 KiB default), omits outbound `.send_compressed(Gzip)`, defaults `connection_count = 1` (vs Go `4`), defaults TiKV dial timeout to `Config::timeout` (`2 s`) unless opted into `Config::with_tikv_dial_timeout(DEFAULT_TIKV_DIAL_TIMEOUT)` (`5 s`, matching `client-go` `internal/client/client.go:86,316,341` independently of PD `Config::timeout`), and omits `cluster-verify-cn`.
  - `createConnArray` (`src/pd/client.rs` `kv_client_of_type_with`): drops `kv_client_cache.read()` before `connect_store` without double-checked write locking, so concurrent cold misses dial duplicate connection pools and `BatchConn` tasks; lacks `ConnVer` generation guards (`CloseAddrVer`).
  - `BatchCommands` (`src/store/batch.rs`): `fetch_more_pending` falls through to an extra `yield_once() + try_recv()` drain after deadline expiry (Go returns immediately on `fetchMoreTimer.C`), and a wait under 1 ms (100 µs with the `standard` policy) also ends after 32 looks at an empty queue in a row once the batch has 8 requests (`MAX_EMPTY_POLLS`, `ENOUGH_REQUESTS`; not the wait for an overloaded TiKV; Go sleeps on a timer, while here the wait is a loop that would keep an idle worker busy); `recv_loop` clears `state.recreating = false`, installs `state.stream = Some(tx)`, and observes `batch_client_unavailable_seconds` before `grpc.batch_commands(rx)` opens.
- **`#83` (P1, performance/ops — `RPCInterceptor` chain & Resource Manager RU throttling)**: `internal/client/client_interceptor.go` (`init`, `NewInterceptedClient`, `interceptedClient.SendRequest`, `getResourceControlInfo`) and `tikvrpc/interceptor` (10 production helpers) are unimplemented (`client-rust` currently sets only static `resource_group_name`).
- **`#84` (P1, ops — `ExecDetailsV2` `spanInfo` & OpenTracing child spans)**: `buildSpanInfoFromResp` / `spanInfo.{calcDur,addTo}` remain caller-side (no OpenTracing dependency in `client-rust`), while `TikvWallTime` reads `total_rpc_wall_time_ns` for `rpc_net_latency_seconds`, `Dispatch::execute` forwards snapshot `GetResponse`/`BatchGetResponse` `ExecDetailsV2` `TimeDetail` into an opt-in per-snapshot `SnapshotRuntimeStats`, and opt-in `RpcTraceObserver` (`RpcTraceEvent`) exposes per-attempt `send_seq`, `attempt`, `region_id`, `store_addr`, `cmd_type`, `start`, `duration`, `exec_details_v2`, and `BatchCommands` `(resp_type, batch_len)` across `Snapshot`/`Transaction`/`SyncSnapshot`/`SyncTransaction`/`CopSender`/`KVScanner`/lock resolution so callers (`tidb-rs` `TRACE`) can reconstruct Go-aligned `SendReqCtx` / RPC spans by `send_seq` and emit batch receive events. Per-statement `ExecDetails.WaitKVRespDuration` is recorded in `KvRpcClient::dispatch` via `src/util/exec_details.rs` (`KvWaitGuard`, matching `internal/client/client.go:598-610`).
- **TiDB `injectTraceClient` (`kvrpcpb::Context.source_stmt`)**: opt-in `SourceStmtInfo { connection_id, session_alias }` on `TransactionOptions`, `Transaction`, `Snapshot`, `SyncTransaction`, `SyncSnapshot`, `CopSender`, `CopSendOptions`, and `PlanBuilder` populates `kvrpcpb::Context.source_stmt.{connection_id, session_alias}` on outbound TiKV RPCs (including KV reads/writes, `KVScanner`, `CopSender`, and synchronous lock resolution, while excluding detached background cleanup) without overwriting pre-existing `start_ts` / `stmt_id`.
- **`#85` (P1, availability — `SplitRegion` RPC)**: `kvrpcpb::SplitRegionRequest` exists in generated protobufs with no `Request` impl or `split_regions` client API.
- **Cross-referenced existing P1 issues**:
  - **`#71`**: `batchCommandsClient.onHealthFeedback`, `RPCClient.SetEventListener`, and `Request.GetHealthFeedback` (`BatchCommandsResponse.health_feedback` is currently ignored in `src/store/batch.rs`).
  - **`#79`**: `Request.EnableStaleWithMixedReplicaRead` and `Request.DisableStaleReadMeetLock` (`apply_target_to_context` forces `ctx.stale_read = false`).
- **Additional `L2`/`L3` & `P2` notes**:
  - `BatchCommands` (`src/store/batch.rs`): wraps stream errors as `Unavailable` (`stream_failed`), surfaces write/open errors asynchronously via `recv_loop`, uses RAII `Drop` teardown (no imperative `Close()` or 3 m idle reaper), uses FIFO `VecDeque` instead of `PriorityQueue` (`OverridePriority` / `hasHighPriorityTask`, `P2`), omits `forwardedHost` / `tikv-forwarded-host`, emits 2 of 10 `batchConnMetrics` (`L3`), and `.zip()` ignores trailing `request_ids` past `responses.len()`.
  - `tikvrpc` (`src/store/request.rs`, `src/transaction/coprocessor.rs`, `src/metrics.rs`): `CoprocessorRpc` and `RawCoprocessorRequest` do not override `Request::set_max_execution_duration`; `Request::batch_cmd` covers 24 implemented RPCs (omitting 8 unimplemented Go batchable RPCs); `StoreSafeTsRequest` logs metrics with `store_id = 0`; `StoreMetrics` hardcodes `stale_read="false"`, `scope="false"`, keys by `store_id` (<1024 cached), and omits `TiKVSendReqBySourceSummary` and byte-size collectors (`metrics_collector.go`, `P2`); `Context.request_origin` (`SetDefaultRequestOrigin`) is unset (`P2`).
  - `LockResolverState::collapse_resolve` (`src/transaction/lock.rs`): deduplicates region-wide (`!lite`) `ResolveLock` calls via `futures::future::Shared` (sharing only `bool` success under the leader caller's lifetime rather than a transport-level `reqCollapse` decorator).

---

## 4. Traceability Matrix

| Reference | Location | `client-rust` location | Fidelity | Notes |
|---|---|---|---|---|
| `grpc-go/internal/transport.newHTTP2Client` | `internal/transport/http2_client.go:261-275` | `src/common/security.rs` `SecurityManager::resolved_tcp_user_timeout`, `TcpUserTimeoutConnector::call` | L2 | Sets `TCP_USER_TIMEOUT` on every TCP connect/reconnect when keepalive is enabled; TLS & timeout still handled by `tonic` |
| `grpc-go/internal/syscall.SetTCPUserTimeout` | `internal/syscall/syscall_linux.go:71-89` | `src/common/security.rs` `apply_tcp_user_timeout` | L1 | Linux/Android `setsockopt(IPPROTO_TCP, TCP_USER_TIMEOUT)` via `socket2::SockRef`; no-op elsewhere |
| `pd.pdServiceDiscovery.getMembers` | `servicediscovery/pd_service_discovery.go` | `src/pd/cluster.rs` `Connection::connect`, `try_connect_leader`, `reconnect` | L2 | Honors `timeout` on connect + `GetMembers` RPC; shares `Channel`; clean `Error::PdClientError` without source paths |
| `pd.pdServiceDiscovery.ScheduleCheckMemberChanged` | `servicediscovery/pd_service_discovery.go` | `src/pd/retry.rs` `RetryClient::reconnect`, `retry!` | L2 | Drops cluster read lock before PD RPC `.await`; coalesces concurrent waiters behind both succeeded and failed in-flight reconnect probes |
| `tikv.KVStore.getTimestampWithRetry` / `TsoMaxBackoff` | `tikv/kv.go:404,474,504-525`, `config/retry/backoff.go:87,108-109`, `txnkv/transaction/2pc.go:1619` | `src/pd/client.rs` `TSO_MAX_BACKOFF_MS`, `TSO_DEFAULT_BACKOFF_MS`, `get_timestamp_with_retry`, `PdRpcClient::get_timestamp` | L2 | `30_000 ms` effective `BackoffType::PdRpc` sleep budget (`15_000 * 2` default `BackOffWeight`) -> `Error::BackoffExhausted { kind: PdRpc }` |
| `oracles.pdOracle.GetTimestampAsync` | `oracle/oracles/pd.go:236-250` | `src/pd/client.rs` `PdRpcClient::get_timestamp_silent` | L3 | Single PD TSO attempt without `TsoMaxBackoff` loop so TiDB's `txnFuture.wait` -> `store.Begin` fallback runs `getTimestampWithRetry` only once |
| `locate.RegionCache.loadRegion` / `loadRegionByID` | `internal/locate/region_cache.go:2137,2190` | `src/region_cache.rs` `RegionCache::{retry_pd_rpc,read_through_region_by_key,read_through_region_by_end_key,read_through_region_by_id}`, `src/request/plan.rs` `single_plan_handler`, `src/transaction/transaction/scanner.rs` `fetch_remote_page` | L2 | Retries `Error::is_pd_rpc_error()` region lookup failures under `BackoffType::PdRpc` (`DEFAULT_PD_RPC_BACKOFF_MS = 20_000 ms`) |
| `locate.Store.initResolve` | `internal/locate/store_cache.go:472` | `src/region_cache.rs` `RegionCache::{read_through_store_by_id,read_through_all_stores}` | L2 | Foreground store loads retry under `BackoffType::PdRpc`; background 10 s refresh loop fails fast per tick |
| `pd/client` `opt.maxInitClusterRetries` / `pdServiceDiscovery.{Init,initRetry,initClusterID}` | `opt/option.go:28`, `servicediscovery/pd_service_discovery.go:474-526,814-839` | `src/config.rs` `DEFAULT_PD_INIT_MAX_RETRIES`/`DEFAULT_PD_INIT_RETRY_INTERVAL`, `src/pd/cluster.rs` `init_retry`/`connect_cluster_with_retry`/`validate_endpoints` | L2 | Retries PD startup `GetMembers` + leader connect up to 100 times at 1 s ticker with `[pd] failed to get cluster id` WARN log |
| `client.batchConn` / `batchCommandsClient` / `turboBatchTrigger` | `internal/client/client_batch.go` | `src/store/batch.rs` `BatchConn`, `SendLoop`, `Builder`, `TurboBatchTrigger`, `BatchCommandsClient` | L2 | Dynamic batching (`basic`/`standard`/`positive`/`custom`), overload wait, round-robin selection, `BoTiKVRPC` stream reconnect; see `#82` and `#71` |
| `client.connArray.Init` / `dialTimeout` | `internal/client/client.go:86,316,341` | `src/config.rs` `DEFAULT_TIKV_DIAL_TIMEOUT` / `Config::with_tikv_dial_timeout` / `Config::resolved_tikv_dial_timeout`, `src/pd/client.rs` `PdRpcClient::connect`, `src/store/client.rs` `TikvConnect::connect_store` | L2 | Opt-in TiKV/TiFlash gRPC dial timeout (`5s` default constant) decoupled from PD `Config::timeout` (`pd-server-timeout`); defaults to `None` (falls back to `Config::timeout`) to preserve upstream `client-rust` API/behavior |
| `tikvrpc.CallRPC` / `ToBatchCommandsRequest` / `FromBatchCommandsResponse` | `tikvrpc/tikvrpc.go` | `src/store/client.rs` `KvRpcClient::dispatch`, `src/store/request.rs` `Request`, `src/transaction/coprocessor.rs` `CoprocessorRpc` | L2 | Typed `Request` trait across 31 implemented RPCs (24 batchable); see `#85` for `SplitRegion` |

> Full function-level closed-set inventory for `internal/client` (129), `tikvrpc` (96), and `tikvrpc/interceptor` (17) is tracked in `dulao5/tidb-rs-tracker` `data/clientgo_funcs.tsv`.
