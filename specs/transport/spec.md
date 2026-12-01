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
  - On `linux` / `android`, `SecurityManager::connect_endpoint` connects via `Endpoint::connect_with_connector(TcpUserTimeoutConnector::new(...))` whenever `resolved_tcp_user_timeout()` is `Some(_)`. `TcpUserTimeoutConnector` wraps `hyper_util::client::legacy::connect::HttpConnector` (mirroring `tonic::transport::Endpoint::connect` defaults for `enforce_http(false)`, `nodelay(false)`, `tcp_keepalive`, and `connect_timeout`) and applies `socket2::SockRef::from(stream).set_tcp_user_timeout(Some(timeout))` on every opened TCP socket (initial connect and reconnects), while `tonic` still wraps the connector with configured TLS (`CA`-only or `mTLS`) and connect timeout.
  - On non-Linux/non-Android targets (or when keepalive / keepalive timeout is disabled), `SecurityManager::connect_endpoint` calls `Endpoint::connect()` directly (no-op for `TCP_USER_TIMEOUT`).

### 1.3 Known differences

1. **Sub-millisecond non-zero `keepalive_timeout`**: `grpc-go` truncates `int(timeout / time.Millisecond)` (so sub-ms timeouts become `0`, disabling `TCP_USER_TIMEOUT`), whereas `client-rust` clamps non-zero `keepalive_timeout` to at least `1ms` (`keepalive_timeout.max(Duration::from_millis(1))`) while treating `Duration::ZERO` as disabled (`None`).
2. **`keepalive_timeout == 0` with `keepalive_time > 0`**: `grpc-go` substitutes `defaultClientKeepaliveTimeout` (`20s`) before setting `TCP_USER_TIMEOUT`, whereas `client-rust` leaves both `hyper`'s keepalive timeout default and the OS `TCP_USER_TIMEOUT` default (`0`) untouched when `keepalive_timeout` is explicitly zero.

---

## 2. Traceability Matrix

| Reference | Location | `client-rust` location | Fidelity | Notes |
|---|---|---|---|---|
| `grpc-go/internal/transport.newHTTP2Client` | `internal/transport/http2_client.go:261-275` | `src/common/security.rs` `SecurityManager::resolved_tcp_user_timeout`, `TcpUserTimeoutConnector::call` | L2 | Sets `TCP_USER_TIMEOUT` on every TCP connect/reconnect when keepalive is enabled; TLS & timeout still handled by `tonic` |
| `grpc-go/internal/syscall.SetTCPUserTimeout` | `internal/syscall/syscall_linux.go:71-89` | `src/common/security.rs` `apply_tcp_user_timeout` | L1 | Linux/Android `setsockopt(IPPROTO_TCP, TCP_USER_TIMEOUT)` via `socket2::SockRef`; no-op elsewhere |
