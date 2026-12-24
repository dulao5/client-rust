// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use std::path::PathBuf;
use std::time::Duration;

use serde_derive::Deserialize;
use serde_derive::Serialize;

use crate::store::BatchConfig;

/// The configuration for either a [`RawClient`](crate::RawClient) or a
/// [`TransactionClient`](crate::TransactionClient).
///
/// See also [`TransactionOptions`](crate::TransactionOptions) which provides more ways to configure
/// requests.
///
/// This struct is marked `#[non_exhaustive]` to allow adding new configuration options in the
/// future without breaking downstream code. Construct it via [`Config::default`] and then use the
/// `with_*` methods (or field assignment) to customize it.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub struct Config {
    pub ca_path: Option<PathBuf>,
    pub cert_path: Option<PathBuf>,
    pub key_path: Option<PathBuf>,
    pub timeout: Duration,
    pub grpc_max_decoding_message_size: usize,
    pub keyspace: Option<String>,
    /// Number of gRPC connections opened to each TiKV store; requests are spread over them
    /// round-robin (client-go's `grpc-connection-count`, default 4 there).
    pub grpc_connection_count: usize,
    /// Interval after which an HTTP/2 connection with at least one active stream sends a
    /// keepalive ping to TiKV or PD (`Duration::ZERO` disables HTTP/2 keepalive; client-go's
    /// `grpc-keepalive-time`, default 10 s).
    ///
    /// Note: `grpc-go` enforces a 10 s minimum keepalive interval (clamping `0` and smaller
    /// values to 10 s), and PD's embedded etcd gRPC server enforces `MinTime = 5s` with
    /// `PermitWithoutStream = false`. `client-rust` passes non-zero durations directly without
    /// clamping (useful for unit tests) and treats `Duration::ZERO` as disabled.
    pub grpc_keepalive_time: Duration,
    // go: client-go config.TiKVClient.GetGrpcKeepAliveTimeout L2
    /// How long the client waits for an HTTP/2 keepalive ping acknowledgement before closing
    /// the connection (client-go's `grpc-keepalive-timeout`, default 3 s).
    pub grpc_keepalive_timeout: Duration,
    /// How TiKV requests are batched over `BatchCommands` streams (client-go's
    /// `max-batch-size`, `batch-policy`, `max-batch-wait-time`, `batch-wait-size`,
    /// `overload-threshold`, `max-concurrency-request-limit`, with client-go's defaults:
    /// batching on, up to 128 requests per batch).
    pub batch: BatchConfig,
    /// Maximum number of startup attempts when connecting to PD (`pd/client`
    /// `opt.maxInitClusterRetries`, default `100`).
    pub pd_init_max_retries: usize,
    /// Ticker interval between startup PD connection retries (`pd/client`
    /// `pdServiceDiscovery.initRetry`, default `1s`).
    pub pd_init_retry_interval: Duration,
    /// Optional override for the gRPC dial timeout when connecting to TiKV/TiFlash stores.
    ///
    /// When `None` (the default, preserving upstream `client-rust` behavior), store dials fall
    /// back to [`Config::timeout`]. Callers aligning with `client-go` (where
    /// `internal/client/client.go:86` uses a fixed `dialTimeout = 5s` independent of
    /// `[pd-client] pd-server-timeout`) can opt in via [`Config::with_tikv_dial_timeout`] (for
    /// example [`DEFAULT_TIKV_DIAL_TIMEOUT`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tikv_dial_timeout: Option<Duration>,
    /// Optional per-store in-flight request limit (`client-go` `tikv-client.store-limit` /
    /// `tidb_store_limit`). `0` (the default) disables the limit with zero hot-path overhead.
    #[serde(default)]
    pub store_limit: i64,
}

// go: client-go config.DefaultPDClient L2
const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
// go: client-go client.dialTimeout L1
/// Default gRPC dial timeout for TiKV/TiFlash store connections, matching `client-go`'s
/// `dialTimeout = 5 * time.Second` (`internal/client/client.go:86`, applied in `connArray.Init`
/// at `:316` and `:341`).
pub const DEFAULT_TIKV_DIAL_TIMEOUT: Duration = Duration::from_secs(5);
/// No receive limit, as in client-go (`MaxRecvMsgSize = math.MaxInt64 - 1`,
/// `internal/client/client.go:82`, applied per call at `:318`). tonic's own default is 4 MiB,
/// which fails coprocessor responses over wide rows and large BatchGets
/// (`specs/D07.1-store/client-go-parity.md` P0-3 in tidb-rs).
const DEFAULT_GRPC_MAX_DECODING_MESSAGE_SIZE: usize = usize::MAX;
const DEFAULT_GRPC_CONNECTION_COUNT: usize = 1;
pub(crate) const DEFAULT_GRPC_KEEPALIVE_TIME: Duration = Duration::from_secs(10);
pub(crate) const DEFAULT_GRPC_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(3);
// go: pd/client opt.maxInitClusterRetries L1
pub(crate) const DEFAULT_PD_INIT_MAX_RETRIES: usize = 100;
// go: pd/client servicediscovery.pdServiceDiscovery.initRetry L1
pub(crate) const DEFAULT_PD_INIT_RETRY_INTERVAL: Duration = Duration::from_secs(1);

fn non_empty_path(path: PathBuf) -> Option<PathBuf> {
    if path.as_os_str().is_empty() {
        None
    } else {
        Some(path)
    }
}

impl Default for Config {
    // go: client-go config.DefaultConfig L3
    // go: client-go config.DefaultTiKVClient L3
    fn default() -> Self {
        Config {
            ca_path: None,
            cert_path: None,
            key_path: None,
            timeout: DEFAULT_REQUEST_TIMEOUT,
            grpc_max_decoding_message_size: DEFAULT_GRPC_MAX_DECODING_MESSAGE_SIZE,
            keyspace: None,
            grpc_connection_count: DEFAULT_GRPC_CONNECTION_COUNT,
            grpc_keepalive_time: DEFAULT_GRPC_KEEPALIVE_TIME,
            grpc_keepalive_timeout: DEFAULT_GRPC_KEEPALIVE_TIMEOUT,
            batch: BatchConfig::default(),
            pd_init_max_retries: DEFAULT_PD_INIT_MAX_RETRIES,
            pd_init_retry_interval: DEFAULT_PD_INIT_RETRY_INTERVAL,
            tikv_dial_timeout: None,
            store_limit: 0,
        }
    }
}

impl Config {
    // go: client-go rawkv.WithSecurity L2
    // go: client-go tikv.WithSecurity L2
    // go: client-go client.WithSecurity L2
    /// Set the certificate authority, certificate, and key locations for clients.
    ///
    /// By default, this client will use an insecure connection instead of one protected by
    /// Transport Layer Security (TLS). Your deployment may have chosen to rely on security measures
    /// such as a private network, or a VPN layer to provide secure transmission.
    ///
    /// To use a TLS secured connection, use `with_security` to set the CA certificate and
    /// optional client certificate and private key (pass empty paths for `cert_path` and
    /// `key_path`, or use [`Config::with_ca`], for CA-only server verification without mTLS).
    ///
    /// TiKV does not currently offer encrypted storage (or encryption-at-rest).
    ///
    /// # Examples
    /// ```rust
    /// # use tikv_client::Config;
    /// let config = Config::default().with_security("root.ca", "internal.cert", "internal.key");
    /// ```
    #[must_use]
    pub fn with_security(
        mut self,
        ca_path: impl Into<PathBuf>,
        cert_path: impl Into<PathBuf>,
        key_path: impl Into<PathBuf>,
    ) -> Self {
        self.ca_path = non_empty_path(ca_path.into());
        self.cert_path = non_empty_path(cert_path.into());
        self.key_path = non_empty_path(key_path.into());
        self
    }

    /// Set the certificate authority location to verify server TLS certificates without
    /// presenting a client certificate (CA-only TLS).
    ///
    /// To configure mutual TLS (mTLS) with a client certificate and private key, use
    /// [`Config::with_security`].
    ///
    /// # Examples
    /// ```rust
    /// # use tikv_client::Config;
    /// let config = Config::default().with_ca("root.ca");
    /// ```
    #[must_use]
    pub fn with_ca(mut self, ca_path: impl Into<PathBuf>) -> Self {
        self.ca_path = non_empty_path(ca_path.into());
        self
    }

    // go: pd/client opt.WithCustomTimeoutOption L2
    /// Set the timeout for connecting to PD and for PD requests, and the fallback dial timeout
    /// for TiKV stores when [`Config::with_tikv_dial_timeout`] is not set.
    ///
    /// TiKV requests do not use it: like client-go, each has its own RPC timeout, 30 s
    /// (`ReadTimeoutShort`) or 60 s for BatchGet / Scan / DeleteRange (`ReadTimeoutMedium`)
    /// and coprocessor requests, unless the request carries its own deadline
    /// (`TransactionOptions::read_timeout`, TiDB's `tikv_client_read_timeout`).
    ///
    /// The default timeout is two seconds.
    ///
    /// # Examples
    /// ```rust
    /// # use tikv_client::Config;
    /// # use std::time::Duration;
    /// let config = Config::default().with_timeout(Duration::from_secs(10));
    /// ```
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    // go: client-go client.connArray.Init L2
    /// Opt in to an explicit gRPC dial timeout for TiKV/TiFlash store connections, independent
    /// of [`Config::timeout`] (which governs PD connect and PD RPC timeouts).
    ///
    /// When unset (`None`), store dials fall back to [`Config::timeout`], preserving upstream
    /// `client-rust` behavior. Pass [`DEFAULT_TIKV_DIAL_TIMEOUT`] (`5s`) to match `client-go`'s
    /// fixed `dialTimeout` (`internal/client/client.go:86,316,341`).
    ///
    /// # Examples
    /// ```rust
    /// # use tikv_client::{Config, DEFAULT_TIKV_DIAL_TIMEOUT};
    /// let config = Config::default().with_tikv_dial_timeout(DEFAULT_TIKV_DIAL_TIMEOUT);
    /// ```
    #[must_use]
    pub fn with_tikv_dial_timeout(mut self, timeout: Duration) -> Self {
        self.tikv_dial_timeout = Some(timeout);
        self
    }

    /// Returns the effective gRPC dial timeout for TiKV/TiFlash store connections:
    /// [`Config::tikv_dial_timeout`] if explicitly configured, otherwise [`Config::timeout`].
    #[must_use]
    pub fn resolved_tikv_dial_timeout(&self) -> Duration {
        self.tikv_dial_timeout.unwrap_or(self.timeout)
    }

    // go: pd/client opt.WithGRPCDialOptions L3
    /// Set the maximum size of a gRPC message received from TiKV or PD.
    /// Default: no limit (`usize::MAX`), as in client-go.
    #[must_use]
    pub fn with_grpc_max_decoding_message_size(mut self, size: usize) -> Self {
        self.grpc_max_decoding_message_size = size;
        self
    }

    /// Set to use default keyspace.
    ///
    /// Server should enable `storage.api-version = 2` to use this feature.
    /// Open `count` gRPC connections to each TiKV store (at least one). One HTTP/2 connection
    /// serialises all its streams on one lock in the client and on one completion queue in
    /// TiKV, which limits throughput under many concurrent requests.
    #[must_use]
    pub fn with_grpc_connection_count(mut self, count: usize) -> Self {
        self.grpc_connection_count = count.max(1);
        self
    }

    /// Set the HTTP/2 keepalive ping interval and acknowledgement timeout for gRPC connections
    /// to TiKV and PD (client-go's `grpc-keepalive-time` and `grpc-keepalive-timeout`, defaults
    /// 10 s and 3 s).
    ///
    /// Keepalive pings are only sent when at least one stream is active (matching `client-go`
    /// `PermitWithoutStream: false`). Setting `time` to [`Duration::ZERO`] disables HTTP/2
    /// keepalive pings (a `client-rust` extension; `grpc-go`'s `WithKeepaliveParams` clamps
    /// `0` and values below `10s` to `10s`).
    ///
    /// `grpc-go` enforces a 10 s minimum keepalive interval (and PD's etcd gRPC server enforces
    /// `MinTime = 5s`), whereas `client-rust` allows smaller non-zero intervals (e.g. for
    /// tests) without silently clamping.
    ///
    /// # Examples
    /// ```rust
    /// # use std::time::Duration;
    /// # use tikv_client::Config;
    /// let config = Config::default()
    ///     .with_grpc_keepalive(Duration::from_secs(10), Duration::from_secs(3));
    /// ```
    #[must_use]
    pub fn with_grpc_keepalive(mut self, time: Duration, timeout: Duration) -> Self {
        self.grpc_keepalive_time = time;
        self.grpc_keepalive_timeout = timeout;
        self
    }

    /// Set how TiKV requests are batched (see [`BatchConfig`]); `max_batch_size = 0` sends
    /// every request as a unary RPC.
    #[must_use]
    pub fn with_batch(mut self, batch: BatchConfig) -> Self {
        self.batch = batch;
        self
    }

    // go: client-go tikv.WithCodec L3
    // go: client-go client.WithCodec L3
    #[must_use]
    pub fn with_default_keyspace(self) -> Self {
        self.with_keyspace("DEFAULT")
    }

    // go: client-go rawkv.WithKeyspace L2
    // go: client-go txnkv.WithKeyspace L2
    /// Set the use keyspace for the client.
    ///
    /// Server should enable `storage.api-version = 2` to use this feature.
    #[must_use]
    pub fn with_keyspace(mut self, keyspace: &str) -> Self {
        self.keyspace = Some(keyspace.to_owned());
        self
    }

    /// Set the maximum number of startup attempts when connecting to PD (clamped to at least `1`;
    /// defaults to `100`, matching `pd/client` `opt.maxInitClusterRetries`).
    #[must_use]
    pub fn with_pd_init_max_retries(mut self, retries: usize) -> Self {
        self.pd_init_max_retries = retries.max(1);
        self
    }

    /// Set the ticker interval between startup PD connection retries (defaults to `1s`, matching
    /// `pd/client` `pdServiceDiscovery.initRetry`).
    #[must_use]
    pub fn with_pd_init_retry_interval(mut self, interval: Duration) -> Self {
        self.pd_init_retry_interval = interval;
        self
    }

    // go: client-go config.TiKVClient.StoreLimit L2
    /// Set the initial per-store in-flight request limit (`0` = unlimited, default).
    #[must_use]
    pub fn with_store_limit(mut self, limit: i64) -> Self {
        self.store_limit = limit;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_matches_client_go_keepalive_and_plaintext() {
        let cfg = Config::default();
        assert_eq!(cfg.ca_path, None);
        assert_eq!(cfg.cert_path, None);
        assert_eq!(cfg.key_path, None);
        assert_eq!(cfg.grpc_keepalive_time, Duration::from_secs(10));
        assert_eq!(cfg.grpc_keepalive_timeout, Duration::from_secs(3));
    }

    #[test]
    fn with_grpc_keepalive_overrides_and_allows_disabling() {
        let custom =
            Config::default().with_grpc_keepalive(Duration::from_secs(20), Duration::from_secs(5));
        assert_eq!(custom.grpc_keepalive_time, Duration::from_secs(20));
        assert_eq!(custom.grpc_keepalive_timeout, Duration::from_secs(5));

        let disabled =
            Config::default().with_grpc_keepalive(Duration::ZERO, Duration::from_secs(3));
        assert_eq!(disabled.grpc_keepalive_time, Duration::ZERO);
        assert_eq!(disabled.grpc_keepalive_timeout, Duration::from_secs(3));
    }

    #[test]
    fn with_ca_and_with_security_normalize_empty_paths() {
        let ca_only = Config::default().with_ca("root.ca");
        assert_eq!(ca_only.ca_path, Some(PathBuf::from("root.ca")));
        assert_eq!(ca_only.cert_path, None);
        assert_eq!(ca_only.key_path, None);

        let via_security = Config::default().with_security("root.ca", "", "");
        assert_eq!(via_security, ca_only);

        let empty_ca = Config::default().with_ca("");
        assert_eq!(empty_ca.ca_path, None);

        let plaintext = Config::default().with_security("", "", "");
        assert_eq!(plaintext, Config::default());

        let mtls = Config::default().with_security("root.ca", "client.cert", "client.key");
        assert_eq!(mtls.ca_path, Some(PathBuf::from("root.ca")));
        assert_eq!(mtls.cert_path, Some(PathBuf::from("client.cert")));
        assert_eq!(mtls.key_path, Some(PathBuf::from("client.key")));
    }

    #[test]
    fn serde_defaults_and_roundtrip_preserve_keepalive() {
        let from_empty: Config = serde_json::from_str("{}").unwrap();
        assert_eq!(from_empty.grpc_keepalive_time, Duration::from_secs(10));
        assert_eq!(from_empty.grpc_keepalive_timeout, Duration::from_secs(3));

        let custom = Config::default()
            .with_ca("ca.pem")
            .with_grpc_keepalive(Duration::from_secs(15), Duration::from_secs(4));
        let json = serde_json::to_string(&custom).unwrap();
        assert!(json.contains("grpc-keepalive-time"));
        assert!(json.contains("grpc-keepalive-timeout"));
        let decoded: Config = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, custom);
    }

    #[test]
    fn pd_init_retry_defaults_and_overrides_match_pd_client() {
        let cfg = Config::default();
        assert_eq!(cfg.pd_init_max_retries, 100);
        assert_eq!(cfg.pd_init_retry_interval, Duration::from_secs(1));

        let custom = Config::default()
            .with_pd_init_max_retries(5)
            .with_pd_init_retry_interval(Duration::from_millis(200));
        assert_eq!(custom.pd_init_max_retries, 5);
        assert_eq!(custom.pd_init_retry_interval, Duration::from_millis(200));

        // Zero retries clamps to at least 1 attempt.
        let clamped = Config::default().with_pd_init_max_retries(0);
        assert_eq!(clamped.pd_init_max_retries, 1);

        let from_empty: Config = serde_json::from_str("{}").unwrap();
        assert_eq!(from_empty.pd_init_max_retries, 100);
        assert_eq!(from_empty.pd_init_retry_interval, Duration::from_secs(1));
    }

    #[test]
    fn tikv_dial_timeout_is_opt_in_and_independent_of_pd_timeout() {
        assert_eq!(DEFAULT_TIKV_DIAL_TIMEOUT, Duration::from_secs(5));

        let default_cfg = Config::default();
        assert_eq!(default_cfg.tikv_dial_timeout, None);
        assert_eq!(
            default_cfg.resolved_tikv_dial_timeout(),
            default_cfg.timeout
        );

        // Default serialization omits `tikv-dial-timeout`.
        let default_json = serde_json::to_string(&default_cfg).unwrap();
        assert!(
            !default_json.contains("tikv-dial-timeout"),
            "{default_json}"
        );
        let from_empty: Config = serde_json::from_str("{}").unwrap();
        assert_eq!(from_empty.tikv_dial_timeout, None);

        // Opt-in override is decoupled from Config::timeout.
        let custom = Config::default()
            .with_timeout(Duration::from_secs(3))
            .with_tikv_dial_timeout(DEFAULT_TIKV_DIAL_TIMEOUT);
        assert_eq!(custom.timeout, Duration::from_secs(3));
        assert_eq!(custom.tikv_dial_timeout, Some(Duration::from_secs(5)));
        assert_eq!(custom.resolved_tikv_dial_timeout(), Duration::from_secs(5));

        let custom_json = serde_json::to_string(&custom).unwrap();
        assert!(custom_json.contains("tikv-dial-timeout"), "{custom_json}");
        let decoded: Config = serde_json::from_str(&custom_json).unwrap();
        assert_eq!(decoded, custom);
    }

    #[test]
    fn store_limit_defaults_to_zero_and_roundtrips() {
        let default_cfg = Config::default();
        assert_eq!(default_cfg.store_limit, 0);

        let from_empty: Config = serde_json::from_str("{}").unwrap();
        assert_eq!(from_empty.store_limit, 0);

        let custom = Config::default().with_store_limit(128);
        assert_eq!(custom.store_limit, 128);

        let json = serde_json::to_string(&custom).unwrap();
        assert!(json.contains("store-limit"), "{json}");
        let decoded: Config = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, custom);
    }
}
