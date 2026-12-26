// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.

use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use log::info;
use regex::Regex;
use tonic::transport::Channel;
use tonic::transport::ClientTlsConfig;
use tonic::transport::Identity;
use tonic::transport::{Certificate, Endpoint};

use crate::config::{DEFAULT_GRPC_KEEPALIVE_TIME, DEFAULT_GRPC_KEEPALIVE_TIMEOUT};
use crate::internal_err;
use crate::Result;

lazy_static::lazy_static! {
    static ref SCHEME_REG: Regex = Regex::new(r"^\s*(https?://)").unwrap();
}

fn check_pem_file(tag: &str, path: &Path) -> Result<File> {
    File::open(path)
        .map_err(|e| internal_err!("failed to open {} to load {}: {:?}", path.display(), tag, e))
}

fn load_pem_file(tag: &str, path: &Path) -> Result<Vec<u8>> {
    let mut file = check_pem_file(tag, path)?;
    let mut key = vec![];
    file.read_to_end(&mut key)
        .map_err(|e| {
            internal_err!(
                "failed to load {} from path {}: {:?}",
                tag,
                path.display(),
                e
            )
        })
        .map(|_| key)
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct TlsMaterials {
    pub(crate) ca: Vec<u8>,
    pub(crate) identity: Option<(Vec<u8>, Vec<u8>)>,
}

/// Manages TLS credentials and gRPC transport settings for connections to PD and TiKV.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SecurityManager {
    /// The path to the PEM encoding of the CA certificates.
    ca_path: Option<PathBuf>,
    /// The path to the PEM encoding of the client certificate chain.
    cert_path: Option<PathBuf>,
    /// The path to the file that contains the PEM encoding of the client private key.
    key_path: Option<PathBuf>,
    /// Interval after which an idle HTTP/2 connection sends a keepalive ping (`Duration::ZERO`
    /// disables HTTP/2 keepalive).
    keepalive_time: Duration,
    /// How long to wait for an HTTP/2 keepalive ping acknowledgement before closing the
    /// connection.
    keepalive_timeout: Duration,
}

impl Default for SecurityManager {
    fn default() -> Self {
        SecurityManager {
            ca_path: None,
            cert_path: None,
            key_path: None,
            keepalive_time: DEFAULT_GRPC_KEEPALIVE_TIME,
            keepalive_timeout: DEFAULT_GRPC_KEEPALIVE_TIMEOUT,
        }
    }
}

impl SecurityManager {
    // go: client-go config.NewSecurity L2
    /// Load TLS configuration from certificate files.
    ///
    /// If all three paths are empty, TLS is disabled (plaintext). If `ca_path` is non-empty and
    /// both `cert_path` and `key_path` are empty, CA-only TLS is enabled without presenting a
    /// client identity. Providing only one of `cert_path` or `key_path`, or providing client
    /// credentials without `ca_path`, returns an error.
    pub fn load(
        ca_path: impl AsRef<Path>,
        cert_path: impl AsRef<Path>,
        key_path: impl Into<PathBuf>,
    ) -> Result<SecurityManager> {
        let key_path = key_path.into();
        Self::load_optional(
            Some(ca_path.as_ref()),
            Some(cert_path.as_ref()),
            Some(key_path.as_path()),
        )
    }

    /// Load CA-only TLS configuration from a CA certificate file without client credentials.
    pub fn load_ca_only(ca_path: impl AsRef<Path>) -> Result<SecurityManager> {
        let ca_path = ca_path.as_ref();
        if ca_path.as_os_str().is_empty() {
            return Err(internal_err!("CA certificate path cannot be empty"));
        }
        Self::load_optional(Some(ca_path), None, None)
    }

    /// Load optional TLS configuration from CA, client certificate, and private key paths.
    ///
    /// Empty paths are treated as unset:
    /// - all unset -> plaintext (`!is_tls_enabled()`)
    /// - CA only -> verifies server certificate without client [`Identity`]
    /// - CA + cert + key -> full mutual TLS (mTLS)
    /// - partial client cert/key or client cert/key without CA -> returns an error
    ///
    /// Note: rejecting `cert_path` XOR `key_path` or client credentials without `ca_path` is an
    /// intentional stricter validation than `client-go`'s `Security::ToTLSConfig` (which
    /// silently ignores partial client credentials or disables TLS when `ClusterSSLCA` is empty).
    /// `cluster-verify-cn` is not yet supported (`go-gap`).
    pub fn load_optional(
        ca_path: Option<&Path>,
        cert_path: Option<&Path>,
        key_path: Option<&Path>,
    ) -> Result<SecurityManager> {
        let normalize = |path: Option<&Path>| {
            path.filter(|p| !p.as_os_str().is_empty())
                .map(Path::to_path_buf)
        };
        let ca_path = normalize(ca_path);
        let cert_path = normalize(cert_path);
        let key_path = normalize(key_path);

        match (ca_path, cert_path, key_path) {
            (None, None, None) => Ok(SecurityManager::default()),
            (None, Some(_), _) | (None, _, Some(_)) => Err(internal_err!(
                "client certificate or private key cannot be configured without a CA certificate"
            )),
            (Some(_), Some(_), None) | (Some(_), None, Some(_)) => Err(internal_err!(
                "both client certificate and private key must be provided for mTLS"
            )),
            (Some(ca), None, None) => {
                check_pem_file("ca", &ca)?;
                Ok(SecurityManager {
                    ca_path: Some(ca),
                    cert_path: None,
                    key_path: None,
                    ..Default::default()
                })
            }
            (Some(ca), Some(cert), Some(key)) => {
                check_pem_file("ca", &ca)?;
                check_pem_file("certificate", &cert)?;
                check_pem_file("private key", &key)?;
                Ok(SecurityManager {
                    ca_path: Some(ca),
                    cert_path: Some(cert),
                    key_path: Some(key),
                    ..Default::default()
                })
            }
        }
    }

    /// Configure HTTP/2 keepalive ping interval and acknowledgement timeout on connections
    /// created by this manager.
    ///
    /// Keepalive pings are sent only when at least one stream is active (matching `client-go`
    /// `PermitWithoutStream: false`). Setting `time` to [`Duration::ZERO`] disables HTTP/2
    /// keepalive pings (a `client-rust` extension; `grpc-go`'s `WithKeepaliveParams` clamps
    /// `0` and values below `10s` to `10s`).
    ///
    /// `grpc-go` enforces a 10 s minimum keepalive interval (and PD's etcd gRPC server enforces
    /// `MinTime = 5s`), whereas `client-rust` allows smaller non-zero intervals (e.g. for
    /// tests) without silently clamping.
    #[must_use]
    pub fn with_keepalive(mut self, time: Duration, timeout: Duration) -> Self {
        self.keepalive_time = time;
        self.keepalive_timeout = timeout;
        self
    }

    /// Returns `true` if TLS is enabled (CA-only TLS or mTLS).
    pub fn is_tls_enabled(&self) -> bool {
        self.ca_path.is_some()
    }

    /// Returns `true` if a client certificate and private key are configured for mTLS.
    pub fn has_client_identity(&self) -> bool {
        self.cert_path.is_some() && self.key_path.is_some()
    }

    /// Returns the configured HTTP/2 keepalive ping interval (`Duration::ZERO` when disabled).
    pub fn keepalive_time(&self) -> Duration {
        self.keepalive_time
    }

    /// Returns the configured HTTP/2 keepalive acknowledgement timeout.
    pub fn keepalive_timeout(&self) -> Duration {
        self.keepalive_timeout
    }

    fn resolved_tcp_keepalive(&self) -> Option<Duration> {
        if !self.keepalive_time.is_zero() {
            // Unix socket TCP keepalive takes integer seconds (0 fails with EINVAL), whereas
            // HTTP/2 keepalive supports sub-second intervals.
            Some(self.keepalive_time.max(Duration::from_secs(1)))
        } else {
            Some(DEFAULT_GRPC_KEEPALIVE_TIME)
        }
    }

    /// Resolved Linux `TCP_USER_TIMEOUT` value matching `grpc-go`
    /// (`internal/transport/http2_client.go:270-275`).
    ///
    /// When HTTP/2 keepalive is enabled (`keepalive_time > 0`) and `keepalive_timeout > 0`,
    /// returns `Some(keepalive_timeout.max(1ms))`. When keepalive is disabled or
    /// `keepalive_timeout` is zero, returns `None` so the OS default (`0`) is left untouched.
    // go: client-go grpc-go/internal/transport.newHTTP2Client L2
    pub(crate) fn resolved_tcp_user_timeout(&self) -> Option<Duration> {
        if self.keepalive_time.is_zero() || self.keepalive_timeout.is_zero() {
            None
        } else {
            Some(self.keepalive_timeout.max(Duration::from_millis(1)))
        }
    }

    /// Connect to gRPC server using TLS connection. If TLS is not configured, use normal connection.
    pub async fn connect<Factory, Client>(
        &self,
        // env: Arc<Environment>,
        addr: &str,
        factory: Factory,
    ) -> Result<Client>
    where
        Factory: FnOnce(Channel) -> Client,
    {
        self.connect_inner(addr, None, factory).await
    }

    // go: client-go client.connArray.monitoredDial L3
    /// Connect with an explicit TCP connection timeout.
    pub(crate) async fn connect_with_timeout<Factory, Client>(
        &self,
        addr: &str,
        timeout: Duration,
        factory: Factory,
    ) -> Result<Client>
    where
        Factory: FnOnce(Channel) -> Client,
    {
        self.connect_inner(addr, Some(timeout), factory).await
    }

    async fn connect_inner<Factory, Client>(
        &self,
        addr: &str,
        timeout: Option<Duration>,
        factory: Factory,
    ) -> Result<Client>
    where
        Factory: FnOnce(Channel) -> Client,
    {
        info!(endpoint = addr; "connect to rpc server");
        let channel = self.build_endpoint(addr).await?;
        let channel = match timeout {
            Some(timeout) => channel.connect_timeout(timeout),
            None => channel,
        };
        let ch = self.connect_endpoint(channel, timeout).await?;

        Ok(factory(ch))
    }

    /// Always goes through `connect_with_connector`: tonic's plain `Endpoint::connect` applies the
    /// connect timeout to DNS and TCP only, so a peer that never answers the TLS handshake would
    /// hang the dial.
    async fn connect_endpoint(
        &self,
        endpoint: Endpoint,
        timeout: Option<Duration>,
    ) -> std::result::Result<Channel, tonic::transport::Error> {
        let connector = TcpConnector::new(
            self.resolved_tcp_keepalive(),
            timeout,
            self.resolved_tcp_user_timeout(),
        );
        endpoint.connect_with_connector(connector).await
    }

    pub(crate) async fn build_endpoint(&self, addr: &str) -> Result<Endpoint> {
        if self.is_tls_enabled() {
            self.tls_channel(addr).await
        } else {
            self.default_channel(addr).await
        }
    }

    // go: client-go config.Security.ToTLSConfig L2
    async fn tls_channel(&self, addr: &str) -> Result<Endpoint> {
        let materials = self.load_tls_materials().await?;
        let addr = "https://".to_string() + &SCHEME_REG.replace(addr, "");
        let builder = self.endpoint(addr)?;
        let mut tls = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(materials.ca));
        if let Some((cert, key)) = materials.identity {
            tls = tls.identity(Identity::from_pem(cert, key));
        }
        let builder = builder.tls_config(tls)?;
        Ok(builder)
    }

    pub(crate) async fn load_tls_materials(&self) -> Result<TlsMaterials> {
        let ca_path = self
            .ca_path
            .clone()
            .ok_or_else(|| internal_err!("TLS is not configured"))?;
        let client_pair = match (&self.cert_path, &self.key_path) {
            (Some(cert), Some(key)) => Some((cert.clone(), key.clone())),
            (None, None) => None,
            _ => {
                return Err(internal_err!(
                    "both client certificate and private key must be provided for mTLS"
                ));
            }
        };

        let materials = tokio::task::spawn_blocking(move || -> Result<TlsMaterials> {
            let ca = load_pem_file("ca", &ca_path)?;
            let identity = match client_pair {
                Some((cert_path, key_path)) => Some((
                    load_pem_file("certificate", &cert_path)?,
                    load_pem_file("private key", &key_path)?,
                )),
                None => None,
            };
            Ok(TlsMaterials { ca, identity })
        })
        .await??;
        Ok(materials)
    }

    async fn default_channel(&self, addr: &str) -> Result<Endpoint> {
        let addr = "http://".to_string() + &SCHEME_REG.replace(addr, "");
        self.endpoint(addr)
    }

    fn endpoint(&self, addr: String) -> Result<Endpoint> {
        let mut endpoint = Channel::from_shared(addr)?.tcp_keepalive(self.resolved_tcp_keepalive());
        if !self.keepalive_time.is_zero() {
            // Do NOT set `keep_alive_while_idle(true)`: rely on tonic/hyper's default `false`,
            // matching client-go (`PermitWithoutStream: false`) and PD's etcd gRPC enforcement
            // policy (`MinTime = 5s`, `PermitWithoutStream = false`), which otherwise sends
            // `GOAWAY ENHANCE_YOUR_CALM (too_many_pings)` on idle channels.
            endpoint = endpoint.http2_keep_alive_interval(self.keepalive_time);
            if !self.keepalive_timeout.is_zero() {
                endpoint = endpoint.keep_alive_timeout(self.keepalive_timeout);
            }
        }
        Ok(endpoint)
    }
}

mod tcp_connector {
    use std::future::Future;
    use std::io;
    use std::pin::Pin;
    use std::task::Context;
    use std::task::Poll;
    use std::time::Duration;

    use hyper_util::client::legacy::connect::HttpConnector;
    use hyper_util::rt::TokioIo;
    use tokio::net::TcpStream;
    use tonic::codegen::Service;
    use tonic::transport::Uri;

    /// Wraps hyper's `HttpConnector` to apply `TCP_USER_TIMEOUT` on every newly opened TCP
    /// socket (including reconnects), matching `grpc-go`'s `newHTTP2Client`
    /// (`internal/transport/http2_client.go:270-275`). Other platforms than Linux have no such
    /// option; there the socket is left as it is.
    #[derive(Clone)]
    pub(super) struct TcpConnector {
        inner: HttpConnector,
        tcp_user_timeout: Option<Duration>,
    }

    impl TcpConnector {
        pub(super) fn new(
            tcp_keepalive: Option<Duration>,
            connect_timeout: Option<Duration>,
            tcp_user_timeout: Option<Duration>,
        ) -> Self {
            // Mirror `tonic::transport::Endpoint::connect` defaults (`tcp_nodelay = true`, matching
            // Go's `net.Dial` default) so DNS resolution, non-HTTP URI handling (`https://`),
            // TCP_NODELAY, TCP keepalive, and connect timeout match.
            let mut inner = HttpConnector::new();
            inner.enforce_http(false);
            inner.set_nodelay(true);
            inner.set_keepalive(tcp_keepalive);
            inner.set_connect_timeout(connect_timeout);
            Self {
                inner,
                tcp_user_timeout,
            }
        }
    }

    // go: client-go grpc-go/internal/syscall.SetTCPUserTimeout L1
    #[cfg(any(target_os = "linux", target_os = "android"))]
    fn apply_tcp_user_timeout(stream: &TcpStream, timeout: Duration) -> io::Result<()> {
        socket2::SockRef::from(stream).set_tcp_user_timeout(Some(timeout))
    }

    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    fn apply_tcp_user_timeout(_stream: &TcpStream, _timeout: Duration) -> io::Result<()> {
        Ok(())
    }

    impl Service<Uri> for TcpConnector {
        type Response = TokioIo<TcpStream>;
        type Error = Box<dyn std::error::Error + Send + Sync>;
        type Future =
            Pin<Box<dyn Future<Output = std::result::Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(
            &mut self,
            cx: &mut Context<'_>,
        ) -> Poll<std::result::Result<(), Self::Error>> {
            self.inner.poll_ready(cx).map_err(Into::into)
        }

        // go: client-go grpc-go/internal/transport.newHTTP2Client L2
        fn call(&mut self, dst: Uri) -> Self::Future {
            let fut = self.inner.call(dst);
            let tcp_user_timeout = self.tcp_user_timeout;
            Box::pin(async move {
                let io = fut.await?;
                if let Some(timeout) = tcp_user_timeout {
                    apply_tcp_user_timeout(io.inner(), timeout).map_err(|err| {
                        io::Error::new(
                            err.kind(),
                            format!("failed to set TCP_USER_TIMEOUT={timeout:?}: {err}"),
                        )
                    })?;
                }
                Ok(io)
            })
        }
    }
}

use tcp_connector::TcpConnector;

#[cfg(test)]
pub(crate) mod tests {
    use std::convert::Infallible;
    use std::fs::File;
    use std::io::Write;
    use std::path::PathBuf;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use std::task::Context;
    use std::task::Poll;

    use futures::future;
    use tempfile;
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tonic::codegen::http;
    use tonic::codegen::Body;
    use tonic::codegen::BoxFuture;
    use tonic::codegen::Service;
    use tonic::codegen::StdError;
    use tonic::server::NamedService;
    use tonic::server::UnaryService;
    use tonic::transport::server::TcpIncoming;
    use tonic::transport::Server;
    use tonic::transport::ServerTlsConfig;
    use tonic::Status;

    use super::*;
    use crate::proto::kvrpcpb;
    use crate::proto::tikvpb::tikv_client::TikvClient;

    // Self-signed test ECDSA P-256 PKI (valid 2026..2126) with server SAN `DNS:localhost, IP:127.0.0.1`.
    pub(crate) const TEST_CA_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----\n\
MIIBejCCASCgAwIBAgIUVkz7jtydEQnk+jGBnhHCFyvTgxkwCgYIKoZIzj0EAwIw\n\
GjEYMBYGA1UEAwwPVGVzdCBDbHVzdGVyIENBMCAXDTI2MTIwMTA5NTQ1MFoYDzIx\n\
MjYxMTA3MDk1NDUwWjAaMRgwFgYDVQQDDA9UZXN0IENsdXN0ZXIgQ0EwWTATBgcq\n\
hkjOPQIBBggqhkjOPQMBBwNCAAQiw+nXqzGzij4OkWk2nQh8y1XuWlIEPcAsOFGO\n\
eG4s+oP2B/GirIeohrTFRDA3RTv8K4Q+TO2QvagaxAnKlVTso0IwQDAPBgNVHRMB\n\
Af8EBTADAQH/MA4GA1UdDwEB/wQEAwIBBjAdBgNVHQ4EFgQUExznamH7EnbGM7tA\n\
kMkOmHa5YvswCgYIKoZIzj0EAwIDSAAwRQIgC3mYk+Z5J+8pHZlACMb6i1/87/Th\n\
BtqpvRfaBcz6qBgCIQCqJ+bzMh4NXDyiEU0ybgYJaISIhLB4isY/PDmhWvkUZQ==\n\
-----END CERTIFICATE-----\n";

    pub(crate) const TEST_SERVER_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----\n\
MIIBwjCCAWigAwIBAgIUbZNYdvIP1scA3J2LQum4LwGIbiQwCgYIKoZIzj0EAwIw\n\
GjEYMBYGA1UEAwwPVGVzdCBDbHVzdGVyIENBMCAXDTI2MTIwMTA5NTQ1MFoYDzIx\n\
MjYxMTA3MDk1NDUwWjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIB\n\
BggqhkjOPQMBBwNCAARo29Rbi4w+4CQ98wQvb32/ZKicf9qGYiBr14mhzhV/KbVH\n\
s2G4bCdHwIuTi+c6Fc2Xovw4ad/fwsT8C7vEdKCno4GPMIGMMAkGA1UdEwQCMAAw\n\
DgYDVR0PAQH/BAQDAgWgMBMGA1UdJQQMMAoGCCsGAQUFBwMBMBoGA1UdEQQTMBGC\n\
CWxvY2FsaG9zdIcEfwAAATAdBgNVHQ4EFgQU0Z7cjKWFAuD8dURcdzKG/XShsp4w\n\
HwYDVR0jBBgwFoAUExznamH7EnbGM7tAkMkOmHa5YvswCgYIKoZIzj0EAwIDSAAw\n\
RQIgUWTY1kapAgycdh/VlS0cuFXDuLBY8TwTHZqMLrwrVs8CIQDKzq73Sw9bJt4M\n\
HIUkJ5gonDXabW5UKZ4p0TVID2/V/g==\n\
-----END CERTIFICATE-----\n";

    pub(crate) const TEST_SERVER_KEY_PEM: &str = "\
-----BEGIN PRIVATE KEY-----\n\
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgPUc6OZbeX1HxEWcP\n\
HueAXk7lNH/MhBuDfGmFgd+8uEChRANCAARo29Rbi4w+4CQ98wQvb32/ZKicf9qG\n\
YiBr14mhzhV/KbVHs2G4bCdHwIuTi+c6Fc2Xovw4ad/fwsT8C7vEdKCn\n\
-----END PRIVATE KEY-----\n";

    pub(crate) const TEST_CLIENT_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----\n\
MIIBpzCCAUygAwIBAgIUbZNYdvIP1scA3J2LQum4LwGIbiUwCgYIKoZIzj0EAwIw\n\
GjEYMBYGA1UEAwwPVGVzdCBDbHVzdGVyIENBMCAXDTI2MTIwMTA5NTQ1MFoYDzIx\n\
MjYxMTA3MDk1NDUwWjAWMRQwEgYDVQQDDAt0ZXN0LWNsaWVudDBZMBMGByqGSM49\n\
AgEGCCqGSM49AwEHA0IABMa0Kvkm7BlecVaJC58b64RypOdSVFIAZcZ2pvWtYztl\n\
JbGFMWnWR5JIEO5GfNrqrSjuZGg6PIkVse6iBCalPkOjcjBwMAkGA1UdEwQCMAAw\n\
DgYDVR0PAQH/BAQDAgeAMBMGA1UdJQQMMAoGCCsGAQUFBwMCMB0GA1UdDgQWBBRt\n\
bQDc87XNB3o8UL4RvlqUtXwk1DAfBgNVHSMEGDAWgBQTHOdqYfsSdsYzu0CQyQ6Y\n\
drli+zAKBggqhkjOPQQDAgNJADBGAiEA5tkVZZdjJ+7OsOjHYcgdSKNreFkv0L7I\n\
T7oQsVQf/OsCIQDddAxTmd1cWRKSvk13VVGW37usIT1BZq79plXA5FHv4g==\n\
-----END CERTIFICATE-----\n";

    pub(crate) const TEST_CLIENT_KEY_PEM: &str = "\
-----BEGIN PRIVATE KEY-----\n\
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgvFVihbrcEk1Dh80Q\n\
cFswqhlXcuUBw5oX8X9bQtS4JoGhRANCAATGtCr5JuwZXnFWiQufG+uEcqTnUlRS\n\
AGXGdqb1rWM7ZSWxhTFp1keSSBDuRnza6q0o7mRoOjyJFbHuogQmpT5D\n\
-----END PRIVATE KEY-----\n";

    const TEST_UNTRUSTED_CA_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----\n\
MIIBdTCCARqgAwIBAgIUMDJvkG53N9JHwC28zku4HUQOvjgwCgYIKoZIzj0EAwIw\n\
FzEVMBMGA1UEAwwMVW50cnVzdGVkIENBMCAXDTI2MTIwMTA5NTQ1MFoYDzIxMjYx\n\
MTA3MDk1NDUwWjAXMRUwEwYDVQQDDAxVbnRydXN0ZWQgQ0EwWTATBgcqhkjOPQIB\n\
BggqhkjOPQMBBwNCAARy6G2hsmLp4rH9t7e2jH0kokUbc4ot3OT9ZKyKTYcSYEqt\n\
Ky+ip9AE51fABlHo6vNLOTGDcweT3RjYbEfFqPUjo0IwQDAPBgNVHRMBAf8EBTAD\n\
AQH/MA4GA1UdDwEB/wQEAwIBBjAdBgNVHQ4EFgQUzopFzC4viG7wkwfXJZOBKYhN\n\
O3swCgYIKoZIzj0EAwIDSQAwRgIhAPCh+k60J6jcVSyfiwGwj3S/jweTfufbL3fy\n\
rf5F4Z/CAiEA9gfbYL9s+MyPxpJH5L7NlWWDt5OHvlSMHXsdV7Zrr+8=\n\
-----END CERTIFICATE-----\n";

    const TEST_UNTRUSTED_CLIENT_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----\n\
MIIBojCCAUmgAwIBAgIUHNiuFGJ5pbLa6sc9WRhqBbjeS0IwCgYIKoZIzj0EAwIw\n\
FzEVMBMGA1UEAwwMVW50cnVzdGVkIENBMCAXDTI2MTIwMTA5NTQ1MFoYDzIxMjYx\n\
MTA3MDk1NDUwWjAWMRQwEgYDVQQDDAt0ZXN0LWNsaWVudDBZMBMGByqGSM49AgEG\n\
CCqGSM49AwEHA0IABA0LEPR4VuJLbNb1jNN7DmAKCwnk06v3JcqVs28lg301dFNK\n\
LowXgPM6yeWKYrzbmdv0hJ7abmX0K1EjsCmkmiSjcjBwMAkGA1UdEwQCMAAwDgYD\n\
VR0PAQH/BAQDAgeAMBMGA1UdJQQMMAoGCCsGAQUFBwMCMB0GA1UdDgQWBBTBqtVy\n\
d6+F0dEPkoX+kql7iing4zAfBgNVHSMEGDAWgBTOikXMLi+IbvCTB9clk4EpiE07\n\
ezAKBggqhkjOPQQDAgNHADBEAiA/4RQGzIb8yoz1m3rX7kaNpkV8lHkfyNtG+32I\n\
PC0C+wIgcg90BRoJrbT0KRqrdIHbVduxnVxoerNCMOpuUtesLXY=\n\
-----END CERTIFICATE-----\n";

    const TEST_UNTRUSTED_CLIENT_KEY_PEM: &str = "\
-----BEGIN PRIVATE KEY-----\n\
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgMj2vfrg3C32tRsFZ\n\
EkFsaQotzo1r/vSpyP0KcVW/zUmhRANCAAQNCxD0eFbiS2zW9YzTew5gCgsJ5NOr\n\
9yXKlbNvJYN9NXRTSi6MF4DzOsnlimK825nb9ISe2m5l9CtRI7AppJok\n\
-----END PRIVATE KEY-----\n";

    #[tokio::test]
    async fn test_security() {
        let temp = tempfile::tempdir().unwrap();
        let example_ca = temp.path().join("ca");
        let example_cert = temp.path().join("cert");
        let example_pem = temp.path().join("key");
        for (id, f) in [&example_ca, &example_cert, &example_pem]
            .iter()
            .enumerate()
        {
            File::create(f).unwrap().write_all(&[id as u8]).unwrap();
        }
        let cert_path: PathBuf = format!("{}", example_cert.display()).into();
        let key_path: PathBuf = format!("{}", example_pem.display()).into();
        let ca_path: PathBuf = format!("{}", example_ca.display()).into();
        let mgr = SecurityManager::load(ca_path, cert_path, &key_path).unwrap();
        assert!(mgr.is_tls_enabled());
        assert!(mgr.has_client_identity());
        let materials = mgr.load_tls_materials().await.unwrap();
        assert_eq!(materials.ca, vec![0]);
        assert_eq!(materials.identity, Some((vec![1], vec![2])));
    }

    #[tokio::test]
    async fn test_security_reload() {
        let temp = tempfile::tempdir().unwrap();
        let example_ca = temp.path().join("ca");
        let example_cert = temp.path().join("cert");
        let example_pem = temp.path().join("key");
        for (id, f) in [&example_ca, &example_cert, &example_pem]
            .iter()
            .enumerate()
        {
            File::create(f).unwrap().write_all(&[id as u8]).unwrap();
        }

        let mgr = SecurityManager::load(&example_ca, &example_cert, &example_pem).unwrap();
        let first = mgr.load_tls_materials().await.unwrap();

        File::create(&example_ca)
            .unwrap()
            .write_all(&[9, 9])
            .unwrap();
        File::create(&example_cert)
            .unwrap()
            .write_all(&[8, 8, 8])
            .unwrap();
        File::create(&example_pem)
            .unwrap()
            .write_all(&[7, 7, 7, 7])
            .unwrap();

        let second = mgr.load_tls_materials().await.unwrap();
        assert_ne!(first, second);
        assert_eq!(second.ca, vec![9, 9]);
        assert_eq!(second.identity, Some((vec![8, 8, 8], vec![7, 7, 7, 7])));
    }

    #[tokio::test]
    async fn test_security_ca_only_and_plaintext_variants() {
        let default_mgr = SecurityManager::default();
        assert!(!default_mgr.is_tls_enabled());
        assert!(!default_mgr.has_client_identity());
        assert_eq!(default_mgr.keepalive_time(), Duration::from_secs(10));
        assert_eq!(default_mgr.keepalive_timeout(), Duration::from_secs(3));

        let empty_load = SecurityManager::load("", "", "").unwrap();
        assert!(!empty_load.is_tls_enabled());
        assert!(!empty_load.has_client_identity());

        let empty_opt = SecurityManager::load_optional(None, None, None).unwrap();
        assert!(!empty_opt.is_tls_enabled());

        let empty_opt_paths = SecurityManager::load_optional(
            Some(Path::new("")),
            Some(Path::new("")),
            Some(Path::new("")),
        )
        .unwrap();
        assert!(!empty_opt_paths.is_tls_enabled());

        let temp = tempfile::tempdir().unwrap();
        let ca_path = temp.path().join("ca.pem");
        std::fs::write(&ca_path, TEST_CA_CERT_PEM).unwrap();

        let via_load = SecurityManager::load(&ca_path, "", "").unwrap();
        assert!(via_load.is_tls_enabled());
        assert!(!via_load.has_client_identity());
        let materials = via_load.load_tls_materials().await.unwrap();
        assert_eq!(materials.ca, TEST_CA_CERT_PEM.as_bytes());
        assert_eq!(materials.identity, None);

        let via_ca_only = SecurityManager::load_ca_only(&ca_path).unwrap();
        assert!(via_ca_only.is_tls_enabled());
        assert!(!via_ca_only.has_client_identity());
        assert_eq!(via_ca_only, via_load);

        let via_optional = SecurityManager::load_optional(Some(&ca_path), None, None).unwrap();
        assert_eq!(via_optional, via_load);
    }

    #[test]
    fn test_security_rejects_partial_or_missing_tls_paths() {
        let temp = tempfile::tempdir().unwrap();
        let ca_path = temp.path().join("ca.pem");
        let cert_path = temp.path().join("client.pem");
        let key_path = temp.path().join("client-key.pem");
        std::fs::write(&ca_path, TEST_CA_CERT_PEM).unwrap();
        std::fs::write(&cert_path, TEST_CLIENT_CERT_PEM).unwrap();
        std::fs::write(&key_path, TEST_CLIENT_KEY_PEM).unwrap();

        // Partial client credentials with CA.
        assert!(SecurityManager::load(&ca_path, &cert_path, "").is_err());
        assert!(SecurityManager::load(&ca_path, "", &key_path).is_err());
        assert!(SecurityManager::load_optional(Some(&ca_path), Some(&cert_path), None).is_err());
        assert!(SecurityManager::load_optional(Some(&ca_path), None, Some(&key_path)).is_err());

        // Client credentials without CA.
        assert!(SecurityManager::load("", &cert_path, &key_path).is_err());
        assert!(SecurityManager::load("", &cert_path, "").is_err());
        assert!(SecurityManager::load("", "", &key_path).is_err());
        assert!(SecurityManager::load_optional(None, Some(&cert_path), Some(&key_path)).is_err());

        // Empty CA in explicit CA-only loader, or unreadable files.
        assert!(SecurityManager::load_ca_only("").is_err());
        assert!(SecurityManager::load_ca_only(temp.path().join("missing-ca.pem")).is_err());
        assert!(
            SecurityManager::load(&ca_path, temp.path().join("missing-cert.pem"), &key_path)
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_endpoint_schemes_and_keepalive_variants() {
        let temp = tempfile::tempdir().unwrap();
        let ca_path = temp.path().join("ca.pem");
        let cert_path = temp.path().join("client.pem");
        let key_path = temp.path().join("client-key.pem");
        std::fs::write(&ca_path, TEST_CA_CERT_PEM).unwrap();
        std::fs::write(&cert_path, TEST_CLIENT_CERT_PEM).unwrap();
        std::fs::write(&key_path, TEST_CLIENT_KEY_PEM).unwrap();

        let plain_ep = SecurityManager::default()
            .build_endpoint("127.0.0.1:2379")
            .await
            .unwrap();
        assert_eq!(plain_ep.uri().scheme_str(), Some("http"));

        let ca_mgr = SecurityManager::load_ca_only(&ca_path).unwrap();
        let ca_ep = ca_mgr.build_endpoint("127.0.0.1:2379").await.unwrap();
        assert_eq!(ca_ep.uri().scheme_str(), Some("https"));
        let ca_rewritten_ep = ca_mgr
            .build_endpoint("http://127.0.0.1:2379")
            .await
            .unwrap();
        assert_eq!(ca_rewritten_ep.uri().scheme_str(), Some("https"));

        let mtls_mgr = SecurityManager::load(&ca_path, &cert_path, &key_path).unwrap();
        let mtls_ep = mtls_mgr.build_endpoint("127.0.0.1:2379").await.unwrap();
        assert_eq!(mtls_ep.uri().scheme_str(), Some("https"));

        // Keepalive enabled, disabled, and timeout=0 all build endpoints cleanly.
        let custom_ka = SecurityManager::default()
            .with_keepalive(Duration::from_secs(20), Duration::from_secs(5));
        assert_eq!(custom_ka.keepalive_time(), Duration::from_secs(20));
        assert_eq!(custom_ka.keepalive_timeout(), Duration::from_secs(5));
        assert!(custom_ka.build_endpoint("127.0.0.1:2379").await.is_ok());

        let disabled_ka =
            SecurityManager::default().with_keepalive(Duration::ZERO, Duration::from_secs(3));
        assert_eq!(disabled_ka.keepalive_time(), Duration::ZERO);
        assert!(disabled_ka.build_endpoint("127.0.0.1:2379").await.is_ok());

        let default_timeout_ka =
            SecurityManager::default().with_keepalive(Duration::from_millis(50), Duration::ZERO);
        assert!(default_timeout_ka
            .build_endpoint("127.0.0.1:2379")
            .await
            .is_ok());
    }

    #[derive(Clone, Default)]
    struct MockTikvGetService {
        calls: Arc<AtomicUsize>,
    }

    impl NamedService for MockTikvGetService {
        const NAME: &'static str = "tikvpb.Tikv";
    }

    struct GetSvc {
        calls: Arc<AtomicUsize>,
    }

    impl UnaryService<kvrpcpb::GetRequest> for GetSvc {
        type Response = kvrpcpb::GetResponse;
        type Future =
            future::Ready<std::result::Result<tonic::Response<kvrpcpb::GetResponse>, Status>>;

        fn call(&mut self, _req: tonic::Request<kvrpcpb::GetRequest>) -> Self::Future {
            self.calls.fetch_add(1, Ordering::SeqCst);
            future::ready(Ok(tonic::Response::new(kvrpcpb::GetResponse {
                value: b"tls-ok".to_vec(),
                ..Default::default()
            })))
        }
    }

    impl<B> Service<http::Request<B>> for MockTikvGetService
    where
        B: Body + Send + 'static,
        B::Error: Into<StdError> + Send + 'static,
    {
        type Response = http::Response<tonic::body::BoxBody>;
        type Error = Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::result::Result<(), Infallible>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: http::Request<B>) -> Self::Future {
            let calls = self.calls.clone();
            Box::pin(async move {
                let mut grpc = tonic::server::Grpc::new(tonic::codec::ProstCodec::default());
                Ok(grpc.unary(GetSvc { calls }, req).await)
            })
        }
    }

    async fn start_tls_server(tls: ServerTlsConfig) -> (u16, Arc<AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let svc = MockTikvGetService {
            calls: calls.clone(),
        };
        tokio::spawn(
            Server::builder()
                .tls_config(tls)
                .unwrap()
                .add_service(svc)
                .serve_with_incoming(incoming),
        );
        (port, calls)
    }

    #[tokio::test]
    async fn test_loopback_ca_only_tls_and_mtls_handshakes() {
        let temp = tempfile::tempdir().unwrap();
        let ca_path = temp.path().join("ca.pem");
        let other_ca_path = temp.path().join("other-ca.pem");
        let cli_cert_path = temp.path().join("cli.pem");
        let cli_key_path = temp.path().join("cli-key.pem");
        let other_cli_cert_path = temp.path().join("other-cli.pem");
        let other_cli_key_path = temp.path().join("other-cli-key.pem");
        std::fs::write(&ca_path, TEST_CA_CERT_PEM).unwrap();
        std::fs::write(&other_ca_path, TEST_UNTRUSTED_CA_CERT_PEM).unwrap();
        std::fs::write(&cli_cert_path, TEST_CLIENT_CERT_PEM).unwrap();
        std::fs::write(&cli_key_path, TEST_CLIENT_KEY_PEM).unwrap();
        std::fs::write(&other_cli_cert_path, TEST_UNTRUSTED_CLIENT_CERT_PEM).unwrap();
        std::fs::write(&other_cli_key_path, TEST_UNTRUSTED_CLIENT_KEY_PEM).unwrap();

        let srv_identity = Identity::from_pem(TEST_SERVER_CERT_PEM, TEST_SERVER_KEY_PEM);

        // 1. Server requiring NO client certificate (CA-only server TLS).
        let (port_ca_only, calls_ca_only) =
            start_tls_server(ServerTlsConfig::new().identity(srv_identity.clone())).await;

        let ca_mgr = SecurityManager::load_ca_only(&ca_path).unwrap();
        for addr in [
            format!("127.0.0.1:{port_ca_only}"),
            format!("localhost:{port_ca_only}"),
            format!("http://127.0.0.1:{port_ca_only}"),
            format!("https://127.0.0.1:{port_ca_only}"),
        ] {
            let mut client = ca_mgr
                .connect_with_timeout(&addr, Duration::from_secs(2), TikvClient::new)
                .await
                .unwrap();
            let resp = client.kv_get(kvrpcpb::GetRequest::default()).await.unwrap();
            assert_eq!(resp.into_inner().value, b"tls-ok");
        }
        assert_eq!(calls_ca_only.load(Ordering::SeqCst), 4);

        // Also works via SecurityManager::load(ca, "", "").
        let mut via_load = SecurityManager::load(&ca_path, "", "")
            .unwrap()
            .connect(&format!("127.0.0.1:{port_ca_only}"), TikvClient::new)
            .await
            .unwrap();
        let resp = via_load
            .kv_get(kvrpcpb::GetRequest::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().value, b"tls-ok");

        // Untrusted CA and plaintext fail to connect/verify server cert.
        let untrusted_ca_mgr = SecurityManager::load_ca_only(&other_ca_path).unwrap();
        assert!(untrusted_ca_mgr
            .connect(&format!("127.0.0.1:{port_ca_only}"), TikvClient::new)
            .await
            .is_err());
        let plaintext_against_tls: Result<()> = async {
            let mut c = SecurityManager::default()
                .connect(&format!("127.0.0.1:{port_ca_only}"), TikvClient::new)
                .await?;
            c.kv_get(kvrpcpb::GetRequest::default()).await?;
            Ok(())
        }
        .await;
        assert!(plaintext_against_tls.is_err());

        // 2. Server requiring client certificate (mTLS).
        let (port_mtls, calls_mtls) = start_tls_server(
            ServerTlsConfig::new()
                .identity(srv_identity)
                .client_ca_root(Certificate::from_pem(TEST_CA_CERT_PEM)),
        )
        .await;

        // Valid mTLS client succeeds.
        let mtls_mgr = SecurityManager::load(&ca_path, &cli_cert_path, &cli_key_path).unwrap();
        let mut mtls_client = mtls_mgr
            .connect(&format!("127.0.0.1:{port_mtls}"), TikvClient::new)
            .await
            .unwrap();
        let resp = mtls_client
            .kv_get(kvrpcpb::GetRequest::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().value, b"tls-ok");
        assert_eq!(calls_mtls.load(Ordering::SeqCst), 1);

        // CA-only client (no client cert) fails against mTLS server (either at handshake or on RPC).
        let ca_against_mtls: Result<()> = async {
            let mut c = ca_mgr
                .connect(&format!("127.0.0.1:{port_mtls}"), TikvClient::new)
                .await?;
            c.kv_get(kvrpcpb::GetRequest::default()).await?;
            Ok(())
        }
        .await;
        assert!(ca_against_mtls.is_err());

        // Client with cert signed by untrusted CA fails against mTLS server.
        let bad_cli_mgr =
            SecurityManager::load(&ca_path, &other_cli_cert_path, &other_cli_key_path).unwrap();
        let bad_cli_against_mtls: Result<()> = async {
            let mut c = bad_cli_mgr
                .connect(&format!("127.0.0.1:{port_mtls}"), TikvClient::new)
                .await?;
            c.kv_get(kvrpcpb::GetRequest::default()).await?;
            Ok(())
        }
        .await;
        assert!(bad_cli_against_mtls.is_err());
    }

    #[derive(Debug)]
    struct H2WireResult {
        pings_seen: usize,
        closed_by_peer: bool,
    }

    async fn spawn_h2_ping_observer(
        ack_pings: bool,
        observe_window: Duration,
    ) -> (String, tokio::task::JoinHandle<H2WireResult>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let handle = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut preface = [0u8; 24];
            sock.read_exact(&mut preface).await.unwrap();
            assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");

            // Send server SETTINGS frame so the HTTP/2 handshake completes.
            sock.write_all(&[0, 0, 0, 0x04, 0x00, 0, 0, 0, 0])
                .await
                .unwrap();

            let mut pings_seen = 0usize;
            let mut closed_by_peer = false;
            let deadline = tokio::time::Instant::now() + observe_window;

            loop {
                let mut hdr = [0u8; 9];
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match tokio::time::timeout(remaining, sock.read_exact(&mut hdr)).await {
                    Ok(Ok(_)) => {
                        let len = ((hdr[0] as usize) << 16)
                            | ((hdr[1] as usize) << 8)
                            | (hdr[2] as usize);
                        let frame_type = hdr[3];
                        let flags = hdr[4];
                        let mut payload = vec![0u8; len];
                        if len > 0 {
                            sock.read_exact(&mut payload).await.unwrap();
                        }
                        if frame_type == 0x04 && (flags & 0x01) == 0 {
                            // ACK client SETTINGS.
                            sock.write_all(&[0, 0, 0, 0x04, 0x01, 0, 0, 0, 0])
                                .await
                                .unwrap();
                        } else if frame_type == 0x06 && (flags & 0x01) == 0 {
                            pings_seen += 1;
                            if ack_pings {
                                let mut ack = [0, 0, 8, 0x06, 0x01, 0, 0, 0, 0];
                                ack[2] = payload.len() as u8;
                                sock.write_all(&ack).await.unwrap();
                                sock.write_all(&payload).await.unwrap();
                            }
                        }
                    }
                    Ok(Err(_)) => {
                        closed_by_peer = true;
                        break;
                    }
                    Err(_) => break,
                }
            }

            H2WireResult {
                pings_seen,
                closed_by_peer,
            }
        });
        (addr, handle)
    }

    #[tokio::test]
    async fn test_http2_keepalive_wire_behavior_active_idle_and_disabled() {
        // 1. Idle connection (no active stream) with keepalive enabled: sends 0 HTTP/2 PING
        //    frames (matches `client-go` `PermitWithoutStream: false` and PD's etcd policy).
        let (addr, server) = spawn_h2_ping_observer(false, Duration::from_millis(140)).await;
        let mgr = SecurityManager::default()
            .with_keepalive(Duration::from_millis(30), Duration::from_millis(50));
        let _ch = mgr.connect(&addr, |ch| ch).await.unwrap();
        let res = server.await.unwrap();
        assert_eq!(
            res.pings_seen, 0,
            "expected no HTTP/2 PING frames on idle connection without active streams, saw {:?}",
            res
        );
        assert!(
            !res.closed_by_peer,
            "idle connection should stay open when no keepalive PINGs are sent: {:?}",
            res
        );

        // 2. Active in-flight stream with keepalive enabled and unacknowledged PINGs: sends PING
        //    and closes the connection once `keep_alive_timeout` elapses.
        let (addr, server) = spawn_h2_ping_observer(false, Duration::from_millis(400)).await;
        let mgr = SecurityManager::default()
            .with_keepalive(Duration::from_millis(30), Duration::from_millis(60));
        let ch = mgr.connect(&addr, |ch| ch).await.unwrap();
        let rpc = tokio::spawn(async move {
            let mut client = TikvClient::new(ch);
            client.kv_get(kvrpcpb::GetRequest::default()).await
        });
        let res = server.await.unwrap();
        assert!(
            res.pings_seen >= 1,
            "expected at least 1 HTTP/2 PING frame on active stream, saw {:?}",
            res
        );
        assert!(
            res.closed_by_peer,
            "expected client to close connection after unacknowledged PING timeout: {:?}",
            res
        );
        assert!(
            rpc.await.unwrap().is_err(),
            "in-flight RPC should fail after keepalive timeout closes connection"
        );

        // 3. Active in-flight stream with ACKed PINGs: keeps connection open across multiple pings.
        let (addr, server) = spawn_h2_ping_observer(true, Duration::from_millis(140)).await;
        let mgr = SecurityManager::default()
            .with_keepalive(Duration::from_millis(30), Duration::from_millis(60));
        let ch = mgr.connect(&addr, |ch| ch).await.unwrap();
        let rpc = tokio::spawn(async move {
            let mut client = TikvClient::new(ch);
            client.kv_get(kvrpcpb::GetRequest::default()).await
        });
        let res = server.await.unwrap();
        assert!(
            res.pings_seen >= 2,
            "expected >= 2 periodic HTTP/2 PING frames on active stream when ACKed, saw {:?}",
            res
        );
        assert!(
            !res.closed_by_peer,
            "connection should stay open while PINGs are ACKed: {:?}",
            res
        );
        let _ = rpc.await;

        // 4. Disabled keepalive (`Duration::ZERO`): sends 0 HTTP/2 PING frames even with an
        //    active in-flight stream.
        let (addr, server) = spawn_h2_ping_observer(false, Duration::from_millis(120)).await;
        let mgr =
            SecurityManager::default().with_keepalive(Duration::ZERO, Duration::from_millis(30));
        let ch = mgr.connect(&addr, |ch| ch).await.unwrap();
        let rpc = tokio::spawn(async move {
            let mut client = TikvClient::new(ch);
            client.kv_get(kvrpcpb::GetRequest::default()).await
        });
        let res = server.await.unwrap();
        assert_eq!(
            res.pings_seen, 0,
            "expected no HTTP/2 PING frames when keepalive_time is ZERO, saw {:?}",
            res
        );
        assert!(
            !res.closed_by_peer,
            "connection should stay open when HTTP/2 keepalive is disabled: {:?}",
            res
        );
        let _ = rpc.await;
    }

    #[test]
    fn test_resolved_tcp_user_timeout() {
        let default_mgr = SecurityManager::default();
        assert_eq!(
            default_mgr.resolved_tcp_user_timeout(),
            Some(DEFAULT_GRPC_KEEPALIVE_TIMEOUT)
        );

        let custom_mgr = SecurityManager::default()
            .with_keepalive(Duration::from_secs(10), Duration::from_millis(750));
        assert_eq!(
            custom_mgr.resolved_tcp_user_timeout(),
            Some(Duration::from_millis(750))
        );

        let sub_ms_mgr = SecurityManager::default()
            .with_keepalive(Duration::from_secs(1), Duration::from_micros(500));
        assert_eq!(
            sub_ms_mgr.resolved_tcp_user_timeout(),
            Some(Duration::from_millis(1))
        );

        let disabled_time =
            SecurityManager::default().with_keepalive(Duration::ZERO, Duration::from_secs(3));
        assert_eq!(disabled_time.resolved_tcp_user_timeout(), None);

        let disabled_timeout =
            SecurityManager::default().with_keepalive(Duration::from_secs(10), Duration::ZERO);
        assert_eq!(disabled_timeout.resolved_tcp_user_timeout(), None);
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[tokio::test]
    async fn test_linux_tcp_user_timeout_socket_option() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept = tokio::spawn(async move {
            let mut held = Vec::new();
            for _ in 0..3 {
                let (stream, _) = listener.accept().await.unwrap();
                held.push(stream);
            }
            held
        });

        let uri: tonic::transport::Uri = format!("http://{addr}").parse().unwrap();

        // 1. Default keepalive timeout (3 s) sets kernel TCP_USER_TIMEOUT = 3000 ms and
        //    preserves tonic/Go's TCP_NODELAY = true default.
        let mut conn_3s = TcpConnector::new(
            Some(DEFAULT_GRPC_KEEPALIVE_TIME),
            Some(Duration::from_secs(5)),
            Some(DEFAULT_GRPC_KEEPALIVE_TIMEOUT),
        );
        future::poll_fn(|cx| conn_3s.poll_ready(cx)).await.unwrap();
        let io_3s = conn_3s.call(uri.clone()).await.unwrap();
        assert!(
            io_3s.inner().nodelay().unwrap(),
            "TCP_NODELAY must remain enabled to match tonic::Endpoint and Go net.Dial defaults"
        );
        assert_eq!(
            socket2::SockRef::from(io_3s.inner())
                .tcp_user_timeout()
                .unwrap(),
            Some(Duration::from_secs(3))
        );

        // 2. Custom timeout (750 ms) sets kernel TCP_USER_TIMEOUT = 750 ms.
        let mut conn_custom = TcpConnector::new(
            Some(Duration::from_secs(1)),
            None,
            Some(Duration::from_millis(750)),
        );
        future::poll_fn(|cx| conn_custom.poll_ready(cx))
            .await
            .unwrap();
        let io_custom = conn_custom.call(uri.clone()).await.unwrap();
        assert_eq!(
            socket2::SockRef::from(io_custom.inner())
                .tcp_user_timeout()
                .unwrap(),
            Some(Duration::from_millis(750))
        );

        // 3. Disabled (`None`) leaves kernel TCP_USER_TIMEOUT unset (`None` / 0 ms).
        let mut conn_none = TcpConnector::new(Some(DEFAULT_GRPC_KEEPALIVE_TIME), None, None);
        future::poll_fn(|cx| conn_none.poll_ready(cx))
            .await
            .unwrap();
        let io_none = conn_none.call(uri).await.unwrap();
        assert_eq!(
            socket2::SockRef::from(io_none.inner())
                .tcp_user_timeout()
                .unwrap(),
            None
        );

        drop((io_3s, io_custom, io_none));
        let _ = accept.await.unwrap();
    }

    /// A peer that accepts the connection and never answers the TLS handshake must not hold the
    /// dial longer than its timeout, with the TCP user timeout on or off.
    #[tokio::test]
    async fn test_connect_timeout_bounds_tls_handshake() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let stalled = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let ca_path = dir.path().join("ca.pem");
        std::fs::write(&ca_path, TEST_CA_CERT_PEM).unwrap();

        let with_user_timeout = SecurityManager::load_ca_only(&ca_path).unwrap();
        assert!(with_user_timeout.resolved_tcp_user_timeout().is_some());
        let without_user_timeout = SecurityManager::load_ca_only(&ca_path)
            .unwrap()
            .with_keepalive(Duration::ZERO, Duration::ZERO);
        assert!(without_user_timeout.resolved_tcp_user_timeout().is_none());

        for mgr in [with_user_timeout, without_user_timeout] {
            let user_timeout = mgr.resolved_tcp_user_timeout();
            let dial = mgr.connect_with_timeout(&addr, Duration::from_millis(200), TikvClient::new);
            let res = tokio::time::timeout(Duration::from_secs(3), dial)
                .await
                .unwrap_or_else(|_| panic!("the dial hangs, TCP user timeout {user_timeout:?}"));
            assert!(res.is_err());
        }
        stalled.abort();
    }
}
