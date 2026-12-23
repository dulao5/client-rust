// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Independent pure-Rust HTTP/1.1 + rustls client for diagnostic APIs (`DiagClient`).
//!
//! Deliberately isolated from `SafeTsCache`'s single-slot [`super::http::PdHttpClient`]:
//! - pools keep-alive connections **per target address** (bounded) so multi-host diagnostic
//!   queries (e.g. `CLUSTER_INFO`, `CLUSTER_CONFIG`, `TIDB_HOT_REGIONS_HISTORY`) never evict
//!   `SafeTsCache`'s periodic keep-alive connection or reset its TLS config cache;
//! - uses `http_body_util::Full<Bytes>` so `GET` requests can carry JSON bodies (e.g.
//!   `/pd/api/v1/hotspot/regions/history`) and arbitrary custom headers (e.g.
//!   `PD-Allow-follower-handle: true`);
//! - imposes no 16 MiB response body limit (matching Go's diagnostic HTTP client for large
//!   `/pd/api/v1/regions` responses);
//! - returns `(status_code, body)` for any HTTP response (including non-200 statuses such as
//!   404 on `/pd/api/v2/ms/members/*`) instead of converting non-200 into an error.

use std::collections::HashMap;
use std::io::Cursor;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use http::header;
use http::header::HeaderName;
use http::header::HeaderValue;
use http::Method;
use http::Request;
use http::StatusCode;
use http::Uri;
use http_body_util::BodyExt;
use http_body_util::Full;
use hyper::body::Bytes;
use hyper_util::rt::TokioIo;
use log::debug;
use rustls_pki_types::ServerName;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use crate::common::security::SecurityManager;
use crate::Error;
use crate::Result;

const X_CALLER_ID_HEADER: &str = "X-Caller-ID";
const DEFAULT_CALLER_ID: &str = "client-rust";
const MAX_CACHED_CONNS: usize = 64;
/// Matches Go `http.DefaultTransport.IdleConnTimeout` (90s) so connections silently dropped
/// by NAT/firewalls are not reused indefinitely.
const IDLE_CONN_TIMEOUT: Duration = Duration::from_secs(90);

struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct CachedDiagConn {
    sender: hyper::client::conn::http1::SendRequest<Full<Bytes>>,
    local_addr: Option<SocketAddr>,
    remote_addr: Option<SocketAddr>,
    last_used: tokio::time::Instant,
    _conn_guard: AbortOnDrop,
}

/// Independent per-address HTTP/1.1 + rustls client used exclusively by [`crate::DiagClient`].
pub(crate) struct DiagHttpClient {
    conns: tokio::sync::Mutex<HashMap<String, CachedDiagConn>>,
    tls_config: tokio::sync::Mutex<Option<Arc<rustls::ClientConfig>>>,
    idle_conn_timeout: Duration,
}

impl Default for DiagHttpClient {
    fn default() -> Self {
        Self {
            conns: tokio::sync::Mutex::new(HashMap::new()),
            tls_config: tokio::sync::Mutex::new(None),
            idle_conn_timeout: IDLE_CONN_TIMEOUT,
        }
    }
}

impl DiagHttpClient {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    #[cfg(test)]
    fn with_idle_timeout(idle_conn_timeout: Duration) -> Self {
        Self {
            idle_conn_timeout,
            ..Self::default()
        }
    }

    /// Execute an HTTP/1.1 `GET` against PD endpoints (`urls` ordered leader-first, then
    /// followers).
    ///
    /// Returns `Ok((status, body))` immediately for any non-5xx HTTP response (e.g. `200`, `400`,
    /// `403`, `404`). On transport errors or 5xx responses, fails over to the remaining URLs
    /// within the shared `timeout` budget. If all URLs fail, returns the last 5xx HTTP response
    /// if one was received, otherwise the last transport/timeout error.
    pub(crate) async fn pd_http_get(
        &self,
        urls: &[String],
        path: &str,
        headers: &[(&str, &str)],
        body: Option<&[u8]>,
        security_mgr: &SecurityManager,
        timeout: Duration,
    ) -> Result<(u16, Vec<u8>)> {
        if urls.is_empty() {
            return Err(Error::PdClientError(
                "no PD HTTP endpoints available".to_owned(),
            ));
        }

        let path_and_query = normalize_path(path);
        let deadline = tokio::time::Instant::now() + timeout;
        let mut last_5xx: Option<(u16, Vec<u8>)> = None;
        let mut last_err: Option<Error> = None;

        for (idx, raw_url) in urls.iter().enumerate() {
            if idx > 0 && tokio::time::Instant::now() >= deadline {
                break;
            }
            match self
                .http_get_node_with_deadline(
                    raw_url,
                    &path_and_query,
                    headers,
                    body,
                    security_mgr,
                    deadline,
                )
                .await
            {
                Ok((status, resp_body)) if status < 500 => return Ok((status, resp_body)),
                Ok((status, resp_body)) => {
                    last_5xx = Some((status, resp_body));
                }
                Err(err) => {
                    last_err = Some(err);
                }
            }
        }

        if let Some(resp) = last_5xx {
            return Ok(resp);
        }
        Err(last_err.unwrap_or_else(|| {
            Error::PdClientError(format!(
                "PD diagnostic HTTP GET '{path_and_query}' failed across all endpoints"
            ))
        }))
    }

    /// Execute an HTTP/1.1 `GET` directly against a single node address (`host:port` or
    /// `http(s)://host:port`) without failing over to other hosts.
    pub(crate) async fn http_get_node(
        &self,
        addr: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: Option<&[u8]>,
        security_mgr: &SecurityManager,
        timeout: Duration,
    ) -> Result<(u16, Vec<u8>)> {
        let path_and_query = normalize_path(path);
        let deadline = tokio::time::Instant::now() + timeout;
        self.http_get_node_with_deadline(
            addr,
            &path_and_query,
            headers,
            body,
            security_mgr,
            deadline,
        )
        .await
    }

    async fn http_get_node_with_deadline(
        &self,
        addr: &str,
        path_and_query: &str,
        headers: &[(&str, &str)],
        body: Option<&[u8]>,
        security_mgr: &SecurityManager,
        deadline: tokio::time::Instant,
    ) -> Result<(u16, Vec<u8>)> {
        let uri = normalize_node_url(addr, security_mgr.is_tls_enabled())?;
        let authority = uri.authority().ok_or_else(|| {
            Error::PdClientError(format!("diagnostic HTTP URL '{uri}' missing authority"))
        })?;
        let target_key = uri.to_string();

        // 1. Fast path: reuse an open keep-alive HTTP/1.1 connection for this exact address.
        if let Some(cached) = self.take_cached_conn(&target_key).await {
            let req = build_diag_get_request(path_and_query, authority.as_str(), headers, body)?;
            let url = format_request_url(&uri, path_and_query);
            match execute_on_conn_until_deadline(cached, req, &url, deadline).await {
                Ok((status, resp_body, reusable)) => {
                    if let Some(conn) = reusable {
                        self.put_cached_conn(target_key, conn).await;
                    }
                    return Ok((status.as_u16(), resp_body));
                }
                Err(err) => {
                    debug!(
                        url = target_key.as_str(),
                        error:% = err;
                        "[diag-http] cached HTTP/1.1 connection failed; dialing fresh connection"
                    );
                    if tokio::time::Instant::now() >= deadline {
                        return Err(err);
                    }
                }
            }
        }

        // 2. Cold / retry path: dial a fresh TCP (and optional rustls TLS) connection.
        let tls_config = self.get_tls_config(security_mgr).await?;
        let req = build_diag_get_request(path_and_query, authority.as_str(), headers, body)?;
        let (status, resp_body, reusable) = self
            .dial_and_execute_http1(&uri, req, tls_config, deadline)
            .await?;
        if let Some(conn) = reusable {
            self.put_cached_conn(target_key, conn).await;
        }
        Ok((status.as_u16(), resp_body))
    }

    async fn get_tls_config(
        &self,
        security_mgr: &SecurityManager,
    ) -> Result<Option<Arc<rustls::ClientConfig>>> {
        if !security_mgr.is_tls_enabled() {
            return Ok(None);
        }
        if let Some(cfg) = self.tls_config.lock().await.as_ref() {
            return Ok(Some(Arc::clone(cfg)));
        }
        let cfg = build_rustls_config(security_mgr).await?;
        *self.tls_config.lock().await = Some(Arc::clone(&cfg));
        Ok(Some(cfg))
    }

    async fn take_cached_conn(&self, target_key: &str) -> Option<CachedDiagConn> {
        let mut guard = self.conns.lock().await;
        let cached = guard.remove(target_key)?;
        if !cached.sender.is_closed() && cached.last_used.elapsed() <= self.idle_conn_timeout {
            Some(cached)
        } else {
            None
        }
    }

    async fn put_cached_conn(&self, target_key: String, conn: CachedDiagConn) {
        let mut guard = self.conns.lock().await;
        if guard.len() >= MAX_CACHED_CONNS && !guard.contains_key(&target_key) {
            let max_idle = self.idle_conn_timeout;
            guard.retain(|_, c| !c.sender.is_closed() && c.last_used.elapsed() <= max_idle);
            if guard.len() >= MAX_CACHED_CONNS {
                if let Some(evict_key) = guard
                    .iter()
                    .min_by_key(|(_, c)| c.last_used)
                    .map(|(k, _)| k.clone())
                {
                    guard.remove(&evict_key);
                }
            }
        }
        guard.insert(target_key, conn);
    }

    async fn dial_and_execute_http1(
        &self,
        uri: &Uri,
        req: Request<Full<Bytes>>,
        tls_config: Option<Arc<rustls::ClientConfig>>,
        deadline: tokio::time::Instant,
    ) -> Result<(StatusCode, Vec<u8>, Option<CachedDiagConn>)> {
        let raw_host = uri.host().ok_or_else(|| {
            Error::PdClientError(format!("diagnostic HTTP URL '{uri}' missing host"))
        })?;
        let connect_host = raw_host
            .strip_prefix('[')
            .and_then(|h| h.strip_suffix(']'))
            .unwrap_or(raw_host)
            .to_owned();
        let default_port = if tls_config.is_some() { 443 } else { 80 };
        let port = uri.port_u16().unwrap_or(default_port);
        let path_and_query = req.uri().to_string();
        let url = format_request_url(uri, &path_and_query);

        let conn = tokio::time::timeout_at(deadline, async {
            let stream = connect_tcp_go(&connect_host, port)
                .await
                .map_err(|e| Error::PdClientError(format!("Get \"{url}\": {e}")))?;
            let _ = stream.set_nodelay(true);
            let local_addr = stream.local_addr().ok();
            let remote_addr = stream.peer_addr().ok();

            match tls_config {
                Some(cfg) => {
                    let server_name =
                        ServerName::try_from(connect_host.clone()).map_err(|e| {
                            Error::PdClientError(format!(
                                "invalid TLS server name '{connect_host}': {e}"
                            ))
                        })?;
                    let tls_stream = match TlsConnector::from(cfg)
                        .connect(server_name, stream)
                        .await
                    {
                        Ok(s) => s,
                        Err(e) => {
                            // Invalidate cached TLS config only on TLS handshake failures so
                            // rotated certs are reloaded without penalizing healthy nodes on
                            // unrelated TCP/timeout failures.
                            *self.tls_config.lock().await = None;
                            return Err(Error::PdClientError(format!(
                                "Get \"{url}\": {}",
                                go_tls_handshake_io_error(local_addr, remote_addr, &e)
                            )));
                        }
                    };
                    handshake_http1(TokioIo::new(tls_stream), &url, local_addr, remote_addr).await
                }
                None => handshake_http1(TokioIo::new(stream), &url, local_addr, remote_addr).await,
            }
        })
        .await
        .map_err(|_| {
            Error::PdClientError(format!(
                "Get \"{url}\": context deadline exceeded (Client.Timeout exceeded while awaiting headers)"
            ))
        })??;

        execute_on_conn_until_deadline(conn, req, &url, deadline).await
    }
}

fn format_request_url(uri: &Uri, path_and_query: &str) -> String {
    let base = uri.to_string();
    format!("{}{}", base.trim_end_matches('/'), path_and_query)
}

fn normalize_path(path: &str) -> String {
    if path.is_empty() {
        "/".to_owned()
    } else if path.starts_with('/') {
        path.to_owned()
    } else {
        format!("/{path}")
    }
}

fn normalize_node_url(raw: &str, tls: bool) -> Result<Uri> {
    let trimmed = raw.trim();
    let without_scheme = if trimmed
        .get(..8)
        .is_some_and(|p| p.eq_ignore_ascii_case("https://"))
    {
        &trimmed[8..]
    } else if trimmed
        .get(..7)
        .is_some_and(|p| p.eq_ignore_ascii_case("http://"))
    {
        &trimmed[7..]
    } else {
        trimmed
    };
    let authority = without_scheme.trim_end_matches('/');
    if authority.is_empty() {
        return Err(Error::PdClientError(format!(
            "invalid diagnostic HTTP URL: {raw}"
        )));
    }
    let scheme = if tls { "https" } else { "http" };
    let uri: Uri = format!("{scheme}://{authority}")
        .parse()
        .map_err(|e| Error::PdClientError(format!("invalid diagnostic HTTP URL '{raw}': {e}")))?;
    if uri.host().is_none() {
        return Err(Error::PdClientError(format!(
            "diagnostic HTTP URL '{raw}' is missing host"
        )));
    }
    Ok(uri)
}

#[allow(deprecated)]
fn crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

async fn build_rustls_config(security_mgr: &SecurityManager) -> Result<Arc<rustls::ClientConfig>> {
    let materials = security_mgr.load_tls_materials().await?;

    let mut roots = rustls::RootCertStore::empty();
    let mut ca_reader = Cursor::new(&materials.ca);
    let ca_certs: Vec<_> = rustls_pemfile::certs(&mut ca_reader)
        .collect::<std::result::Result<_, _>>()
        .map_err(|e| Error::PdClientError(format!("failed to parse diagnostic CA PEM: {e}")))?;
    let (added, _) = roots.add_parsable_certificates(ca_certs);
    if added == 0 {
        return Err(Error::PdClientError(
            "no valid CA certificates found for diagnostic HTTPS client".to_owned(),
        ));
    }

    let provider = crypto_provider();
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| Error::PdClientError(format!("failed to configure TLS versions: {e}")))?
        .with_root_certificates(roots);

    let mut cfg = match materials.identity {
        Some((cert_pem, key_pem)) => {
            let mut cert_reader = Cursor::new(&cert_pem);
            let cert_chain: Vec<_> = rustls_pemfile::certs(&mut cert_reader)
                .collect::<std::result::Result<_, _>>()
                .map_err(|e| {
                    Error::PdClientError(format!("failed to parse client certificate PEM: {e}"))
                })?;
            let mut key_reader = Cursor::new(&key_pem);
            let key = rustls_pemfile::private_key(&mut key_reader)
                .map_err(|e| {
                    Error::PdClientError(format!("failed to parse client private key PEM: {e}"))
                })?
                .ok_or_else(|| {
                    Error::PdClientError("no private key found in client key PEM".to_owned())
                })?;
            builder
                .with_client_auth_cert(cert_chain, key)
                .map_err(|e| {
                    Error::PdClientError(format!("failed to configure mTLS client identity: {e}"))
                })?
        }
        None => builder.with_no_client_auth(),
    };
    cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Arc::new(cfg))
}

fn build_diag_get_request(
    path_and_query: &str,
    authority: &str,
    headers: &[(&str, &str)],
    body: Option<&[u8]>,
) -> Result<Request<Full<Bytes>>> {
    let mut builder = Request::builder().method(Method::GET).uri(path_and_query);
    let mut has_host = false;
    let mut has_caller_id = false;
    let mut has_content_type = false;

    for &(k, v) in headers {
        let name = HeaderName::from_bytes(k.as_bytes()).map_err(|e| {
            Error::PdClientError(format!("invalid diagnostic HTTP header name '{k}': {e}"))
        })?;
        let val = HeaderValue::from_str(v).map_err(|e| {
            Error::PdClientError(format!("invalid diagnostic HTTP header value '{k}': {e}"))
        })?;
        if name == header::CONTENT_LENGTH && body.is_some() {
            // Avoid emitting duplicate Content-Length headers; we set the exact length below.
            continue;
        }
        if name == header::HOST {
            has_host = true;
        } else if name.as_str().eq_ignore_ascii_case(X_CALLER_ID_HEADER) {
            has_caller_id = true;
        } else if name == header::CONTENT_TYPE {
            has_content_type = true;
        }
        builder = builder.header(name, val);
    }

    if !has_host {
        builder = builder.header(header::HOST, authority);
    }
    if !has_caller_id {
        builder = builder.header(X_CALLER_ID_HEADER, DEFAULT_CALLER_ID);
    }

    let payload = match body {
        Some(bytes) => {
            if !has_content_type {
                builder = builder.header(header::CONTENT_TYPE, "application/json");
            }
            builder = builder.header(header::CONTENT_LENGTH, bytes.len());
            Full::new(Bytes::copy_from_slice(bytes))
        }
        None => Full::new(Bytes::new()),
    };

    builder
        .body(payload)
        .map_err(|e| Error::PdClientError(format!("failed to build diagnostic HTTP request: {e}")))
}

fn response_requests_close(headers: &http::HeaderMap) -> bool {
    headers.get_all(header::CONNECTION).iter().any(|val| {
        val.to_str().is_ok_and(|s| {
            s.split(',')
                .any(|token| token.trim().eq_ignore_ascii_case("close"))
        })
    })
}

async fn execute_on_conn_until_deadline(
    mut conn: CachedDiagConn,
    req: Request<Full<Bytes>>,
    url: &str,
    deadline: tokio::time::Instant,
) -> Result<(StatusCode, Vec<u8>, Option<CachedDiagConn>)> {
    let local = conn.local_addr;
    let remote = conn.remote_addr;

    // Phase 1 (headers): matches Go `http.Client.Do` — errors carry `Get "<url>": ` and timeout
    // reports `(Client.Timeout exceeded while awaiting headers)`.
    let resp = tokio::time::timeout_at(deadline, async {
        conn.sender.ready().await.map_err(|e| {
            Error::PdClientError(format!(
                "Get \"{url}\": {}",
                go_hyper_error(&e, local, remote, false)
            ))
        })?;
        conn.sender.send_request(req).await.map_err(|e| {
            Error::PdClientError(format!(
                "Get \"{url}\": {}",
                go_hyper_error(&e, local, remote, false)
            ))
        })
    })
    .await
    .map_err(|_| {
        Error::PdClientError(format!(
            "Get \"{url}\": context deadline exceeded (Client.Timeout exceeded while awaiting headers)"
        ))
    })??;

    let status = resp.status();
    let peer_close = response_requests_close(resp.headers());

    // Phase 2 (body): Go `io.ReadAll(resp.Body)` runs after `http.Client.Do` returns, so both
    // I/O errors and body-read timeouts are bare without the `Get "<url>": ` prefix.
    let body = Vec::from(
        tokio::time::timeout_at(deadline, resp.into_body().collect())
            .await
            .map_err(|_| {
                Error::PdClientError(
                    "context deadline exceeded (Client.Timeout or context cancellation while reading body)".to_owned(),
                )
            })?
            .map_err(|e| Error::PdClientError(go_hyper_error(&e, local, remote, true)))?
            .to_bytes(),
    );
    conn.last_used = tokio::time::Instant::now();
    let reusable =
        (!peer_close && !status.is_server_error() && !conn.sender.is_closed()).then_some(conn);
    Ok((status, body, reusable))
}

async fn handshake_http1<IO>(
    io: IO,
    url: &str,
    local_addr: Option<SocketAddr>,
    remote_addr: Option<SocketAddr>,
) -> Result<CachedDiagConn>
where
    IO: hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
{
    let (sender, conn) = hyper::client::conn::http1::handshake(io)
        .await
        .map_err(|e| {
            Error::PdClientError(format!(
                "Get \"{url}\": {}",
                go_hyper_error(&e, local_addr, remote_addr, false)
            ))
        })?;
    let handle = tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(CachedDiagConn {
        sender,
        local_addr,
        remote_addr,
        last_used: tokio::time::Instant::now(),
        _conn_guard: AbortOnDrop(handle),
    })
}

fn find_io_error<'a>(mut err: &'a (dyn std::error::Error + 'static)) -> Option<&'a std::io::Error> {
    loop {
        if let Some(io_err) = err.downcast_ref::<std::io::Error>() {
            return Some(io_err);
        }
        err = err.source()?;
    }
}

fn split_host_only(host_port: &str) -> &str {
    if let Some(rest) = host_port.strip_prefix('[') {
        rest.split_once(']').map(|(h, _)| h).unwrap_or(host_port)
    } else if host_port.matches(':').count() == 1 {
        host_port
            .rsplit_once(':')
            .map(|(h, _)| h)
            .unwrap_or(host_port)
    } else {
        host_port
    }
}

fn go_dns_lookup_error(host_port: &str, io_err: &std::io::Error) -> Option<String> {
    let msg = io_err.to_string();
    let lower = msg.to_ascii_lowercase();
    if !lower.contains("failed to lookup address information")
        && !lower.contains("name or service not known")
        && !lower.contains("nodename nor servname")
        && !lower.contains("no address associated with hostname")
        && !lower.contains("temporary failure in name resolution")
    {
        return None;
    }
    let host = split_host_only(host_port);
    if lower.contains("name or service not known")
        || lower.contains("nodename nor servname")
        || lower.contains("no address associated with hostname")
    {
        Some(format!("dial tcp: lookup {host}: no such host"))
    } else {
        let detail = msg
            .split_once(": ")
            .map(|(_, tail)| tail.to_ascii_lowercase())
            .unwrap_or(lower);
        Some(format!("dial tcp: lookup {host}: {detail}"))
    }
}

fn go_syscall_errno_text(io_err: &std::io::Error) -> String {
    use std::io::ErrorKind;

    if cfg!(target_os = "linux") {
        match io_err.raw_os_error() {
            Some(99) => return "cannot assign requested address".to_owned(),
            Some(101) => return "network is unreachable".to_owned(),
            Some(110) => return "connection timed out".to_owned(),
            Some(112) => return "host is down".to_owned(),
            Some(113) => return "no route to host".to_owned(),
            _ => {}
        }
    } else {
        // Darwin / BSD ($GOROOT/src/syscall/zerrors_darwin_arm64.go).
        match io_err.raw_os_error() {
            Some(49) => return "can't assign requested address".to_owned(),
            Some(51) => return "network is unreachable".to_owned(),
            Some(60) => return "operation timed out".to_owned(),
            Some(64) => return "host is down".to_owned(),
            Some(65) => return "no route to host".to_owned(),
            _ => {}
        }
    }
    match io_err.kind() {
        ErrorKind::ConnectionRefused => "connection refused".to_owned(),
        ErrorKind::ConnectionReset => "connection reset by peer".to_owned(),
        ErrorKind::ConnectionAborted => "software caused connection abort".to_owned(),
        ErrorKind::BrokenPipe => "broken pipe".to_owned(),
        ErrorKind::AddrInUse => "address already in use".to_owned(),
        ErrorKind::AddrNotAvailable => {
            if cfg!(target_os = "linux") {
                "cannot assign requested address".to_owned()
            } else {
                "can't assign requested address".to_owned()
            }
        }
        ErrorKind::PermissionDenied => "permission denied".to_owned(),
        ErrorKind::HostUnreachable => "no route to host".to_owned(),
        ErrorKind::NetworkUnreachable => "network is unreachable".to_owned(),
        _ => {
            let msg = io_err.to_string();
            msg.split_once(" (os error ")
                .map(|(head, _)| head)
                .unwrap_or(&msg)
                .to_ascii_lowercase()
        }
    }
}

// go: client-go pd/client/http.Client.requestWithRetry L2 (Go net.OpError dial tcp wording for tidb-rs#1491)
fn go_dial_tcp_error(authority: &str, io_err: &std::io::Error) -> String {
    if let Some(dns) = go_dns_lookup_error(authority, io_err) {
        return dns;
    }
    if io_err.kind() == std::io::ErrorKind::TimedOut && io_err.raw_os_error().is_none() {
        return format!("dial tcp {authority}: i/o timeout");
    }
    format!(
        "dial tcp {authority}: connect: {}",
        go_syscall_errno_text(io_err)
    )
}

async fn connect_tcp_go(host: &str, port: u16) -> std::result::Result<TcpStream, String> {
    let bare_host = host.trim_matches(['[', ']']);
    let authority = if bare_host.contains(':') {
        format!("[{bare_host}]:{port}")
    } else {
        format!("{bare_host}:{port}")
    };
    if let Ok(ip) = bare_host.parse::<IpAddr>() {
        let sock_addr = SocketAddr::new(ip, port);
        return TcpStream::connect(sock_addr)
            .await
            .map_err(|e| go_dial_tcp_error(&sock_addr.to_string(), &e));
    }
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host((bare_host, port))
        .await
        .map_err(|e| go_dial_tcp_error(&authority, &e))?
        .collect();
    if addrs.is_empty() {
        return Err(format!("dial tcp: lookup {bare_host}: no such host"));
    }
    let mut first_err: Option<(SocketAddr, std::io::Error)> = None;
    for sock_addr in addrs {
        match TcpStream::connect(sock_addr).await {
            Ok(stream) => return Ok(stream),
            Err(e) => {
                if first_err.is_none() {
                    first_err = Some((sock_addr, e));
                }
            }
        }
    }
    let (failed_addr, err) = first_err.expect("addrs is non-empty");
    Err(go_dial_tcp_error(&failed_addr.to_string(), &err))
}

fn go_tcp_op_error(
    op: &str,
    local: Option<SocketAddr>,
    remote: Option<SocketAddr>,
    err: &str,
) -> String {
    match (local, remote) {
        (Some(l), Some(r)) => format!("{op} tcp {l}->{r}: {err}"),
        (None, Some(r)) => format!("{op} tcp {r}: {err}"),
        (Some(l), None) => format!("{op} tcp {l}: {err}"),
        (None, None) => format!("{op} tcp: {err}"),
    }
}

fn go_conn_io_error(
    op: &str,
    local: Option<SocketAddr>,
    remote: Option<SocketAddr>,
    io_err: &std::io::Error,
) -> String {
    use std::io::ErrorKind;

    if io_err.kind() == ErrorKind::TimedOut && io_err.raw_os_error().is_none() {
        return go_tcp_op_error(op, local, remote, "i/o timeout");
    }
    if io_err.kind() == ErrorKind::UnexpectedEof && io_err.raw_os_error().is_none() {
        return "unexpected EOF".to_owned();
    }
    let is_os_net = io_err.raw_os_error().is_some()
        || matches!(
            io_err.kind(),
            ErrorKind::ConnectionRefused
                | ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
                | ErrorKind::BrokenPipe
                | ErrorKind::AddrInUse
                | ErrorKind::AddrNotAvailable
                | ErrorKind::PermissionDenied
                | ErrorKind::HostUnreachable
                | ErrorKind::NetworkUnreachable
                | ErrorKind::TimedOut
        );
    if is_os_net {
        let detail = format!("{op}: {}", go_syscall_errno_text(io_err));
        return go_tcp_op_error(op, local, remote, &detail);
    }
    io_err.to_string()
}

fn go_tls_handshake_io_error(
    local: Option<SocketAddr>,
    remote: Option<SocketAddr>,
    io_err: &std::io::Error,
) -> String {
    if io_err.kind() == std::io::ErrorKind::UnexpectedEof && io_err.raw_os_error().is_none() {
        return "EOF".to_owned();
    }
    go_conn_io_error("read", local, remote, io_err)
}

fn go_hyper_error(
    e: &hyper::Error,
    local: Option<SocketAddr>,
    remote: Option<SocketAddr>,
    reading_body: bool,
) -> String {
    if let Some(io_err) = find_io_error(e) {
        let op = if e.is_body_write_aborted() {
            "write"
        } else {
            "read"
        };
        return go_conn_io_error(op, local, remote, io_err);
    }
    if e.is_incomplete_message() || e.is_closed() || e.is_canceled() {
        return if reading_body {
            "unexpected EOF".to_owned()
        } else {
            "EOF".to_owned()
        };
    }
    e.to_string()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    use super::*;
    use crate::common::security::tests::{
        TEST_CA_CERT_PEM, TEST_CLIENT_CERT_PEM, TEST_CLIENT_KEY_PEM, TEST_SERVER_CERT_PEM,
        TEST_SERVER_KEY_PEM,
    };

    async fn read_one_http1_request<S: AsyncReadExt + Unpin>(
        stream: &mut S,
    ) -> Option<(String, String, Vec<u8>)> {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        let header_end = loop {
            let n = stream.read(&mut chunk).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&chunk[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos;
            }
        };
        let header_str = String::from_utf8_lossy(&buf[..header_end]).into_owned();
        let mut content_length = 0usize;
        for line in header_str.lines().skip(1) {
            if let Some((k, v)) = line.split_once(':') {
                if k.trim().eq_ignore_ascii_case("content-length") {
                    content_length = v.trim().parse().unwrap_or(0);
                }
            }
        }
        let body_start = header_end + 4;
        while buf.len() < body_start + content_length {
            let n = stream.read(&mut chunk).await.ok()?;
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
        }
        let first_line = header_str.lines().next().unwrap_or_default().to_owned();
        let body = buf[body_start..buf.len().min(body_start + content_length)].to_vec();
        Some((first_line, header_str, body))
    }

    async fn spawn_keepalive_server(
        status: &'static str,
        body: Arc<Vec<u8>>,
        close_after_first: bool,
    ) -> (
        String,
        Arc<AtomicUsize>,
        Arc<AtomicUsize>,
        Arc<std::sync::Mutex<Vec<(String, String, Vec<u8>)>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let conns = Arc::new(AtomicUsize::new(0));
        let reqs = Arc::new(AtomicUsize::new(0));
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let conns_c = conns.clone();
        let reqs_c = reqs.clone();
        let seen_c = seen.clone();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                conns_c.fetch_add(1, Ordering::SeqCst);
                let reqs_c = reqs_c.clone();
                let seen_c = seen_c.clone();
                let body_c = body.clone();
                tokio::spawn(async move {
                    while let Some(req) = read_one_http1_request(&mut stream).await {
                        reqs_c.fetch_add(1, Ordering::SeqCst);
                        seen_c.lock().unwrap().push(req);
                        let conn_hdr = if close_after_first {
                            "close"
                        } else {
                            "keep-alive"
                        };
                        let head = format!(
                            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: {conn_hdr}\r\n\r\n",
                            body_c.len()
                        );
                        if stream.write_all(head.as_bytes()).await.is_err() {
                            break;
                        }
                        if stream.write_all(&body_c).await.is_err() {
                            break;
                        }
                        if close_after_first {
                            break;
                        }
                    }
                });
            }
        });
        (addr, conns, reqs, seen, handle)
    }

    #[tokio::test]
    async fn get_with_json_body_and_custom_headers() {
        let (addr, _, _, seen, srv) =
            spawn_keepalive_server("200 OK", Arc::new(b"{\"history\":[]}".to_vec()), false).await;
        let client = DiagHttpClient::new();
        let sec = SecurityManager::default();
        let req_body = br#"{"start_time":1000,"end_time":2000}"#;

        let (status, resp) = client
            .http_get_node(
                &addr,
                "/pd/api/v1/hotspot/regions/history",
                &[
                    ("PD-Allow-follower-handle", "true"),
                    ("Content-Length", "999"),
                ],
                Some(req_body),
                &sec,
                Duration::from_secs(2),
            )
            .await
            .unwrap();
        assert_eq!(status, 200);
        assert_eq!(resp, b"{\"history\":[]}");

        let recorded = seen.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert!(recorded[0]
            .0
            .starts_with("GET /pd/api/v1/hotspot/regions/history HTTP/1.1"));
        let headers_lower = recorded[0].1.to_ascii_lowercase();
        assert!(headers_lower.contains("pd-allow-follower-handle: true"));
        assert!(headers_lower.contains("content-type: application/json"));
        assert!(headers_lower.contains("x-caller-id: client-rust"));
        assert_eq!(headers_lower.matches("content-length:").count(), 1);
        assert_eq!(recorded[0].2, req_body);

        srv.abort();
    }

    #[tokio::test]
    async fn large_response_body_exceeding_16mib_succeeds() {
        // 17 MiB payload: strictly exceeds `PdHttpClient`'s 16 MiB cap.
        let payload = Arc::new(vec![b'x'; 17 * 1024 * 1024]);
        let (addr, _, _, _, srv) = spawn_keepalive_server("200 OK", payload.clone(), false).await;
        let client = DiagHttpClient::new();
        let sec = SecurityManager::default();

        let (status, resp) = client
            .http_get_node(
                &addr,
                "/pd/api/v1/regions",
                &[],
                None,
                &sec,
                Duration::from_secs(10),
            )
            .await
            .unwrap();
        assert_eq!(status, 200);
        assert_eq!(resp.len(), payload.len());
        assert_eq!(resp[0], b'x');
        assert_eq!(resp[resp.len() - 1], b'x');

        srv.abort();
    }

    #[tokio::test]
    async fn pd_http_get_non_5xx_does_not_failover_and_5xx_fails_over() {
        let (not_found_addr, _, nf_reqs, _, nf_srv) =
            spawn_keepalive_server("404 Not Found", Arc::new(b"missing".to_vec()), false).await;
        let (err500_addr, _, e500_reqs, _, e500_srv) = spawn_keepalive_server(
            "503 Service Unavailable",
            Arc::new(b"not leader".to_vec()),
            false,
        )
        .await;
        let (ok_addr, _, ok_reqs, _, ok_srv) =
            spawn_keepalive_server("200 OK", Arc::new(b"{\"ok\":true}".to_vec()), false).await;

        let client = DiagHttpClient::new();
        let sec = SecurityManager::default();

        // 404 on leader stops immediately without calling follower.
        let (status, body) = client
            .pd_http_get(
                &[not_found_addr.clone(), ok_addr.clone()],
                "/pd/api/v2/ms/members/tso",
                &[],
                None,
                &sec,
                Duration::from_secs(2),
            )
            .await
            .unwrap();
        assert_eq!(status, 404);
        assert_eq!(body, b"missing");
        assert_eq!(nf_reqs.load(Ordering::SeqCst), 1);
        assert_eq!(ok_reqs.load(Ordering::SeqCst), 0);

        // 503 on leader fails over to healthy follower.
        let (status, body) = client
            .pd_http_get(
                &[err500_addr.clone(), ok_addr.clone()],
                "/pd/api/v1/stores",
                &[],
                None,
                &sec,
                Duration::from_secs(2),
            )
            .await
            .unwrap();
        assert_eq!(status, 200);
        assert_eq!(body, b"{\"ok\":true}");
        assert_eq!(e500_reqs.load(Ordering::SeqCst), 1);
        assert_eq!(ok_reqs.load(Ordering::SeqCst), 1);

        // All endpoints returning 5xx surfaces the 5xx status/body.
        let (status, body) = client
            .pd_http_get(
                std::slice::from_ref(&err500_addr),
                "/pd/api/v1/stores",
                &[],
                None,
                &sec,
                Duration::from_secs(2),
            )
            .await
            .unwrap();
        assert_eq!(status, 503);
        assert_eq!(body, b"not leader");

        nf_srv.abort();
        e500_srv.abort();
        ok_srv.abort();
    }

    #[tokio::test]
    async fn per_address_connection_pool_isolated_across_nodes() {
        let (addr_a, conns_a, reqs_a, _, srv_a) =
            spawn_keepalive_server("200 OK", Arc::new(b"A".to_vec()), false).await;
        let (addr_b, conns_b, reqs_b, _, srv_b) =
            spawn_keepalive_server("200 OK", Arc::new(b"B".to_vec()), false).await;
        // Reserve a dead port to simulate an unreachable node C.
        let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_addr = dead_listener.local_addr().unwrap().to_string();
        drop(dead_listener);

        let client = DiagHttpClient::new();
        let sec = SecurityManager::default();

        // Warm node A and node B.
        assert_eq!(
            client
                .http_get_node(&addr_a, "/config", &[], None, &sec, Duration::from_secs(2))
                .await
                .unwrap(),
            (200, b"A".to_vec())
        );
        assert_eq!(
            client
                .http_get_node(&addr_b, "/config", &[], None, &sec, Duration::from_secs(2))
                .await
                .unwrap(),
            (200, b"B".to_vec())
        );
        assert_eq!(conns_a.load(Ordering::SeqCst), 1);
        assert_eq!(conns_b.load(Ordering::SeqCst), 1);

        // Failing request to dead node C must NOT evict node A or node B's keep-alive connections.
        assert!(client
            .http_get_node(
                &dead_addr,
                "/config",
                &[],
                None,
                &sec,
                Duration::from_secs(2)
            )
            .await
            .is_err());

        // Second requests to A and B must reuse their existing TCP connections.
        assert_eq!(
            client
                .http_get_node(&addr_a, "/config", &[], None, &sec, Duration::from_secs(2))
                .await
                .unwrap(),
            (200, b"A".to_vec())
        );
        assert_eq!(
            client
                .http_get_node(&addr_b, "/config", &[], None, &sec, Duration::from_secs(2))
                .await
                .unwrap(),
            (200, b"B".to_vec())
        );
        assert_eq!(conns_a.load(Ordering::SeqCst), 1);
        assert_eq!(conns_b.load(Ordering::SeqCst), 1);
        assert_eq!(reqs_a.load(Ordering::SeqCst), 2);
        assert_eq!(reqs_b.load(Ordering::SeqCst), 2);

        srv_a.abort();
        srv_b.abort();
    }

    #[tokio::test]
    async fn stale_cached_connection_transparently_redials() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let conns = Arc::new(AtomicUsize::new(0));
        let conns_c = conns.clone();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let conn_idx = conns_c.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    if read_one_http1_request(&mut stream).await.is_some() {
                        let body = format!("conn-{conn_idx}");
                        // Advertise keep-alive on conn 0, then abruptly drop the socket without
                        // serving a second request so the client's cached connection becomes stale.
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                        let _ = stream.flush().await;
                        if conn_idx == 0 {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                            drop(stream);
                        }
                    }
                });
            }
        });

        let client = DiagHttpClient::new();
        let sec = SecurityManager::default();
        let (st1, body1) = client
            .http_get_node(&addr, "/status", &[], None, &sec, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(st1, 200);
        assert_eq!(body1, b"conn-0");

        // Wait for the server to drop the idle keep-alive socket.
        tokio::time::sleep(Duration::from_millis(60)).await;

        let (st2, body2) = client
            .http_get_node(&addr, "/status", &[], None, &sec, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(st2, 200);
        assert_eq!(body2, b"conn-1");
        assert_eq!(conns.load(Ordering::SeqCst), 2);

        srv.abort();
    }

    #[tokio::test]
    async fn timeout_enforced_against_hung_node() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let srv = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
            }
        });

        let client = DiagHttpClient::new();
        let sec = SecurityManager::default();
        let err = client
            .http_get_node(
                &addr,
                "/pd/api/v1/status",
                &[],
                None,
                &sec,
                Duration::from_millis(100),
            )
            .await
            .unwrap_err();
        let Error::PdClientError(msg) = err else {
            panic!("expected PdClientError, got {err:?}");
        };
        assert_eq!(
            msg,
            format!(
                "Get \"http://{addr}/pd/api/v1/status\": context deadline exceeded (Client.Timeout exceeded while awaiting headers)"
            )
        );
        assert!(
            !msg.contains("//pd/api/v1/status"),
            "timeout URL must not contain double slash: {msg}"
        );

        srv.abort();
    }

    #[tokio::test]
    async fn normalize_node_url_non_ascii_returns_err_without_panic() {
        let client = DiagHttpClient::new();
        let sec = SecurityManager::default();
        for bad in ["abcdefg€:1", "abcdef€:1", "€€€:80", "http://€:80"] {
            assert!(
                normalize_node_url(bad, false).is_err(),
                "expected Err for {bad}"
            );
            assert!(
                normalize_node_url(bad, true).is_err(),
                "expected Err (tls) for {bad}"
            );
            assert!(
                client
                    .http_get_node(bad, "/status", &[], None, &sec, Duration::from_millis(100))
                    .await
                    .is_err(),
                "http_get_node must return Err without panicking for {bad}"
            );
        }
    }

    #[tokio::test]
    async fn cached_conn_write_failure_triggers_redial() {
        // Server accepts conn 0, serves req 1 with keep-alive, and keeps conn 0 open until req 2
        // actually arrives on conn 0 — then drops conn 0 without replying. This guarantees
        // `take_cached_conn` returns the live cached conn and `execute_on_conn_with_timeout`
        // fails mid-request, exercising the cached-conn-failed -> fresh-dial fallback branch.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let conns = Arc::new(AtomicUsize::new(0));
        let conn0_reqs = Arc::new(AtomicUsize::new(0));
        let conns_c = conns.clone();
        let conn0_reqs_c = conn0_reqs.clone();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let conn_idx = conns_c.fetch_add(1, Ordering::SeqCst);
                let conn0_reqs_c = conn0_reqs_c.clone();
                tokio::spawn(async move {
                    if conn_idx == 0 {
                        if read_one_http1_request(&mut stream).await.is_some() {
                            conn0_reqs_c.fetch_add(1, Ordering::SeqCst);
                            let resp = "HTTP/1.1 200 OK\r\nContent-Length: 6\r\nConnection: keep-alive\r\n\r\nconn-0";
                            let _ = stream.write_all(resp.as_bytes()).await;
                            let _ = stream.flush().await;
                        }
                        // Wait for req 2 on the same live keep-alive socket, then drop abruptly.
                        if read_one_http1_request(&mut stream).await.is_some() {
                            conn0_reqs_c.fetch_add(1, Ordering::SeqCst);
                            drop(stream);
                        }
                    } else if read_one_http1_request(&mut stream).await.is_some() {
                        let body = format!("conn-{conn_idx}");
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                        let _ = stream.flush().await;
                    }
                });
            }
        });

        let client = DiagHttpClient::new();
        let sec = SecurityManager::default();
        let (st1, body1) = client
            .http_get_node(&addr, "/status", &[], None, &sec, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!((st1, body1), (200, b"conn-0".to_vec()));

        // Immediately send req 2 while conn 0 is still open in the cache.
        let (st2, body2) = client
            .http_get_node(&addr, "/status", &[], None, &sec, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!((st2, body2), (200, b"conn-1".to_vec()));
        assert_eq!(
            conn0_reqs.load(Ordering::SeqCst),
            2,
            "second request must attempt cached conn 0 before redialing"
        );
        assert_eq!(conns.load(Ordering::SeqCst), 2);

        srv.abort();
    }

    #[tokio::test]
    async fn idle_cached_connection_expires_and_redials() {
        let (addr, conns, reqs, _, srv) =
            spawn_keepalive_server("200 OK", Arc::new(b"ok".to_vec()), false).await;
        let client = DiagHttpClient::with_idle_timeout(Duration::from_millis(50));
        let sec = SecurityManager::default();

        let (st1, _) = client
            .http_get_node(&addr, "/status", &[], None, &sec, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(st1, 200);
        assert_eq!(conns.load(Ordering::SeqCst), 1);

        // Wait longer than `idle_conn_timeout` while server keeps conn 0 open.
        tokio::time::sleep(Duration::from_millis(80)).await;

        let (st2, _) = client
            .http_get_node(&addr, "/status", &[], None, &sec, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(st2, 200);
        assert_eq!(
            conns.load(Ordering::SeqCst),
            2,
            "idle-expired cached connection must be discarded in favor of a fresh dial"
        );
        assert_eq!(reqs.load(Ordering::SeqCst), 2);

        srv.abort();
    }

    #[tokio::test]
    async fn mtls_diag_http_get_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        let ca_path = dir.path().join("ca.pem");
        let cert_path = dir.path().join("client.pem");
        let key_path = dir.path().join("client-key.pem");
        std::fs::write(&ca_path, TEST_CA_CERT_PEM).unwrap();
        std::fs::write(&cert_path, TEST_CLIENT_CERT_PEM).unwrap();
        std::fs::write(&key_path, TEST_CLIENT_KEY_PEM).unwrap();

        let mut roots = rustls::RootCertStore::empty();
        let ca_certs: Vec<_> = rustls_pemfile::certs(&mut Cursor::new(TEST_CA_CERT_PEM))
            .collect::<std::result::Result<_, _>>()
            .unwrap();
        roots.add_parsable_certificates(ca_certs);
        let server_certs: Vec<_> = rustls_pemfile::certs(&mut Cursor::new(TEST_SERVER_CERT_PEM))
            .collect::<std::result::Result<_, _>>()
            .unwrap();
        let server_key = rustls_pemfile::private_key(&mut Cursor::new(TEST_SERVER_KEY_PEM))
            .unwrap()
            .unwrap();
        let client_verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(roots),
            crypto_provider(),
        )
        .build()
        .unwrap();
        let mut server_cfg = rustls::ServerConfig::builder_with_provider(crypto_provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_client_cert_verifier(client_verifier)
            .with_single_cert(server_certs, server_key)
            .unwrap();
        server_cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_cfg));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let srv = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut tls = acceptor.accept(stream).await.unwrap();
            let _ = read_one_http1_request(&mut tls).await;
            let resp = "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nmtls";
            tls.write_all(resp.as_bytes()).await.unwrap();
            let _ = tls.shutdown().await;
        });

        let sec = SecurityManager::load(&ca_path, &cert_path, &key_path).unwrap();
        let client = DiagHttpClient::new();
        let (status, body) = client
            .http_get_node(
                &addr,
                "/pd/api/v1/status",
                &[],
                None,
                &sec,
                Duration::from_secs(3),
            )
            .await
            .unwrap();
        assert_eq!(status, 200);
        assert_eq!(body, b"mtls");

        srv.abort();
    }

    #[tokio::test]
    async fn diag_http_dial_and_io_errors_match_go_net_http_wording() {
        let client = DiagHttpClient::new();
        let sec = SecurityManager::default();

        // 1. Closed port (IP literal & hostname `localhost`) -> Go resolved-IP `Get "<url>": dial tcp <ip>:<port>: connect: connection refused`.
        let dead_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_sock = dead_ln.local_addr().unwrap();
        let dead_addr = dead_sock.to_string();
        let dead_port = dead_sock.port();
        drop(dead_ln);
        let err = client
            .http_get_node(
                &dead_addr,
                "/config",
                &[],
                None,
                &sec,
                Duration::from_secs(2),
            )
            .await
            .unwrap_err();
        let Error::PdClientError(msg) = err else {
            panic!("expected PdClientError, got {err:?}");
        };
        assert_eq!(
            msg,
            format!(
                "Get \"http://{dead_addr}/config\": dial tcp {dead_addr}: connect: connection refused"
            )
        );

        let expected_localhost = tokio::net::lookup_host(("localhost", dead_port))
            .await
            .unwrap()
            .next()
            .unwrap();
        let err = client
            .http_get_node(
                &format!("localhost:{dead_port}"),
                "/config",
                &[],
                None,
                &sec,
                Duration::from_secs(2),
            )
            .await
            .unwrap_err();
        let Error::PdClientError(msg) = err else {
            panic!("expected PdClientError, got {err:?}");
        };
        assert_eq!(
            msg,
            format!(
                "Get \"http://localhost:{dead_port}/config\": dial tcp {expected_localhost}: connect: connection refused"
            )
        );

        // 2. Unresolvable DNS -> Go `Get "<url>": dial tcp: lookup <host>: no such host`.
        let err = client
            .http_get_node(
                "nohost-1491.invalid:10080",
                "/config",
                &[],
                None,
                &sec,
                Duration::from_secs(2),
            )
            .await
            .unwrap_err();
        let Error::PdClientError(msg) = err else {
            panic!("expected PdClientError, got {err:?}");
        };
        assert_eq!(
            msg,
            "Get \"http://nohost-1491.invalid:10080/config\": dial tcp: lookup nohost-1491.invalid: no such host"
        );

        // 3. Clean FIN (0 bytes) -> Go `Get "<url>": EOF`.
        let fin_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fin_addr = fin_ln.local_addr().unwrap().to_string();
        let fin_srv = tokio::spawn(async move {
            let (mut sock, _) = fin_ln.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = tokio::time::timeout(Duration::from_millis(200), sock.read(&mut buf)).await;
            let _ = sock.shutdown().await;
        });
        let err = client
            .http_get_node(
                &fin_addr,
                "/config",
                &[],
                None,
                &sec,
                Duration::from_secs(2),
            )
            .await
            .unwrap_err();
        fin_srv.abort();
        let Error::PdClientError(msg) = err else {
            panic!("expected PdClientError, got {err:?}");
        };
        assert_eq!(msg, format!("Get \"http://{fin_addr}/config\": EOF"));

        // 4. Truncated body -> bare `unexpected EOF` (Go `io.ReadAll(resp.Body)` runs after `http.Client.Do`).
        let trunc_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let trunc_addr = trunc_ln.local_addr().unwrap().to_string();
        let trunc_srv = tokio::spawn(async move {
            let (mut sock, _) = trunc_ln.accept().await.unwrap();
            let _ = read_one_http1_request(&mut sock).await;
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nhello")
                .await;
            let _ = sock.shutdown().await;
        });
        let err = client
            .http_get_node(
                &trunc_addr,
                "/config",
                &[],
                None,
                &sec,
                Duration::from_secs(2),
            )
            .await
            .unwrap_err();
        trunc_srv.abort();
        let Error::PdClientError(msg) = err else {
            panic!("expected PdClientError, got {err:?}");
        };
        assert_eq!(msg, "unexpected EOF");

        // 5. TCP RST -> Go `Get "<url>": read tcp <local>-><remote>: read: connection reset by peer`.
        let rst_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rst_addr = rst_ln.local_addr().unwrap().to_string();
        let rst_srv = tokio::spawn(async move {
            let (mut sock, _) = rst_ln.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = tokio::time::timeout(Duration::from_millis(200), sock.read(&mut buf)).await;
            let _ = sock.set_zero_linger();
            drop(sock);
        });
        let err = client
            .http_get_node(
                &rst_addr,
                "/config",
                &[],
                None,
                &sec,
                Duration::from_secs(2),
            )
            .await
            .unwrap_err();
        rst_srv.abort();
        let Error::PdClientError(msg) = err else {
            panic!("expected PdClientError, got {err:?}");
        };
        assert!(
            msg.starts_with(&format!(
                "Get \"http://{rst_addr}/config\": read tcp 127.0.0.1:"
            )) && msg.ends_with(&format!("->{rst_addr}: read: connection reset by peer")),
            "{msg}"
        );

        // 6. Body-phase timeout (headers + partial body sent, then server stalls) -> bare Go text
        //    without `Get "<url>": ` prefix (`Client.Timeout or context cancellation while reading body`).
        let hang_body_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hang_body_addr = hang_body_ln.local_addr().unwrap().to_string();
        let hang_body_srv = tokio::spawn(async move {
            let (mut sock, _) = hang_body_ln.accept().await.unwrap();
            let _ = read_one_http1_request(&mut sock).await;
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nhello")
                .await;
            let _ = sock.flush().await;
            tokio::time::sleep(Duration::from_secs(5)).await;
        });
        let err = client
            .http_get_node(
                &hang_body_addr,
                "/config",
                &[],
                None,
                &sec,
                Duration::from_millis(120),
            )
            .await
            .unwrap_err();
        hang_body_srv.abort();
        let Error::PdClientError(msg) = err else {
            panic!("expected PdClientError, got {err:?}");
        };
        assert_eq!(
            msg,
            "context deadline exceeded (Client.Timeout or context cancellation while reading body)"
        );
    }
}
