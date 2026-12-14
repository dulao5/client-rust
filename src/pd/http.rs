// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Minimal pure-Rust HTTP/1.1 + rustls client for PD HTTP APIs (`pd/client/http`).
//!
//! Currently implements `GetMinResolvedTSByStoresIDs` (`GET /pd/api/v1/min-resolved-ts`) used by
//! [`crate::pd::SafeTsCache`] to mirror `client-go`'s `KVStore.updateSafeTS` PD cluster-level and
//! per-store fast paths without pulling OpenSSL or `reqwest` into non-test builds.

use std::collections::HashMap;
use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;

use http::header;
use http::Method;
use http::Request;
use http::StatusCode;
use http::Uri;
use http_body_util::BodyExt;
use http_body_util::Empty;
use http_body_util::Limited;
use hyper::body::Bytes;
use hyper_util::rt::TokioIo;
use log::debug;
use rustls_pki_types::ServerName;
use serde_derive::Deserialize;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use crate::common::security::SecurityManager;
use crate::Error;
use crate::Result;

const MIN_RESOLVED_TS_PREFIX: &str = "/pd/api/v1/min-resolved-ts";
const X_CALLER_ID_HEADER: &str = "X-Caller-ID";
const DEFAULT_CALLER_ID: &str = "client-rust";
const MAX_RESPONSE_BODY_BYTES: usize = 16 * 1024 * 1024;
const ERROR_BODY_PREVIEW_BYTES: usize = 512;

#[derive(Debug, Deserialize)]
struct MinResolvedTsResponse {
    #[serde(default)]
    min_resolved_ts: u64,
    #[serde(default)]
    is_real_time: bool,
    // Go's `encoding/json` serializes a nil map as `null` when `omitempty` is absent.
    #[serde(default)]
    stores_min_resolved_ts: Option<HashMap<u64, u64>>,
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct CachedHttp1Conn {
    target_key: String,
    sender: hyper::client::conn::http1::SendRequest<Empty<Bytes>>,
    _conn_guard: AbortOnDrop,
}

/// Reusable PD HTTP/1.1 client that caches an open keep-alive TCP/TLS connection and parsed
/// `rustls::ClientConfig` across periodic requests (e.g. 2 s `SafeTsCache` refreshes), while
/// transparently reconnecting on idle close, TLS rotation, or PD leader changes.
#[derive(Default)]
pub(crate) struct PdHttpClient {
    conn: tokio::sync::Mutex<Option<CachedHttp1Conn>>,
    tls_config: tokio::sync::Mutex<Option<Arc<rustls::ClientConfig>>>,
}

impl PdHttpClient {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Drop any cached HTTP/1.1 connection and TLS configuration (called on PD reconnect).
    pub(crate) async fn reset(&self) {
        *self.conn.lock().await = None;
        *self.tls_config.lock().await = None;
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

    async fn take_cached_conn(&self, target_key: &str) -> Option<CachedHttp1Conn> {
        let mut guard = self.conn.lock().await;
        if guard.as_ref().is_some_and(|c| c.target_key == target_key) {
            let cached = guard.take()?;
            if !cached.sender.is_closed() {
                return Some(cached);
            }
        }
        None
    }

    async fn put_cached_conn(&self, conn: CachedHttp1Conn) {
        *self.conn.lock().await = Some(conn);
    }

    async fn send_http1_get(
        &self,
        uri: &Uri,
        path_and_query: &str,
        security_mgr: &SecurityManager,
        timeout: Duration,
    ) -> Result<(StatusCode, Vec<u8>)> {
        let authority = uri.authority().ok_or_else(|| {
            Error::PdClientError(format!("PD HTTP URL '{uri}' missing authority"))
        })?;
        let target_key = uri.to_string();
        let deadline = tokio::time::Instant::now() + timeout;

        // 1. Fast path: reuse an open keep-alive HTTP/1.1 connection to the same PD endpoint.
        if let Some(cached) = self.take_cached_conn(&target_key).await {
            let req = build_get_request(path_and_query, authority.as_str())?;
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            match execute_on_conn_with_timeout(cached, req, uri, path_and_query, remaining).await {
                Ok((status, body, reusable)) => {
                    if let Some(conn) = reusable {
                        self.put_cached_conn(conn).await;
                    }
                    return Ok((status, body));
                }
                Err(err) => {
                    // The server may have closed an idle keep-alive socket or restarted; drop the
                    // stale connection/TLS cache and retry once within the remaining timeout budget.
                    debug!(
                        url = target_key.as_str(),
                        error:% = err;
                        "[pd] cached HTTP/1.1 connection failed; dialing fresh connection"
                    );
                    *self.tls_config.lock().await = None;
                    if tokio::time::Instant::now() >= deadline {
                        return Err(err);
                    }
                }
            }
        }

        // 2. Fresh connection path: dial TCP (+ optional TLS) and cache the keep-alive connection
        //    if the server returns 200 OK without `Connection: close`.
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(Error::PdClientError(format!(
                "PD HTTP request to '{uri}{path_and_query}' timed out after {timeout:?}"
            )));
        }
        let tls_config = self.get_tls_config(security_mgr).await?;
        let req = build_get_request(path_and_query, authority.as_str())?;
        match dial_and_execute_http1(uri, &target_key, req, tls_config, remaining).await {
            Ok((status, body, reusable)) => {
                if let Some(conn) = reusable {
                    self.put_cached_conn(conn).await;
                }
                Ok((status, body))
            }
            Err(err) => {
                if security_mgr.is_tls_enabled() {
                    // Reload PEM materials on next attempt in case certificates rotated.
                    *self.tls_config.lock().await = None;
                }
                Err(err)
            }
        }
    }

    // go: pd/client http.client.GetMinResolvedTSByStoresIDs L2
    /// Query PD's HTTP `/pd/api/v1/min-resolved-ts` endpoint across `urls` (trying leader first,
    /// then followers on transport/5xx errors), reusing keep-alive connections across calls.
    ///
    /// - When `store_ids` is empty, queries cluster-level `min_resolved_ts`.
    /// - When `store_ids` is non-empty, passes `?scope=id1,id2,...` and returns both the scope-level
    ///   `min_resolved_ts` and per-store `stores_min_resolved_ts`.
    /// - Returns an error when `is_real_time` is `false` (matching Go `pd/client/http/interface.go:1036`).
    pub(crate) async fn get_min_resolved_ts_by_stores_ids(
        &self,
        urls: &[String],
        security_mgr: &SecurityManager,
        timeout: Duration,
        store_ids: &[u64],
    ) -> Result<(u64, HashMap<u64, u64>)> {
        if urls.is_empty() {
            return Err(Error::PdClientError(
                "no PD HTTP endpoints available".to_owned(),
            ));
        }

        let path_and_query = build_min_resolved_ts_path(store_ids);
        let tls_enabled = security_mgr.is_tls_enabled();

        let mut last_err = None;
        for raw_url in urls {
            let uri = match normalize_base_url(raw_url, tls_enabled) {
                Ok(uri) => uri,
                Err(err) => {
                    debug!(url = raw_url.as_str(), error:% = err; "[pd] skipping invalid HTTP URL");
                    last_err = Some(err);
                    continue;
                }
            };

            match self
                .send_http1_get(&uri, &path_and_query, security_mgr, timeout)
                .await
            {
                Ok((status, body)) if status == StatusCode::OK => {
                    let parsed: MinResolvedTsResponse =
                        serde_json::from_slice(&body).map_err(|e| {
                            Error::PdClientError(format!(
                                "failed to decode PD min-resolved-ts response from '{uri}': {e}"
                            ))
                        })?;
                    if !parsed.is_real_time {
                        return Err(Error::PdClientError(
                            "min resolved ts is not enabled".to_owned(),
                        ));
                    }
                    return Ok((
                        parsed.min_resolved_ts,
                        parsed.stores_min_resolved_ts.unwrap_or_default(),
                    ));
                }
                Ok((status, body)) => {
                    let preview =
                        String::from_utf8_lossy(&body[..body.len().min(ERROR_BODY_PREVIEW_BYTES)]);
                    let err = Error::PdClientError(format!(
                        "request pd http api failed with status: '{status}', body: '{}'",
                        preview.trim()
                    ));
                    if no_need_retry(status) {
                        return Err(err);
                    }
                    debug!(
                        url = raw_url.as_str(),
                        status = status.as_u16(),
                        error:% = err;
                        "[pd] http request url failed"
                    );
                    last_err = Some(err);
                }
                Err(err) => {
                    debug!(url = raw_url.as_str(), error:% = err; "[pd] http request url failed");
                    last_err = Some(err);
                }
            }
        }

        Err(last_err
            .unwrap_or_else(|| Error::PdClientError("no PD HTTP endpoints succeeded".to_owned())))
    }
}

// go: pd/client http.noNeedRetry L1
fn no_need_retry(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::NOT_FOUND | StatusCode::FORBIDDEN | StatusCode::BAD_REQUEST
    )
}

fn build_min_resolved_ts_path(store_ids: &[u64]) -> String {
    if store_ids.is_empty() {
        return MIN_RESOLVED_TS_PREFIX.to_owned();
    }
    let scope = store_ids
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(",");
    format!("{MIN_RESOLVED_TS_PREFIX}?scope={scope}")
}

fn normalize_base_url(raw: &str, tls: bool) -> Result<Uri> {
    let trimmed = raw.trim();
    let without_scheme = if trimmed.len() >= 8 && trimmed[..8].eq_ignore_ascii_case("https://") {
        &trimmed[8..]
    } else if trimmed.len() >= 7 && trimmed[..7].eq_ignore_ascii_case("http://") {
        &trimmed[7..]
    } else {
        trimmed
    };
    let authority = without_scheme.trim_end_matches('/');
    if authority.is_empty() {
        return Err(Error::PdClientError(format!("invalid PD HTTP URL: {raw}")));
    }
    let scheme = if tls { "https" } else { "http" };
    let uri: Uri = format!("{scheme}://{authority}")
        .parse()
        .map_err(|e| Error::PdClientError(format!("invalid PD HTTP URL '{raw}': {e}")))?;
    if uri.host().is_none() {
        return Err(Error::PdClientError(format!(
            "PD HTTP URL '{raw}' is missing host"
        )));
    }
    Ok(uri)
}

// Reuse the `ring` crypto provider already pulled in by `tonic` (no `aws-lc-rs`/C build) and
// construct configs explicitly without depending on process-global `CryptoProvider::install_default`.
#[allow(deprecated)]
fn crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

// go: client-go config.Security.ToTLSConfig L2
async fn build_rustls_config(security_mgr: &SecurityManager) -> Result<Arc<rustls::ClientConfig>> {
    let materials = security_mgr.load_tls_materials().await?;

    let mut roots = rustls::RootCertStore::empty();
    let mut ca_reader = Cursor::new(&materials.ca);
    let ca_certs: Vec<_> = rustls_pemfile::certs(&mut ca_reader)
        .collect::<std::result::Result<_, _>>()
        .map_err(|e| Error::PdClientError(format!("failed to parse PD CA PEM: {e}")))?;
    let (added, _) = roots.add_parsable_certificates(ca_certs);
    if added == 0 {
        return Err(Error::PdClientError(
            "no valid CA certificates found for PD HTTPS client".to_owned(),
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

fn build_get_request(path_and_query: &str, authority: &str) -> Result<Request<Empty<Bytes>>> {
    Request::builder()
        .method(Method::GET)
        .uri(path_and_query)
        .header(header::HOST, authority)
        .header(X_CALLER_ID_HEADER, DEFAULT_CALLER_ID)
        .body(Empty::<Bytes>::new())
        .map_err(|e| Error::PdClientError(format!("failed to build PD HTTP request: {e}")))
}

fn response_requests_close(headers: &http::HeaderMap) -> bool {
    headers.get_all(header::CONNECTION).iter().any(|val| {
        val.to_str().is_ok_and(|s| {
            s.split(',')
                .any(|token| token.trim().eq_ignore_ascii_case("close"))
        })
    })
}

async fn execute_on_conn(
    mut conn: CachedHttp1Conn,
    req: Request<Empty<Bytes>>,
) -> Result<(StatusCode, Vec<u8>, Option<CachedHttp1Conn>)> {
    conn.sender
        .ready()
        .await
        .map_err(|e| Error::PdClientError(format!("PD HTTP/1.1 connection not ready: {e}")))?;
    let resp = conn
        .sender
        .send_request(req)
        .await
        .map_err(|e| Error::PdClientError(format!("PD HTTP request failed: {e}")))?;
    let status = resp.status();
    let peer_close = response_requests_close(resp.headers());
    let collected = Limited::new(resp.into_body(), MAX_RESPONSE_BODY_BYTES)
        .collect()
        .await
        .map_err(|e| Error::PdClientError(format!("failed reading PD HTTP response body: {e}")))?;
    let reusable = if status == StatusCode::OK && !peer_close && !conn.sender.is_closed() {
        Some(conn)
    } else {
        None
    };
    Ok((status, collected.to_bytes().to_vec(), reusable))
}

async fn execute_on_conn_with_timeout(
    conn: CachedHttp1Conn,
    req: Request<Empty<Bytes>>,
    uri: &Uri,
    path_and_query: &str,
    timeout: Duration,
) -> Result<(StatusCode, Vec<u8>, Option<CachedHttp1Conn>)> {
    tokio::time::timeout(timeout, execute_on_conn(conn, req))
        .await
        .map_err(|_| {
            Error::PdClientError(format!(
                "PD HTTP request to '{uri}{path_and_query}' timed out after {timeout:?}"
            ))
        })?
}

async fn handshake_http1<I>(io: I, target_key: String) -> Result<CachedHttp1Conn>
where
    I: hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
{
    let (sender, conn) = hyper::client::conn::http1::handshake(io)
        .await
        .map_err(|e| Error::PdClientError(format!("PD HTTP/1.1 handshake failed: {e}")))?;
    let conn_guard = AbortOnDrop(tokio::spawn(async move {
        if let Err(err) = conn.await {
            debug!(error:% = err; "[pd] http/1.1 connection driver ended with error");
        }
    }));
    Ok(CachedHttp1Conn {
        target_key,
        sender,
        _conn_guard: conn_guard,
    })
}

async fn dial_and_execute_http1(
    uri: &Uri,
    target_key: &str,
    req: Request<Empty<Bytes>>,
    tls_config: Option<Arc<rustls::ClientConfig>>,
    timeout: Duration,
) -> Result<(StatusCode, Vec<u8>, Option<CachedHttp1Conn>)> {
    let raw_host = uri
        .host()
        .ok_or_else(|| Error::PdClientError(format!("PD HTTP URL '{uri}' missing host")))?;
    let connect_host = raw_host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(raw_host)
        .to_owned();
    let default_port = if tls_config.is_some() { 443 } else { 80 };
    let port = uri.port_u16().unwrap_or(default_port);
    let path_and_query = req.uri().to_string();
    let target_key = target_key.to_owned();

    tokio::time::timeout(timeout, async move {
        let stream = TcpStream::connect((connect_host.as_str(), port))
            .await
            .map_err(|e| {
                Error::PdClientError(format!(
                    "failed to connect to PD HTTP endpoint {connect_host}:{port}: {e}"
                ))
            })?;
        let _ = stream.set_nodelay(true);

        let conn = match tls_config {
            Some(cfg) => {
                let server_name = ServerName::try_from(connect_host.clone()).map_err(|e| {
                    Error::PdClientError(format!("invalid TLS server name '{connect_host}': {e}"))
                })?;
                let tls_stream = TlsConnector::from(cfg)
                    .connect(server_name, stream)
                    .await
                    .map_err(|e| {
                        Error::PdClientError(format!(
                            "TLS handshake with PD HTTP endpoint {connect_host}:{port} failed: {e}"
                        ))
                    })?;
                handshake_http1(TokioIo::new(tls_stream), target_key).await?
            }
            None => handshake_http1(TokioIo::new(stream), target_key).await?,
        };
        execute_on_conn(conn, req).await
    })
    .await
    .map_err(|_| {
        Error::PdClientError(format!(
            "PD HTTP request to '{uri}{path_and_query}' timed out after {timeout:?}"
        ))
    })?
}

#[cfg(test)]
async fn get_min_resolved_ts_by_stores_ids(
    urls: &[String],
    security_mgr: &SecurityManager,
    timeout: Duration,
    store_ids: &[u64],
) -> Result<(u64, HashMap<u64, u64>)> {
    PdHttpClient::new()
        .get_min_resolved_ts_by_stores_ids(urls, security_mgr, timeout, store_ids)
        .await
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

    async fn spawn_http_server(
        status: &'static str,
        body: &'static str,
        delay: Duration,
    ) -> (
        String,
        Arc<AtomicUsize>,
        Arc<std::sync::Mutex<Vec<String>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let hits = Arc::new(AtomicUsize::new(0));
        let paths = Arc::new(std::sync::Mutex::new(Vec::new()));
        let hits_c = hits.clone();
        let paths_c = paths.clone();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let hits_c = hits_c.clone();
                let paths_c = paths_c.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    if let Some(line) = req.lines().next() {
                        if let Some(path) = line.split_whitespace().nth(1) {
                            paths_c.lock().unwrap().push(path.to_owned());
                        }
                    }
                    hits_c.fetch_add(1, Ordering::SeqCst);
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                });
            }
        });
        (addr, hits, paths, handle)
    }

    #[tokio::test]
    async fn cluster_and_per_store_min_resolved_ts_over_http() {
        let (cluster_addr, cluster_hits, cluster_paths, cluster_srv) = spawn_http_server(
            "200 OK",
            r#"{"min_resolved_ts":456789,"is_real_time":true,"stores_min_resolved_ts":null}"#,
            Duration::ZERO,
        )
        .await;
        let sec = SecurityManager::default();
        let (ts, stores) = get_min_resolved_ts_by_stores_ids(
            &[format!("http://{cluster_addr}/")],
            &sec,
            Duration::from_secs(2),
            &[],
        )
        .await
        .unwrap();
        assert_eq!(ts, 456_789);
        assert!(stores.is_empty());
        assert_eq!(cluster_hits.load(Ordering::SeqCst), 1);
        assert_eq!(
            cluster_paths.lock().unwrap().as_slice(),
            &["/pd/api/v1/min-resolved-ts"]
        );

        let (store_addr, store_hits, store_paths, store_srv) = spawn_http_server(
            "200 OK",
            r#"{"min_resolved_ts":200,"is_real_time":true,"stores_min_resolved_ts":{"1":300,"2":200}}"#,
            Duration::ZERO,
        )
        .await;
        let (ts, stores) =
            get_min_resolved_ts_by_stores_ids(&[store_addr], &sec, Duration::from_secs(2), &[1, 2])
                .await
                .unwrap();
        assert_eq!(ts, 200);
        assert_eq!(stores.get(&1), Some(&300));
        assert_eq!(stores.get(&2), Some(&200));
        assert_eq!(store_hits.load(Ordering::SeqCst), 1);
        assert_eq!(
            store_paths.lock().unwrap().as_slice(),
            &["/pd/api/v1/min-resolved-ts?scope=1,2"]
        );

        cluster_srv.abort();
        store_srv.abort();
    }

    #[tokio::test]
    async fn non_real_time_failover_non_retryable_and_timeout() {
        let sec = SecurityManager::default();

        // 1. is_real_time == false returns an error immediately without retrying backup URLs.
        let (disabled_addr, disabled_hits, _, disabled_srv) = spawn_http_server(
            "200 OK",
            r#"{"min_resolved_ts":123,"is_real_time":false}"#,
            Duration::ZERO,
        )
        .await;
        let (good_addr, good_hits, _, good_srv) = spawn_http_server(
            "200 OK",
            r#"{"min_resolved_ts":999,"is_real_time":true}"#,
            Duration::ZERO,
        )
        .await;
        let err = get_min_resolved_ts_by_stores_ids(
            &[disabled_addr.clone(), good_addr.clone()],
            &sec,
            Duration::from_secs(2),
            &[],
        )
        .await
        .unwrap_err();
        assert!(
            err.to_string().contains("min resolved ts is not enabled"),
            "unexpected err: {err}"
        );
        assert_eq!(disabled_hits.load(Ordering::SeqCst), 1);
        assert_eq!(good_hits.load(Ordering::SeqCst), 0);

        // 2. HTTP 500 on leader fails over to second member URL.
        let (err500_addr, err500_hits, _, err500_srv) =
            spawn_http_server("500 Internal Server Error", "boom", Duration::ZERO).await;
        let (ts, _) = get_min_resolved_ts_by_stores_ids(
            &[err500_addr, good_addr.clone()],
            &sec,
            Duration::from_secs(2),
            &[],
        )
        .await
        .unwrap();
        assert_eq!(ts, 999);
        assert_eq!(err500_hits.load(Ordering::SeqCst), 1);
        assert_eq!(good_hits.load(Ordering::SeqCst), 1);

        // 3. HTTP 404 is non-retryable and does not hit the second URL.
        let (err404_addr, err404_hits, _, err404_srv) =
            spawn_http_server("404 Not Found", "missing", Duration::ZERO).await;
        let err = get_min_resolved_ts_by_stores_ids(
            &[err404_addr, good_addr.clone()],
            &sec,
            Duration::from_secs(2),
            &[],
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("404"), "unexpected err: {err}");
        assert_eq!(err404_hits.load(Ordering::SeqCst), 1);
        assert_eq!(good_hits.load(Ordering::SeqCst), 1);

        // 4. Slow server trips the per-request timeout.
        let (slow_addr, _, _, slow_srv) = spawn_http_server(
            "200 OK",
            r#"{"min_resolved_ts":555,"is_real_time":true}"#,
            Duration::from_millis(250),
        )
        .await;
        let err =
            get_min_resolved_ts_by_stores_ids(&[slow_addr], &sec, Duration::from_millis(50), &[])
                .await
                .unwrap_err();
        assert!(
            err.to_string().contains("timed out"),
            "unexpected err: {err}"
        );

        disabled_srv.abort();
        good_srv.abort();
        err500_srv.abort();
        err404_srv.abort();
        slow_srv.abort();
    }

    #[tokio::test]
    async fn https_ca_only_and_mtls_min_resolved_ts() {
        let temp = tempfile::tempdir().unwrap();
        let ca_path = temp.path().join("ca.pem");
        let client_cert_path = temp.path().join("client.pem");
        let client_key_path = temp.path().join("client-key.pem");
        std::fs::write(&ca_path, TEST_CA_CERT_PEM).unwrap();
        std::fs::write(&client_cert_path, TEST_CLIENT_CERT_PEM).unwrap();
        std::fs::write(&client_key_path, TEST_CLIENT_KEY_PEM).unwrap();

        let spawn_tls_server = |require_client_auth: bool| async move {
            let provider = crypto_provider();
            let server_certs: Vec<_> =
                rustls_pemfile::certs(&mut Cursor::new(TEST_SERVER_CERT_PEM.as_bytes()))
                    .collect::<std::result::Result<_, _>>()
                    .unwrap();
            let server_key =
                rustls_pemfile::private_key(&mut Cursor::new(TEST_SERVER_KEY_PEM.as_bytes()))
                    .unwrap()
                    .unwrap();

            let builder = rustls::ServerConfig::builder_with_provider(provider.clone())
                .with_safe_default_protocol_versions()
                .unwrap();
            let mut server_cfg = if require_client_auth {
                let mut roots = rustls::RootCertStore::empty();
                let ca_certs: Vec<_> =
                    rustls_pemfile::certs(&mut Cursor::new(TEST_CA_CERT_PEM.as_bytes()))
                        .collect::<std::result::Result<_, _>>()
                        .unwrap();
                roots.add_parsable_certificates(ca_certs);
                let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
                    Arc::new(roots),
                    provider,
                )
                .build()
                .unwrap();
                builder
                    .with_client_cert_verifier(verifier)
                    .with_single_cert(server_certs, server_key)
                    .unwrap()
            } else {
                builder
                    .with_no_client_auth()
                    .with_single_cert(server_certs, server_key)
                    .unwrap()
            };
            server_cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
            let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_cfg));

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let handle = tokio::spawn(async move {
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        break;
                    };
                    let acceptor = acceptor.clone();
                    tokio::spawn(async move {
                        let Ok(mut tls_stream) = acceptor.accept(stream).await else {
                            return;
                        };
                        let mut buf = [0u8; 4096];
                        let _ = tls_stream.read(&mut buf).await;
                        let body = r#"{"min_resolved_ts":888000,"is_real_time":true}"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = tls_stream.write_all(resp.as_bytes()).await;
                    });
                }
            });
            (addr, handle)
        };

        // CA-only TLS (also verifies http:// input URL is rewritten to https:// when TLS is enabled).
        let (tls_addr, tls_srv) = spawn_tls_server(false).await;
        let ca_mgr = SecurityManager::load_ca_only(&ca_path).unwrap();
        let (ts, _) = get_min_resolved_ts_by_stores_ids(
            &[format!("http://{tls_addr}")],
            &ca_mgr,
            Duration::from_secs(2),
            &[],
        )
        .await
        .unwrap();
        assert_eq!(ts, 888_000);

        // mTLS server rejects CA-only client and accepts client with valid identity.
        let (mtls_addr, mtls_srv) = spawn_tls_server(true).await;
        assert!(get_min_resolved_ts_by_stores_ids(
            &[format!("https://{mtls_addr}")],
            &ca_mgr,
            Duration::from_secs(2),
            &[],
        )
        .await
        .is_err());

        let mtls_mgr =
            SecurityManager::load(&ca_path, &client_cert_path, &client_key_path).unwrap();
        let (ts, _) = get_min_resolved_ts_by_stores_ids(
            &[format!("https://{mtls_addr}")],
            &mtls_mgr,
            Duration::from_secs(2),
            &[],
        )
        .await
        .unwrap();
        assert_eq!(ts, 888_000);

        tls_srv.abort();
        mtls_srv.abort();
    }

    async fn spawn_keepalive_http_server(
        ts_value: u64,
        max_reqs_per_conn: usize,
    ) -> (
        String,
        Arc<AtomicUsize>,
        Arc<AtomicUsize>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let accepts = Arc::new(AtomicUsize::new(0));
        let requests = Arc::new(AtomicUsize::new(0));
        let accepts_c = accepts.clone();
        let requests_c = requests.clone();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                accepts_c.fetch_add(1, Ordering::SeqCst);
                let requests_c = requests_c.clone();
                tokio::spawn(async move {
                    let mut served = 0usize;
                    let mut buf = [0u8; 4096];
                    while served < max_reqs_per_conn {
                        let Ok(n) = stream.read(&mut buf).await else {
                            break;
                        };
                        if n == 0 {
                            break;
                        }
                        served += 1;
                        requests_c.fetch_add(1, Ordering::SeqCst);
                        let body = format!(
                            r#"{{"min_resolved_ts":{ts_value},"is_real_time":true,"stores_min_resolved_ts":null}}"#
                        );
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                            body.len()
                        );
                        if stream.write_all(resp.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        (addr, accepts, requests, handle)
    }

    #[tokio::test]
    async fn reuses_http1_keepalive_connection_and_mtls_session_across_requests() {
        // 1. Plaintext HTTP/1.1 keep-alive: 3 requests reuse 1 TCP connection.
        let (http_addr, tcp_accepts, http_reqs, http_srv) =
            spawn_keepalive_http_server(111_000, 10).await;
        let client = PdHttpClient::new();
        let sec = SecurityManager::default();
        for _ in 0..3 {
            let (ts, _) = client
                .get_min_resolved_ts_by_stores_ids(
                    &[format!("http://{http_addr}")],
                    &sec,
                    Duration::from_secs(2),
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(ts, 111_000);
        }
        assert_eq!(http_reqs.load(Ordering::SeqCst), 3);
        assert_eq!(tcp_accepts.load(Ordering::SeqCst), 1);

        // 2. mTLS HTTPS keep-alive: 3 requests reuse 1 TLS handshake & connection.
        let temp = tempfile::tempdir().unwrap();
        let ca_path = temp.path().join("ca.pem");
        let client_cert_path = temp.path().join("client.pem");
        let client_key_path = temp.path().join("client-key.pem");
        std::fs::write(&ca_path, TEST_CA_CERT_PEM).unwrap();
        std::fs::write(&client_cert_path, TEST_CLIENT_CERT_PEM).unwrap();
        std::fs::write(&client_key_path, TEST_CLIENT_KEY_PEM).unwrap();

        let provider = crypto_provider();
        let server_certs: Vec<_> =
            rustls_pemfile::certs(&mut Cursor::new(TEST_SERVER_CERT_PEM.as_bytes()))
                .collect::<std::result::Result<_, _>>()
                .unwrap();
        let server_key =
            rustls_pemfile::private_key(&mut Cursor::new(TEST_SERVER_KEY_PEM.as_bytes()))
                .unwrap()
                .unwrap();
        let mut roots = rustls::RootCertStore::empty();
        let ca_certs: Vec<_> = rustls_pemfile::certs(&mut Cursor::new(TEST_CA_CERT_PEM.as_bytes()))
            .collect::<std::result::Result<_, _>>()
            .unwrap();
        roots.add_parsable_certificates(ca_certs);
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(roots),
            provider.clone(),
        )
        .build()
        .unwrap();
        let mut server_cfg = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_client_cert_verifier(verifier)
            .with_single_cert(server_certs, server_key)
            .unwrap();
        server_cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_cfg));

        let tls_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tls_addr = tls_listener.local_addr().unwrap().to_string();
        let tls_handshakes = Arc::new(AtomicUsize::new(0));
        let tls_reqs = Arc::new(AtomicUsize::new(0));
        let tls_handshakes_c = tls_handshakes.clone();
        let tls_reqs_c = tls_reqs.clone();
        let tls_srv = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = tls_listener.accept().await else {
                    break;
                };
                let acceptor = acceptor.clone();
                let tls_handshakes_c = tls_handshakes_c.clone();
                let tls_reqs_c = tls_reqs_c.clone();
                tokio::spawn(async move {
                    let Ok(mut tls_stream) = acceptor.accept(stream).await else {
                        return;
                    };
                    tls_handshakes_c.fetch_add(1, Ordering::SeqCst);
                    let mut buf = [0u8; 4096];
                    loop {
                        let Ok(n) = tls_stream.read(&mut buf).await else {
                            break;
                        };
                        if n == 0 {
                            break;
                        }
                        tls_reqs_c.fetch_add(1, Ordering::SeqCst);
                        let body = r#"{"min_resolved_ts":222000,"is_real_time":true}"#;
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                            body.len()
                        );
                        if tls_stream.write_all(resp.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let mtls_client = PdHttpClient::new();
        let mtls_mgr =
            SecurityManager::load(&ca_path, &client_cert_path, &client_key_path).unwrap();
        for _ in 0..3 {
            let (ts, _) = mtls_client
                .get_min_resolved_ts_by_stores_ids(
                    &[format!("https://{tls_addr}")],
                    &mtls_mgr,
                    Duration::from_secs(2),
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(ts, 222_000);
        }
        assert_eq!(tls_reqs.load(Ordering::SeqCst), 3);
        assert_eq!(tls_handshakes.load(Ordering::SeqCst), 1);

        http_srv.abort();
        tls_srv.abort();
    }

    #[tokio::test]
    async fn retries_once_when_cached_connection_drops_on_second_request() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let accepts = Arc::new(AtomicUsize::new(0));
        let completed = Arc::new(AtomicUsize::new(0));
        let accepts_c = accepts.clone();
        let completed_c = completed.clone();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let conn_num = accepts_c.fetch_add(1, Ordering::SeqCst) + 1;
                let completed_c = completed_c.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let Ok(n) = stream.read(&mut buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    let body = r#"{"min_resolved_ts":333000,"is_real_time":true,"stores_min_resolved_ts":null}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    if stream.write_all(resp.as_bytes()).await.is_err() {
                        return;
                    }
                    completed_c.fetch_add(1, Ordering::SeqCst);

                    if conn_num == 1 {
                        // Keep socket #1 open so `take_cached_conn` hands it out for request 2,
                        // then drop without replying once request 2 arrives on the reused socket.
                        let _ = stream.read(&mut buf).await;
                    }
                });
            }
        });

        let sec = SecurityManager::default();
        let client = PdHttpClient::new();
        let (ts, _) = client
            .get_min_resolved_ts_by_stores_ids(
                &[format!("http://{addr}")],
                &sec,
                Duration::from_secs(2),
                &[],
            )
            .await
            .unwrap();
        assert_eq!(ts, 333_000);
        assert_eq!(accepts.load(Ordering::SeqCst), 1);
        assert_eq!(completed.load(Ordering::SeqCst), 1);

        // Immediately issue request 2 on the still-open cached socket: server closes on read,
        // exercising the retry-once fresh dial path.
        let (ts, _) = client
            .get_min_resolved_ts_by_stores_ids(
                &[format!("http://{addr}")],
                &sec,
                Duration::from_secs(2),
                &[],
            )
            .await
            .unwrap();
        assert_eq!(ts, 333_000);
        assert_eq!(accepts.load(Ordering::SeqCst), 2);
        assert_eq!(completed.load(Ordering::SeqCst), 2);

        srv.abort();
    }

    #[tokio::test]
    async fn switches_away_from_open_cached_connection_on_pd_leader_change_and_reset() {
        let sec = SecurityManager::default();
        let client = PdHttpClient::new();

        // leader1 keeps its HTTP/1.1 connection open across requests so `take_cached_conn` MUST
        // reject it by `target_key` (not `is_closed()`) when the leader URL changes.
        let (leader1_addr, l1_accepts, l1_reqs, l1_srv) =
            spawn_keepalive_http_server(333_000, 10).await;
        let (leader2_addr, l2_accepts, l2_reqs, l2_srv) =
            spawn_keepalive_http_server(444_000, 10).await;

        let (ts, _) = client
            .get_min_resolved_ts_by_stores_ids(
                &[format!("http://{leader1_addr}")],
                &sec,
                Duration::from_secs(2),
                &[],
            )
            .await
            .unwrap();
        assert_eq!(ts, 333_000);
        assert_eq!(l1_accepts.load(Ordering::SeqCst), 1);
        assert_eq!(l1_reqs.load(Ordering::SeqCst), 1);

        // Leader switches to leader2 while leader1's cached socket is still open:
        // must hit leader2 (never leader1) and then reuse leader2's connection.
        for expected_l2_reqs in 1..=2 {
            let (ts, _) = client
                .get_min_resolved_ts_by_stores_ids(
                    &[
                        format!("http://{leader2_addr}"),
                        format!("http://{leader1_addr}"),
                    ],
                    &sec,
                    Duration::from_secs(2),
                    &[],
                )
                .await
                .unwrap();
            assert_eq!(ts, 444_000);
            assert_eq!(l1_reqs.load(Ordering::SeqCst), 1);
            assert_eq!(l2_reqs.load(Ordering::SeqCst), expected_l2_reqs);
            assert_eq!(l2_accepts.load(Ordering::SeqCst), 1);
        }

        // Explicit reset (called on PD reconnect) drops the cached socket so the next request
        // dials a fresh connection.
        client.reset().await;
        let (ts, _) = client
            .get_min_resolved_ts_by_stores_ids(
                &[format!("http://{leader2_addr}")],
                &sec,
                Duration::from_secs(2),
                &[],
            )
            .await
            .unwrap();
        assert_eq!(ts, 444_000);
        assert_eq!(l2_reqs.load(Ordering::SeqCst), 3);
        assert_eq!(l2_accepts.load(Ordering::SeqCst), 2);

        l1_srv.abort();
        l2_srv.abort();
    }
}
