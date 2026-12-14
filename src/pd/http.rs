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

async fn drive_http1_request<I>(io: I, req: Request<Empty<Bytes>>) -> Result<(StatusCode, Vec<u8>)>
where
    I: hyper::rt::Read + hyper::rt::Write + Unpin + Send + 'static,
{
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
        .await
        .map_err(|e| Error::PdClientError(format!("PD HTTP/1.1 handshake failed: {e}")))?;
    let _conn_guard = AbortOnDrop(tokio::spawn(async move {
        if let Err(err) = conn.await {
            debug!(error:% = err; "[pd] http/1.1 connection driver ended with error");
        }
    }));

    let resp = sender
        .send_request(req)
        .await
        .map_err(|e| Error::PdClientError(format!("PD HTTP request failed: {e}")))?;
    let status = resp.status();
    let collected = Limited::new(resp.into_body(), MAX_RESPONSE_BODY_BYTES)
        .collect()
        .await
        .map_err(|e| Error::PdClientError(format!("failed reading PD HTTP response body: {e}")))?;
    Ok((status, collected.to_bytes().to_vec()))
}

async fn send_http1_get(
    uri: &Uri,
    path_and_query: &str,
    tls_config: Option<&Arc<rustls::ClientConfig>>,
    timeout: Duration,
) -> Result<(StatusCode, Vec<u8>)> {
    let authority = uri
        .authority()
        .ok_or_else(|| Error::PdClientError(format!("PD HTTP URL '{uri}' missing authority")))?;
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

    let req = Request::builder()
        .method(Method::GET)
        .uri(path_and_query)
        .header(header::HOST, authority.as_str())
        .header(X_CALLER_ID_HEADER, DEFAULT_CALLER_ID)
        .header(header::CONNECTION, "close")
        .body(Empty::<Bytes>::new())
        .map_err(|e| Error::PdClientError(format!("failed to build PD HTTP request: {e}")))?;

    let tls_config = tls_config.cloned();
    tokio::time::timeout(timeout, async move {
        let stream = TcpStream::connect((connect_host.as_str(), port))
            .await
            .map_err(|e| {
                Error::PdClientError(format!(
                    "failed to connect to PD HTTP endpoint {connect_host}:{port}: {e}"
                ))
            })?;
        let _ = stream.set_nodelay(true);

        match tls_config {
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
                drive_http1_request(TokioIo::new(tls_stream), req).await
            }
            None => drive_http1_request(TokioIo::new(stream), req).await,
        }
    })
    .await
    .map_err(|_| {
        Error::PdClientError(format!(
            "PD HTTP request to '{uri}{path_and_query}' timed out after {timeout:?}"
        ))
    })?
}

// go: pd/client http.client.GetMinResolvedTSByStoresIDs L2
/// Query PD's HTTP `/pd/api/v1/min-resolved-ts` endpoint across `urls` (trying leader first, then
/// followers on transport/5xx errors).
///
/// - When `store_ids` is empty, queries cluster-level `min_resolved_ts`.
/// - When `store_ids` is non-empty, passes `?scope=id1,id2,...` and returns both the scope-level
///   `min_resolved_ts` and per-store `stores_min_resolved_ts`.
/// - Returns an error when `is_real_time` is `false` (matching Go `pd/client/http/interface.go:1036`).
pub(crate) async fn get_min_resolved_ts_by_stores_ids(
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
    let tls_config = if tls_enabled {
        Some(build_rustls_config(security_mgr).await?)
    } else {
        None
    };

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

        match send_http1_get(&uri, &path_and_query, tls_config.as_ref(), timeout).await {
            Ok((status, body)) if status == StatusCode::OK => {
                let parsed: MinResolvedTsResponse = serde_json::from_slice(&body).map_err(|e| {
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
}
