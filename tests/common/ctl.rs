// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
//! The module provides some utility functions to control and get information
//! from PD, using its HTTP API.

use std::time::{Duration, Instant};

use tikv_client::Error;
use tokio::time::sleep;

use super::pd_addrs;
use crate::common::Result;

/// API V2 default keyspace (id = 0) transactional key prefix (`'x'`, 0, 0, 0).
const DEFAULT_TXN_KEYSPACE_PREFIX: [u8; 4] = [b'x', 0, 0, 0];
/// API V2 default keyspace (id = 0) raw key prefix (`'r'`, 0, 0, 0).
const DEFAULT_RAW_KEYSPACE_PREFIX: [u8; 4] = [b'r', 0, 0, 0];

/// Encodes `data` in TiKV's memcomparable byte format (`codec::bytes::encode_bytes`) so it can
/// be compared directly against region `start_key` / `end_key` returned by PD HTTP APIs.
fn encode_memcomparable(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity((data.len() / 8 + 1) * 9);
    let mut idx = 0;
    loop {
        let remain = data.len() - idx;
        if remain >= 8 {
            out.extend_from_slice(&data[idx..idx + 8]);
            out.push(0xff);
            idx += 8;
        } else {
            out.extend_from_slice(&data[idx..]);
            let pad = 8 - remain;
            out.resize(out.len() + pad, 0);
            out.push(0xff - (pad as u8));
            break;
        }
    }
    out
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

fn hex_decode(s: &str) -> Vec<u8> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    let mut i = 0;
    while i + 1 < bytes.len() {
        let hi = (bytes[i] as char).to_digit(16).unwrap_or(0) as u8;
        let lo = (bytes[i + 1] as char).to_digit(16).unwrap_or(0) as u8;
        out.push((hi << 4) | lo);
        i += 2;
    }
    out
}

fn default_txn_logical_key(user_key: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(DEFAULT_TXN_KEYSPACE_PREFIX.len() + user_key.len());
    key.extend_from_slice(&DEFAULT_TXN_KEYSPACE_PREFIX);
    key.extend_from_slice(user_key);
    key
}

fn default_raw_logical_key(user_key: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(DEFAULT_RAW_KEYSPACE_PREFIX.len() + user_key.len());
    key.extend_from_slice(&DEFAULT_RAW_KEYSPACE_PREFIX);
    key.extend_from_slice(user_key);
    key
}

/// Snapshot of a region entry from `GET /pd/api/v1/regions`.
#[derive(Debug, Clone)]
pub struct PdRegionMeta {
    pub id: u64,
    pub start_key: Vec<u8>,
    pub end_key: Vec<u8>,
    pub version: u64,
}

pub async fn get_region_count() -> Result<u64> {
    let res = reqwest::get(format!("http://{}/pd/api/v1/regions", pd_addrs()[0]))
        .await
        .map_err(|e| Error::StringError(e.to_string()))?;

    let body = res
        .text()
        .await
        .map_err(|e| Error::StringError(e.to_string()))?;
    let value: serde_json::Value = serde_json::from_str(body.as_ref()).unwrap_or_else(|err| {
        panic!("invalid body: {:?}, error: {:?}", body, err);
    });
    value["count"]
        .as_u64()
        .ok_or_else(|| Error::StringError("pd region count does not return an integer".to_owned()))
}

/// Locates the region currently containing transactional `user_key` (in default API V2 keyspace)
/// via PD's HTTP `/pd/api/v1/regions` endpoint.
pub async fn find_region_for_txn_key(user_key: &[u8]) -> Result<PdRegionMeta> {
    let encoded = encode_memcomparable(&default_txn_logical_key(user_key));
    let res = reqwest::get(format!("http://{}/pd/api/v1/regions", pd_addrs()[0]))
        .await
        .map_err(|e| Error::StringError(e.to_string()))?;
    let body = res
        .text()
        .await
        .map_err(|e| Error::StringError(e.to_string()))?;
    let value: serde_json::Value = serde_json::from_str(&body)
        .map_err(|e| Error::StringError(format!("invalid PD regions JSON: {e}")))?;
    let regions = value["regions"]
        .as_array()
        .ok_or_else(|| Error::StringError("PD regions response missing 'regions' array".into()))?;
    for r in regions {
        let id = r["id"].as_u64().unwrap_or(0);
        let start_key = hex_decode(r["start_key"].as_str().unwrap_or(""));
        let end_key = hex_decode(r["end_key"].as_str().unwrap_or(""));
        let version = r["epoch"]["version"].as_u64().unwrap_or(0);
        let after_start = start_key.is_empty() || encoded >= start_key;
        let before_end = end_key.is_empty() || encoded < end_key;
        if after_start && before_end {
            return Ok(PdRegionMeta {
                id,
                start_key,
                end_key,
                version,
            });
        }
    }
    Err(Error::StringError(format!(
        "no region found containing key {:?}",
        user_key
    )))
}

/// Requests PD to split the region containing `user_key` at `user_key` via `POST /pd/api/v1/operators`
/// (`split-region` with `policy: "usekey"`) and waits until PD reports the split took effect
/// (region ID or epoch version changes). Returns the updated region metadata for `user_key`.
pub async fn split_region_at_txn_key(user_key: &[u8]) -> Result<PdRegionMeta> {
    let before = find_region_for_txn_key(user_key).await?;
    let logical_key = default_txn_logical_key(user_key);
    let encoded_key = encode_memcomparable(&logical_key);
    if before.start_key == encoded_key {
        // Already split exactly at `user_key`.
        return Ok(before);
    }

    let client = reqwest::Client::new();
    let url = format!("http://{}/pd/api/v1/operators", pd_addrs()[0]);
    let payload = serde_json::json!({
        "name": "split-region",
        "region_id": before.id,
        "policy": "usekey",
        "keys": [hex_encode(&encoded_key)],
    });
    let resp = client
        .post(&url)
        .json(&payload)
        .send()
        .await
        .map_err(|e| Error::StringError(format!("PD split-region request failed: {e}")))?;
    if !resp.status().is_success() {
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        return Err(Error::StringError(format!(
            "PD split-region operator failed ({status}): {text}"
        )));
    }

    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        let now = find_region_for_txn_key(user_key).await?;
        if now.id != before.id || now.version > before.version {
            return Ok(now);
        }
        sleep(Duration::from_millis(100)).await;
    }
    Err(Error::StringError(format!(
        "timed out waiting for region {} to split at {:?}",
        before.id, user_key
    )))
}

/// Locates the region currently containing raw `user_key` (in default API V2 keyspace)
/// via PD's HTTP `/pd/api/v1/regions` endpoint.
pub async fn find_region_for_raw_key(user_key: &[u8]) -> Result<PdRegionMeta> {
    let encoded = encode_memcomparable(&default_raw_logical_key(user_key));
    let res = reqwest::get(format!("http://{}/pd/api/v1/regions", pd_addrs()[0]))
        .await
        .map_err(|e| Error::StringError(e.to_string()))?;
    let body = res
        .text()
        .await
        .map_err(|e| Error::StringError(e.to_string()))?;
    let value: serde_json::Value = serde_json::from_str(&body)
        .map_err(|e| Error::StringError(format!("invalid PD regions JSON: {e}")))?;
    let regions = value["regions"]
        .as_array()
        .ok_or_else(|| Error::StringError("PD regions response missing 'regions' array".into()))?;
    for r in regions {
        let id = r["id"].as_u64().unwrap_or(0);
        let start_key = hex_decode(r["start_key"].as_str().unwrap_or(""));
        let end_key = hex_decode(r["end_key"].as_str().unwrap_or(""));
        let version = r["epoch"]["version"].as_u64().unwrap_or(0);
        let after_start = start_key.is_empty() || encoded >= start_key;
        let before_end = end_key.is_empty() || encoded < end_key;
        if after_start && before_end {
            return Ok(PdRegionMeta {
                id,
                start_key,
                end_key,
                version,
            });
        }
    }
    Err(Error::StringError(format!(
        "no region found containing raw key {:?}",
        user_key
    )))
}

/// Requests PD to split the region containing raw `user_key` at `user_key` and waits until PD
/// reflects the split.
pub async fn split_region_at_raw_key(user_key: &[u8]) -> Result<PdRegionMeta> {
    let before = find_region_for_raw_key(user_key).await?;
    let logical_key = default_raw_logical_key(user_key);
    let encoded_key = encode_memcomparable(&logical_key);
    if before.start_key == encoded_key {
        return Ok(before);
    }

    let client = reqwest::Client::new();
    let url = format!("http://{}/pd/api/v1/operators", pd_addrs()[0]);
    let payload = serde_json::json!({
        "name": "split-region",
        "region_id": before.id,
        "policy": "usekey",
        "keys": [hex_encode(&encoded_key)],
    });
    let resp = client
        .post(&url)
        .json(&payload)
        .send()
        .await
        .map_err(|e| Error::StringError(format!("PD split-region request failed: {e}")))?;
    if !resp.status().is_success() {
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        return Err(Error::StringError(format!(
            "PD split-region operator failed ({status}): {text}"
        )));
    }

    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        let now = find_region_for_raw_key(user_key).await?;
        if now.id != before.id || now.version > before.version {
            return Ok(now);
        }
        sleep(Duration::from_millis(100)).await;
    }
    Err(Error::StringError(format!(
        "timed out waiting for raw region {} to split at {:?}",
        before.id, user_key
    )))
}
