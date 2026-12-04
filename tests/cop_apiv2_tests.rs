#![cfg(feature = "integration-tests")]
#![allow(clippy::result_large_err)]

mod common;
use common::*;
use serial_test::serial;
use std::time::Duration;
use tikv_client::proto::coprocessor;
use tikv_client::transaction::REQ_TYPE_CHECKSUM;
use tikv_client::Backoff;
use tikv_client::Config;
use tikv_client::Result;
use tikv_client::TransactionClient;
use tikv_client::TransactionOptions;

#[tokio::test]
#[serial]
async fn txn_cop_sender_apiv2_default_keyspace_live() -> Result<()> {
    init().await?;
    let client =
        TransactionClient::new_with_config(pd_addrs(), Config::default().with_default_keyspace())
            .await?;

    // Seed a committed key under API v2 default keyspace.
    let mut seed = client.begin_pessimistic().await?;
    seed.put(b"cop_apiv2_k1".to_vec(), b"v1".to_vec()).await?;
    seed.commit().await?;

    // 1. Construct CopSender on an API v2 default-keyspace transaction (previously rejected).
    let txn = client
        .begin_with_options(TransactionOptions::new_optimistic().read_only())
        .await?;
    let cop = txn.cop_sender()?;

    let mut bo = Backoff::time_budget(10_000).start();
    let locs = cop
        .locate_key_ranges(
            &mut bo,
            &[(b"cop_apiv2_".to_vec(), b"cop_apiv2_z".to_vec())],
        )
        .await?;
    assert!(!locs.is_empty(), "expected at least one region location");

    // 2. Send a real REQ_TYPE_CHECKSUM coprocessor RPC (tipb.ChecksumRequest { algorithm: Crc64Xor = 1 } -> [0x10, 0x01])
    //    over the logical range and verify TiKV v8.5.8 accepts API v2 Context + encoded range and
    //    returns non-empty checksum data covering the seeded key.
    let mut req = coprocessor::Request {
        tp: REQ_TYPE_CHECKSUM,
        start_ts: cop.start_ts(),
        data: vec![0x10, 0x01],
        ranges: vec![coprocessor::KeyRange {
            start: b"cop_apiv2_a".to_vec(),
            end: b"cop_apiv2_z".to_vec(),
        }],
        ..Default::default()
    };
    let mut saw_data = false;
    for loc in &locs {
        req.ranges = vec![coprocessor::KeyRange {
            start: b"cop_apiv2_a".to_vec(),
            end: b"cop_apiv2_z".to_vec(),
        }];
        let res = cop
            .send(&mut bo, &loc.ver_id, req.clone(), Duration::from_secs(10))
            .await?;
        assert!(
            res.resp.other_error.is_empty(),
            "unexpected TiKV coprocessor other_error: {}",
            res.resp.other_error
        );
        assert!(
            res.resp.region_error.is_none(),
            "unexpected region_error: {:?}",
            res.resp.region_error
        );
        if !res.resp.data.is_empty() {
            saw_data = true;
        }
    }
    assert!(
        saw_data,
        "expected non-empty ChecksumResponse from live API v2 TiKV"
    );

    // 3. Compare checksum over `[cop_apiv2_a, cop_apiv2_z)` (contains `cop_apiv2_k1`) against an
    //    empty range `[cop_apiv2_none_a, cop_apiv2_none_z)` to prove TiKV actually scanned the
    //    API v2 keyspace-prefixed key rather than returning an empty checksum.
    let populated_data = cop
        .send(
            &mut bo,
            &locs[0].ver_id,
            coprocessor::Request {
                tp: REQ_TYPE_CHECKSUM,
                start_ts: cop.start_ts(),
                data: vec![0x10, 0x01],
                ranges: vec![coprocessor::KeyRange {
                    start: b"cop_apiv2_k0".to_vec(),
                    end: b"cop_apiv2_k9".to_vec(),
                }],
                ..Default::default()
            },
            Duration::from_secs(10),
        )
        .await?
        .resp
        .data;
    let empty_data = cop
        .send(
            &mut bo,
            &locs[0].ver_id,
            coprocessor::Request {
                tp: REQ_TYPE_CHECKSUM,
                start_ts: cop.start_ts(),
                data: vec![0x10, 0x01],
                ranges: vec![coprocessor::KeyRange {
                    start: b"cop_apiv2_zzz0".to_vec(),
                    end: b"cop_apiv2_zzz9".to_vec(),
                }],
                ..Default::default()
            },
            Duration::from_secs(10),
        )
        .await?
        .resp
        .data;
    assert_ne!(
        populated_data, empty_data,
        "populated keyspace range checksum must differ from empty range checksum"
    );

    Ok(())
}
