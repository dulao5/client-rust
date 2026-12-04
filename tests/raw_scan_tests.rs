#![cfg(feature = "integration-tests")]
#![allow(clippy::result_large_err)]

mod common;
use common::*;
use serial_test::serial;
use tikv_client::Config;
use tikv_client::Key;
use tikv_client::KvPair;
use tikv_client::RawClient;
use tikv_client::Result;

#[tokio::test]
#[serial]
async fn raw_scan_reverse_multi_region_and_empty_bounds_live() -> Result<()> {
    init().await?;
    let client =
        RawClient::new_with_config(pd_addrs(), Config::default().with_default_keyspace()).await?;

    // Seed 9 keys and split them across 3 distinct TiKV regions:
    // R1: [..rrev_04), R2: [rrev_04..rrev_07), R3: [rrev_07..)
    for i in 1..=9u8 {
        client
            .put(
                format!("rrev_{i:02}").into_bytes(),
                format!("val_{i:02}").into_bytes(),
            )
            .await?;
    }
    ctl::split_region_at_raw_key(b"rrev_04").await?;
    ctl::split_region_at_raw_key(b"rrev_07").await?;
    let r1 = ctl::find_region_for_raw_key(b"rrev_01").await?;
    let r2 = ctl::find_region_for_raw_key(b"rrev_04").await?;
    let r3 = ctl::find_region_for_raw_key(b"rrev_07").await?;
    assert!(
        r1.id != r2.id && r2.id != r3.id && r1.id != r3.id,
        "expected 3 distinct raw regions, got r1={}, r2={}, r3={}",
        r1.id,
        r2.id,
        r3.id
    );

    // 1. Full multi-region reverse scan returns all 9 keys in strictly descending global order.
    let all = client
        .scan_reverse(b"rrev_01".to_vec()..b"rrev_99".to_vec(), 20)
        .await?;
    let expected_all: Vec<KvPair> = (1..=9u8)
        .rev()
        .map(|i| {
            KvPair(
                format!("rrev_{i:02}").into_bytes().into(),
                format!("val_{i:02}").into_bytes(),
            )
        })
        .collect();
    assert_eq!(all, expected_all);

    // 2. Open-ended reverse key scan with limit=3 returns the top 3 keys from region 3.
    let top3 = client.scan_keys_reverse(b"rrev_01".to_vec().., 3).await?;
    assert_eq!(
        top3,
        vec![
            Key::from(b"rrev_09".to_vec()),
            Key::from(b"rrev_08".to_vec()),
            Key::from(b"rrev_07".to_vec()),
        ]
    );

    // 3. Sub-range reverse scan across all 3 regions [rrev_03, rrev_08).
    let sub = client
        .scan_keys_reverse(b"rrev_03".to_vec()..b"rrev_08".to_vec(), 20)
        .await?;
    assert_eq!(
        sub,
        vec![
            Key::from(b"rrev_07".to_vec()),
            Key::from(b"rrev_06".to_vec()),
            Key::from(b"rrev_05".to_vec()),
            Key::from(b"rrev_04".to_vec()),
            Key::from(b"rrev_03".to_vec()),
        ]
    );

    // 4. Inverted / empty ranges are no-ops and never delete seeded keys.
    assert!(client
        .scan(b"rrev_09".to_vec()..b"rrev_01".to_vec(), 10)
        .await?
        .is_empty());
    assert!(client
        .scan_reverse(b"rrev_09".to_vec()..b"rrev_01".to_vec(), 10)
        .await?
        .is_empty());
    client
        .delete_range(b"rrev_09".to_vec()..b"rrev_01".to_vec())
        .await?;
    client
        .delete_range(b"rrev_05".to_vec()..b"rrev_05".to_vec())
        .await?;
    assert_eq!(
        client.get(b"rrev_05".to_vec()).await?,
        Some(b"val_05".to_vec())
    );

    Ok(())
}
