#![cfg(feature = "integration-tests")]
#![allow(clippy::result_large_err)]

mod common;
use common::*;
use serial_test::serial;
use tikv_client::Config;
use tikv_client::Result;
use tikv_client::RetryOptions;
use tikv_client::TransactionClient;
use tikv_client::TransactionOptions;

#[tokio::test]
#[serial]
async fn txn_check_not_exists_insert_delete_commit_and_empty_commit_status() -> Result<()> {
    init().await?;
    let client =
        TransactionClient::new_with_config(pd_addrs(), Config::default().with_default_keyspace())
            .await?;

    // 1. Optimistic 2PC: insert(k1) + delete(k1) + put(k2, v2) must commit cleanly without
    //    TxnLockNotFound on k1.
    let mut txn1 = client
        .begin_with_options(TransactionOptions::new_optimistic())
        .await?;
    txn1.insert(b"cne_k1".to_vec(), b"tmp".to_vec()).await?;
    txn1.delete(b"cne_k1".to_vec()).await?;
    txn1.put(b"cne_k2".to_vec(), b"v2".to_vec()).await?;
    assert!(txn1.commit().await?.is_some());

    // 2. Optimistic async commit: insert(k3) + delete(k3) + put(k4, v4) + put(k5, v5).
    let mut txn2 = client
        .begin_with_options(TransactionOptions::new_optimistic().use_async_commit())
        .await?;
    txn2.insert(b"cne_k3".to_vec(), b"tmp".to_vec()).await?;
    txn2.put(b"cne_k4".to_vec(), b"v4".to_vec()).await?;
    txn2.put(b"cne_k5".to_vec(), b"v5".to_vec()).await?;
    txn2.delete(b"cne_k3".to_vec()).await?;
    assert!(txn2.commit().await?.is_some());

    // 3. All-CheckNotExists optimistic txn (`insert(k6) + delete(k6)`): succeeds with Ok(None),
    //    marks Committed, and rejects subsequent commit/rollback.
    let mut txn3 = client
        .begin_with_options(TransactionOptions::new_optimistic().use_async_commit())
        .await?;
    txn3.insert(b"cne_k6".to_vec(), b"tmp".to_vec()).await?;
    txn3.delete(b"cne_k6".to_vec()).await?;
    assert_eq!(txn3.commit().await?, None);
    assert!(matches!(
        txn3.commit().await,
        Err(tikv_client::Error::OperationAfterCommitError)
    ));
    assert!(matches!(
        txn3.rollback().await,
        Err(tikv_client::Error::OperationAfterCommitError)
    ));

    // 4. All-CheckNotExists against an existing key (`cne_k2`) still fails prewrite with AlreadyExist.
    let mut txn4 = client
        .begin_with_options(TransactionOptions::new_optimistic())
        .await?;
    txn4.insert(b"cne_k2".to_vec(), b"dup".to_vec()).await?;
    txn4.delete(b"cne_k2".to_vec()).await?;
    assert!(txn4.commit().await.is_err());

    // 5. Empty-mutation commit marks Committed and rejects duplicate commit/rollback.
    let mut txn5 = client
        .begin_with_options(TransactionOptions::new_optimistic())
        .await?;
    assert_eq!(txn5.commit().await?, None);
    assert!(matches!(
        txn5.commit().await,
        Err(tikv_client::Error::OperationAfterCommitError)
    ));
    assert!(matches!(
        txn5.rollback().await,
        Err(tikv_client::Error::OperationAfterCommitError)
    ));

    // Verify final committed state on live TiKV.
    let mut snap = client.snapshot(
        client.current_timestamp().await?,
        TransactionOptions::new_optimistic(),
    );
    assert_eq!(snap.get(b"cne_k1".to_vec()).await?, None);
    assert_eq!(snap.get(b"cne_k2".to_vec()).await?, Some(b"v2".to_vec()));
    assert_eq!(snap.get(b"cne_k3".to_vec()).await?, None);
    assert_eq!(snap.get(b"cne_k4".to_vec()).await?, Some(b"v4".to_vec()));
    assert_eq!(snap.get(b"cne_k5".to_vec()).await?, Some(b"v5".to_vec()));
    assert_eq!(snap.get(b"cne_k6".to_vec()).await?, None);

    Ok(())
}

#[tokio::test]
#[serial]
async fn txn_pessimistic_relock_dedup_and_commit_cleanup_live() -> Result<()> {
    init().await?;
    let client =
        TransactionClient::new_with_config(pd_addrs(), Config::default().with_default_keyspace())
            .await?;

    // Seed keys.
    let mut seed = client.begin_pessimistic().await?;
    seed.put(b"ft2_k1".to_vec(), b"init1".to_vec()).await?;
    seed.put(b"ft2_k2".to_vec(), b"init2".to_vec()).await?;
    seed.commit().await?;

    // 1. Pessimistic dedup & re-lock preserves prior locks even when a subsequent multi-key
    //    `batch_get_for_update` fails on a contended second key (`#93`).
    let mut t1 = client
        .begin_with_options(
            TransactionOptions::new_pessimistic().retry_options(RetryOptions::none()),
        )
        .await?;
    t1.lock_keys(vec![b"ft2_k1".to_vec(), b"ft2_k1".to_vec()])
        .await?;
    t1.lock_keys(vec![b"ft2_k1".to_vec()]).await?;

    // t2 holds a live pessimistic lock on ft2_k2 so t1's multi-key batch_get_for_update fails.
    let mut t2 = client.begin_pessimistic().await?;
    t2.lock_keys(vec![b"ft2_k2".to_vec()]).await?;

    let conflict_err = t1
        .batch_get_for_update(vec![b"ft2_k1".to_vec(), b"ft2_k2".to_vec()])
        .await;
    assert!(conflict_err.is_err());

    // Verify on live TiKV that t1's pre-existing lock on ft2_k1 was NOT rolled back!
    let mut t3 = client
        .begin_with_options(
            TransactionOptions::new_pessimistic().retry_options(RetryOptions::none()),
        )
        .await?;
    assert!(
        t3.lock_keys(vec![b"ft2_k1".to_vec()]).await.is_err(),
        "t1's prior lock on ft2_k1 must remain held on TiKV"
    );
    t3.rollback().await?;

    t1.put(b"ft2_k1".to_vec(), b"t1_val".to_vec()).await?;
    assert!(t1.commit().await?.is_some());
    t2.put(b"ft2_k2".to_vec(), b"t2_val".to_vec()).await?;
    assert!(t2.commit().await?.is_some());

    // 2. Determinate optimistic prewrite failure triggers automatic background cleanup so no lock
    //    lingers on non-conflicting keys.
    let mut opt1 = client
        .begin_with_options(TransactionOptions::new_optimistic())
        .await?;
    opt1.put(b"ft2_clean_a".to_vec(), b"opt1_a".to_vec())
        .await?;
    opt1.put(b"ft2_clean_b".to_vec(), b"opt1_b".to_vec())
        .await?;

    let mut opt2 = client
        .begin_with_options(TransactionOptions::new_optimistic())
        .await?;
    opt2.put(b"ft2_clean_b".to_vec(), b"opt2_b".to_vec())
        .await?;
    opt2.commit().await?;

    assert!(opt1.commit().await.is_err());
    // Give spawned background cleanup a brief moment to complete, then verify a fresh snapshot
    // reads ft2_clean_a immediately (no TTL stall).
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let start = std::time::Instant::now();
    let mut snap = client.snapshot(
        client.current_timestamp().await?,
        TransactionOptions::new_optimistic(),
    );
    assert_eq!(snap.get(b"ft2_clean_a".to_vec()).await?, None);
    assert!(
        start.elapsed() < std::time::Duration::from_secs(1),
        "expected immediate read after background cleanup, took {:?}",
        start.elapsed()
    );
    assert_eq!(
        snap.get(b"ft2_k1".to_vec()).await?,
        Some(b"t1_val".to_vec())
    );
    assert_eq!(
        snap.get(b"ft2_k2".to_vec()).await?,
        Some(b"t2_val".to_vec())
    );

    Ok(())
}
