#![cfg(feature = "integration-tests")]
#![allow(clippy::result_large_err)]

mod common;

use std::collections::HashSet;
use std::iter::FromIterator;
use std::time::Duration;

use common::*;
use fail::FailScenario;
use log::info;
use rand::thread_rng;
use rand::Rng;
use serial_test::serial;
use tikv_client::transaction::Client;
use tikv_client::transaction::HeartbeatOption;
use tikv_client::transaction::ResolveLocksOptions;
use tikv_client::Backoff;
use tikv_client::BatchConfig;
use tikv_client::CheckLevel;
use tikv_client::Config;
use tikv_client::Result;
use tikv_client::RetryOptions;
use tikv_client::Timestamp;
use tikv_client::TimestampExt;
use tikv_client::TransactionClient;
use tikv_client::TransactionOptions;

/// Mark a phase boundary in a long-running cleanup test.
///
/// These tests occasionally stall in CI until nextest's 600s cap kills them (#516),
/// and a killed test reports no elapsed timings — so the *entry* marker is the useful
/// one: the last `phase >` line in the log names the step that never finished. The
/// exit marker gives the duration when the test does complete, which is what tells a
/// reader whether a step is merely slow or genuinely stuck.
macro_rules! phase {
    ($name:expr, $body:expr) => {{
        info!("phase > {}", $name);
        let __start = std::time::Instant::now();
        let __out = $body;
        info!("phase < {} in {:?}", $name, __start.elapsed());
        __out
    }};
}

// Lock counting is scoped to each test's own keys, so that residual locks left by an
// earlier serial test — async-commit locks resolve in the background and drain at an
// unpredictable rate — can never inflate another test's count. That unbounded-scan-vs
// -draining-residue race was the source of the flaky lock over-counts (#525).
//
// Rather than filter a whole-keyspace scan, each multi-key test writes inside its own
// disjoint *band* of the u32 key space and scans only that band, so residual locks
// outside the band are never even fetched. Crucially the bands are a large fraction of
// the key space (not a single leading byte): under `MULTI_REGION` the harness splits the
// 4-byte key space into ~40 regions, so a band of `1/NUM_KEY_BANDS` of the space still
// spans several regions and the cross-region cleanup/retry paths stay exercised — a narrow
// single-byte prefix would collapse each test onto (usually) a single region.
const NUM_KEY_BANDS: u32 = 10;
const BAND_BATCH_SIZE: u32 = 0;
const BAND_ASYNC_NO_COMMIT: u32 = 1;
const BAND_ASYNC_PARTIAL: u32 = 2;
const BAND_ASYNC_ALL: u32 = 3;
const BAND_RANGE: u32 = 4;
const BAND_2PC_NO_COMMIT: u32 = 5;
const BAND_2PC_ALL: u32 = 6;
const BAND_MAX_TS_SKIP_LOCK: u32 = 7;
const BAND_MAX_TS_RESOLVE_TS: u32 = 8;
const BAND_BATCH_STREAM_LOSS: u32 = 9;

#[tokio::test]
#[serial]
async fn txn_optimistic_heartbeat() -> Result<()> {
    init().await?;
    let scenario = FailScenario::setup();
    fail::cfg("after-prewrite", "sleep(6000)").unwrap();
    defer! {{
        fail::cfg("after-prewrite", "off").unwrap();
    }}

    let key1 = "key1".to_owned();
    let key2 = "key2".to_owned();
    let client =
        TransactionClient::new_with_config(pd_addrs(), Config::default().with_default_keyspace())
            .await?;

    // CheckLevel::Panic makes the case unstable, change to Warn level for now.
    // See https://github.com/tikv/client-rust/issues/389
    let mut heartbeat_txn = client
        .begin_with_options(
            TransactionOptions::new_optimistic()
                .heartbeat_option(HeartbeatOption::FixedTime(Duration::from_secs(1)))
                .drop_check(CheckLevel::Warn),
        )
        .await?;
    heartbeat_txn.put(key1.clone(), "foo").await.unwrap();

    let mut txn_without_heartbeat = client
        .begin_with_options(
            TransactionOptions::new_optimistic()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(CheckLevel::Warn),
        )
        .await?;
    txn_without_heartbeat
        .put(key2.clone(), "fooo")
        .await
        .unwrap();

    let heartbeat_txn_handle = tokio::task::spawn_blocking(move || {
        assert!(futures::executor::block_on(heartbeat_txn.commit()).is_ok())
    });
    let txn_without_heartbeat_handle = tokio::task::spawn_blocking(move || {
        assert!(futures::executor::block_on(txn_without_heartbeat.commit()).is_err())
    });

    // inital TTL is 3 seconds, before which TTL is valid regardless of heartbeat.
    tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
    fail::cfg("after-prewrite", "off").unwrap();

    // use other txns to check these locks
    let mut t3 = client
        .begin_with_options(
            TransactionOptions::new_optimistic()
                .no_resolve_locks()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(CheckLevel::Warn),
        )
        .await?;
    t3.put(key1.clone(), "gee").await?;
    assert!(t3.commit().await.is_err());

    let mut t4 = client
        .begin_with_options(TransactionOptions::new_optimistic().drop_check(CheckLevel::Warn))
        .await?;
    t4.put(key2.clone(), "geee").await?;
    t4.commit().await?;

    heartbeat_txn_handle.await.unwrap();
    txn_without_heartbeat_handle.await.unwrap();

    scenario.teardown();

    Ok(())
}

#[tokio::test]
#[serial]
async fn txn_cleanup_locks_batch_size() -> Result<()> {
    init().await?;
    let scenario = FailScenario::setup();

    fail::cfg("after-prewrite", "return").unwrap();
    fail::cfg("before-cleanup-locks", "return").unwrap();
    defer! {{
        fail::cfg("after-prewrite", "off").unwrap();
        fail::cfg("before-cleanup-locks", "off").unwrap();
    }}

    let client =
        TransactionClient::new_with_config(pd_addrs(), Config::default().with_default_keyspace())
            .await?;
    let keys = write_data(&client, BAND_BATCH_SIZE, true, true).await?;
    assert_eq!(
        count_locks_in_band(&client, BAND_BATCH_SIZE).await?,
        keys.len()
    );

    let safepoint = client.current_timestamp().await?;
    let options = ResolveLocksOptions {
        async_commit_only: false,
        batch_size: 4,
    };
    // Scope the cleanup to this test's band. `before-cleanup-locks` stubs the actual
    // resolution but still counts every *scanned* lock into `resolved_locks`, so a
    // whole-keyspace range would fold an earlier test's still-draining residue into the
    // count and make `resolved_locks > keys.len()` — the #525 flake.
    let (band_lo, band_hi) = band_range_bytes(BAND_BATCH_SIZE);
    let res = client
        .cleanup_locks(band_lo..band_hi, &safepoint, options)
        .await?;

    assert_eq!(res.resolved_locks, keys.len());
    // The stubbed cleanup left the locks held (this asserts they are). Band isolation
    // already keeps them out of any other test's scan, but resolve them for real before
    // returning anyway, so this test leaves its band clean instead of seeding
    // async-commit locks that drain in the background and add work to the next test's
    // whole-keyspace init cleanup.
    assert_eq!(
        count_locks_in_band(&client, BAND_BATCH_SIZE).await?,
        keys.len()
    );
    fail::cfg("before-cleanup-locks", "off").unwrap();
    let (band_lo, band_hi) = band_range_bytes(BAND_BATCH_SIZE);
    client
        .cleanup_locks(
            band_lo..band_hi,
            &safepoint,
            ResolveLocksOptions {
                async_commit_only: false,
                ..Default::default()
            },
        )
        .await?;
    assert_eq!(count_locks_in_band(&client, BAND_BATCH_SIZE).await?, 0);

    scenario.teardown();
    Ok(())
}

#[tokio::test]
#[serial]
async fn txn_cleanup_async_commit_locks() -> Result<()> {
    init().await?;
    let scenario = FailScenario::setup();

    // no commit
    {
        info!("test no commit");
        fail::cfg("after-prewrite", "return").unwrap();
        defer! {
            fail::cfg("after-prewrite", "off").unwrap()
        }

        let client = TransactionClient::new_with_config(
            pd_addrs(),
            Config::default().with_default_keyspace(),
        )
        .await?;
        let keys = write_data(&client, BAND_ASYNC_NO_COMMIT, true, true).await?;
        assert_eq!(
            count_locks_in_band(&client, BAND_ASYNC_NO_COMMIT).await?,
            keys.len()
        );

        let safepoint = client.current_timestamp().await?;
        let options = ResolveLocksOptions {
            async_commit_only: true,
            ..Default::default()
        };
        let (band_lo, band_hi) = band_range_bytes(BAND_ASYNC_NO_COMMIT);
        client
            .cleanup_locks(band_lo..band_hi, &safepoint, options)
            .await?;

        must_committed(&client, keys).await;
        assert_eq!(count_locks_in_band(&client, BAND_ASYNC_NO_COMMIT).await?, 0);
    }

    // partial commit
    {
        info!("test partial commit");
        let percent = 50;
        fail::cfg("before-commit-secondary", &format!("return({percent})")).unwrap();
        defer! {
            fail::cfg("before-commit-secondary", "off").unwrap()
        }

        let client = TransactionClient::new_with_config(
            pd_addrs(),
            Config::default().with_default_keyspace(),
        )
        .await?;
        let keys = phase!(
            "async/partial: write_data",
            write_data(&client, BAND_ASYNC_PARTIAL, true, false).await?
        );
        // Wait for async commit to complete.
        let expected = keys.len() * percent / 100;
        let remaining = phase!(
            "async/partial: wait for locks to settle",
            wait_for_locks_count_in_band(&client, BAND_ASYNC_PARTIAL, expected).await?
        );
        assert_eq!(remaining, expected);

        let safepoint = client.current_timestamp().await?;
        let options = ResolveLocksOptions {
            async_commit_only: true,
            ..Default::default()
        };
        let (band_lo, band_hi) = band_range_bytes(BAND_ASYNC_PARTIAL);
        client
            .cleanup_locks(band_lo..band_hi, &safepoint, options)
            .await?;

        must_committed(&client, keys).await;
        assert_eq!(count_locks_in_band(&client, BAND_ASYNC_PARTIAL).await?, 0);
    }

    // all committed
    {
        info!("test all committed");
        let client = TransactionClient::new_with_config(
            pd_addrs(),
            Config::default().with_default_keyspace(),
        )
        .await?;
        let keys = write_data(&client, BAND_ASYNC_ALL, true, false).await?;

        let safepoint = client.current_timestamp().await?;
        let options = ResolveLocksOptions {
            async_commit_only: true,
            ..Default::default()
        };
        let (band_lo, band_hi) = band_range_bytes(BAND_ASYNC_ALL);
        client
            .cleanup_locks(band_lo..band_hi, &safepoint, options)
            .await?;

        must_committed(&client, keys).await;
        assert_eq!(count_locks_in_band(&client, BAND_ASYNC_ALL).await?, 0);
    }

    // TODO: test rollback

    // TODO: test region error

    scenario.teardown();
    Ok(())
}

#[tokio::test]
#[serial]
async fn txn_cleanup_range_async_commit_locks() -> Result<()> {
    init().await?;
    let scenario = FailScenario::setup();
    info!("test range clean lock");
    fail::cfg("after-prewrite", "return").unwrap();
    defer! {
        fail::cfg("after-prewrite", "off").unwrap()
    }

    let client =
        TransactionClient::new_with_config(pd_addrs(), Config::default().with_default_keyspace())
            .await?;
    let keys = write_data(&client, BAND_RANGE, true, true).await?;
    assert_eq!(count_locks_in_band(&client, BAND_RANGE).await?, keys.len());

    info!("total keys' count {}", keys.len());
    let mut sorted_keys: Vec<Vec<u8>> = Vec::from_iter(keys.clone());
    sorted_keys.sort();
    let start_key = sorted_keys[1].clone();
    let end_key = sorted_keys[sorted_keys.len() - 2].clone();

    let safepoint = client.current_timestamp().await?;
    let options = ResolveLocksOptions {
        async_commit_only: true,
        ..Default::default()
    };
    client
        .cleanup_locks(start_key.clone()..end_key.clone(), &safepoint, options)
        .await?;
    // `cleanup_locks` will resolve primary locks as well. So just check the remaining locks in the range.
    let remaining =
        wait_for_locks_count_in_range(&client, start_key.clone(), end_key.clone(), 0).await?;
    assert_eq!(remaining, 0);

    // cleanup the rest of this test's band so `must_committed` sees every key committed.
    let (band_lo, band_hi) = band_range_bytes(BAND_RANGE);
    let options = ResolveLocksOptions {
        async_commit_only: false,
        ..Default::default()
    };
    client
        .cleanup_locks(band_lo..band_hi, &safepoint, options)
        .await?;
    must_committed(&client, keys).await;
    assert_eq!(count_locks_in_band(&client, BAND_RANGE).await?, 0);

    scenario.teardown();
    Ok(())
}

#[tokio::test]
#[serial]
async fn txn_resolve_locks() -> Result<()> {
    init().await?;
    let scenario = FailScenario::setup();

    fail::cfg("after-prewrite", "return").unwrap();
    defer! {{
        fail::cfg("after-prewrite", "off").unwrap();
    }}

    let client =
        TransactionClient::new_with_config(pd_addrs(), Config::default().with_default_keyspace())
            .await?;
    let key = b"resolve-locks-key".to_vec();
    let keys = HashSet::from_iter(vec![key.clone()]);
    let mut txn = client
        .begin_with_options(
            TransactionOptions::new_optimistic()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(CheckLevel::Warn),
        )
        .await?;
    txn.put(key.clone(), b"value".to_vec()).await?;
    assert!(txn.commit().await.is_err());

    let safepoint = client.current_timestamp().await?;
    // Scan only this test's own key, so a residual lock from an earlier test cannot be
    // swept into `resolve_locks` below.
    let locks = client
        .scan_locks(&safepoint, key.clone()..=key.clone(), 1024)
        .await?;
    assert!(locks.iter().any(|lock| lock.key == key));

    tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;

    let start_version = client.current_timestamp().await?;
    let live_locks = client
        .resolve_locks(locks, start_version, OPTIMISTIC_BACKOFF)
        .await?;
    assert!(live_locks.is_empty());
    assert_eq!(count_locks_of_key(&client, key.clone()).await?, 0);
    must_rollbacked(&client, keys).await;

    scenario.teardown();
    Ok(())
}

// Regression test for #528: an async-commit transaction can finish prewrite and
// disappear before its secondary commit task starts. Once the lock TTL expires,
// an ordinary read must recover the transaction from all secondary locks instead
// of returning the same ResolveLockError forever.
#[tokio::test]
#[serial]
async fn txn_read_recovers_expired_async_commit_locks() -> Result<()> {
    init().await?;
    let scenario = FailScenario::setup();

    fail::cfg("after-prewrite", "return").unwrap();
    defer! {{
        fail::cfg("after-prewrite", "off").unwrap();
    }}

    let client =
        TransactionClient::new_with_config(pd_addrs(), Config::default().with_default_keyspace())
            .await?;
    // `init` deliberately splits the u32 keyspace when MULTI_REGION is set, so
    // these endpoints exercise the sharded CheckSecondaryLocks collector in CI.
    let primary = 1u32.to_be_bytes().to_vec();
    let secondary = (u32::MAX - 1).to_be_bytes().to_vec();
    let primary_value = b"recovered-primary-value".to_vec();
    let secondary_value = b"recovered-secondary-value".to_vec();

    let mut txn = client
        .begin_with_options(
            TransactionOptions::new_optimistic()
                .use_async_commit()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(CheckLevel::Warn),
        )
        .await?;
    txn.put(primary.clone(), primary_value.clone()).await?;
    txn.put(secondary.clone(), secondary_value.clone()).await?;
    assert!(txn.commit().await.is_err());
    fail::cfg("after-prewrite", "off").unwrap();

    let ts = client.current_timestamp().await?;
    assert!(!client.scan_locks(&ts, .., 1024).await?.is_empty());

    // The default prewrite lock TTL is three seconds.
    tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;

    let mut reader = client.begin_optimistic().await?;
    assert_eq!(reader.get(primary).await?, Some(primary_value));
    assert_eq!(reader.get(secondary).await?, Some(secondary_value));
    reader.rollback().await?;

    // `resolve_locks_for_read` resolves settled transactions' locks in a spawned
    // background task (`resolve_in_background`), so reads return before the
    // ResolveLock RPCs necessarily finish. Poll briefly for the background cleanup
    // to drain.
    let deadline = tokio::time::Instant::now() + tokio::time::Duration::from_secs(5);
    let remaining = loop {
        let ts = client.current_timestamp().await?;
        let count = client.scan_locks(&ts, .., 1024).await?.len();
        if count == 0 || tokio::time::Instant::now() >= deadline {
            break count;
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
    };
    assert_eq!(remaining, 0);

    scenario.teardown();
    Ok(())
}

// Regression test for #545: a pessimistic transaction whose commit fails after
// prewrite has placed its 2PC lock must have that lock cleared by `rollback()`.
// Previously the terminal pessimistic rollback sent `PessimisticRollback`, which
// only removes `LockType::Pessimistic` locks, so the prewrite lock was left
// behind (and `rollback()` still returned `Ok`).
#[tokio::test]
#[serial]
async fn txn_pessimistic_rollback_clears_prewrite_locks() -> Result<()> {
    init().await?;
    let scenario = FailScenario::setup();

    fail::cfg("after-prewrite", "return").unwrap();
    defer! {{
        fail::cfg("after-prewrite", "off").unwrap();
    }}

    let client =
        TransactionClient::new_with_config(pd_addrs(), Config::default().with_default_keyspace())
            .await?;
    let key = b"pessimistic-rollback-prewrite-key".to_vec();

    let mut txn = client
        .begin_with_options(
            TransactionOptions::new_pessimistic()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(CheckLevel::Warn),
        )
        .await?;
    txn.get_for_update(key.clone()).await?;
    txn.put(key.clone(), b"value".to_vec()).await?;
    // The commit fails after prewrite has placed the (2PC) lock.
    assert!(txn.commit().await.is_err());
    // rollback() must clear that prewrite lock.
    txn.rollback().await?;
    assert_eq!(count_locks_of_key(&client, key).await?, 0);

    scenario.teardown();
    Ok(())
}

// Regression test for #545 (retry path): `rollback()` may be re-entered from
// `StartedRollback` after a failed first attempt. The "already started
// committing" fact must survive that transition so the retry still uses
// `BatchRollback`; if it were recomputed from the (now `StartedRollback`)
// status, a pessimistic txn would fall back to `PessimisticRollback` and leak
// the prewrite lock again.
#[tokio::test]
#[serial]
async fn txn_pessimistic_rollback_retry_clears_prewrite_locks() -> Result<()> {
    init().await?;
    let scenario = FailScenario::setup();

    // Commit fails after prewrite places the 2PC lock.
    fail::cfg("after-prewrite", "return").unwrap();
    // The first rollback attempt fails; the retry must still clear the lock.
    fail::cfg("before-rollback", "1*return").unwrap();
    defer! {{
        fail::cfg("after-prewrite", "off").unwrap();
        fail::cfg("before-rollback", "off").unwrap();
    }}

    let client =
        TransactionClient::new_with_config(pd_addrs(), Config::default().with_default_keyspace())
            .await?;
    let key = b"pessimistic-rollback-retry-key".to_vec();

    let mut txn = client
        .begin_with_options(
            TransactionOptions::new_pessimistic()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(CheckLevel::Warn),
        )
        .await?;
    txn.get_for_update(key.clone()).await?;
    txn.put(key.clone(), b"value".to_vec()).await?;
    // The commit fails after prewrite has placed the (2PC) lock.
    assert!(txn.commit().await.is_err());
    // First rollback fails at the failpoint; status stays `StartedRollback`.
    assert!(txn.rollback().await.is_err());
    // The retry must persist `prewritten` and use `BatchRollback` to clear the
    // 2PC lock — recomputing it from status here would fall back to
    // `PessimisticRollback` and leave the lock behind.
    txn.rollback().await?;
    assert_eq!(count_locks_of_key(&client, key).await?, 0);

    scenario.teardown();
    Ok(())
}

#[tokio::test]
#[serial]
async fn txn_cleanup_2pc_locks() -> Result<()> {
    init().await?;
    let scenario = FailScenario::setup();

    // no commit
    {
        info!("test no commit");
        fail::cfg("after-prewrite", "return").unwrap();
        defer! {
            fail::cfg("after-prewrite", "off").unwrap()
        }

        let client = TransactionClient::new_with_config(
            pd_addrs(),
            Config::default().with_default_keyspace(),
        )
        .await?;
        let keys = phase!(
            "2pc/no-commit: write_data",
            write_data(&client, BAND_2PC_NO_COMMIT, false, true).await?
        );
        phase!("2pc/no-commit: count locks", {
            assert_eq!(
                count_locks_in_band(&client, BAND_2PC_NO_COMMIT).await?,
                keys.len()
            );
        });

        let (band_lo, band_hi) = band_range_bytes(BAND_2PC_NO_COMMIT);
        let safepoint = client.current_timestamp().await?;
        {
            let options = ResolveLocksOptions {
                async_commit_only: true, // Skip 2pc locks.
                ..Default::default()
            };
            phase!("2pc/no-commit: cleanup_locks(async_commit_only)", {
                client
                    .cleanup_locks(band_lo.clone()..band_hi.clone(), &safepoint, options)
                    .await?;
            });
            assert_eq!(
                count_locks_in_band(&client, BAND_2PC_NO_COMMIT).await?,
                keys.len()
            );
        }
        let options = ResolveLocksOptions {
            async_commit_only: false,
            ..Default::default()
        };
        phase!("2pc/no-commit: cleanup_locks(all)", {
            client
                .cleanup_locks(band_lo..band_hi, &safepoint, options)
                .await?;
        });

        phase!(
            "2pc/no-commit: must_rollbacked",
            must_rollbacked(&client, keys).await
        );
        assert_eq!(count_locks_in_band(&client, BAND_2PC_NO_COMMIT).await?, 0);
    }

    // all committed
    {
        info!("test all committed");
        let client = TransactionClient::new_with_config(
            pd_addrs(),
            Config::default().with_default_keyspace(),
        )
        .await?;
        let keys = phase!(
            "2pc/all-committed: write_data",
            write_data(&client, BAND_2PC_ALL, false, false).await?
        );
        phase!("2pc/all-committed: wait for locks to drain", {
            assert_eq!(
                wait_for_locks_count_in_band(&client, BAND_2PC_ALL, 0).await?,
                0
            );
        });

        let (band_lo, band_hi) = band_range_bytes(BAND_2PC_ALL);
        let safepoint = client.current_timestamp().await?;
        let options = ResolveLocksOptions {
            async_commit_only: false,
            ..Default::default()
        };
        phase!("2pc/all-committed: cleanup_locks(all)", {
            client
                .cleanup_locks(band_lo..band_hi, &safepoint, options)
                .await?;
        });

        phase!(
            "2pc/all-committed: must_committed",
            must_committed(&client, keys).await
        );
        assert_eq!(count_locks_in_band(&client, BAND_2PC_ALL).await?, 0);
    }

    scenario.teardown();
    Ok(())
}

async fn must_committed(client: &TransactionClient, keys: HashSet<Vec<u8>>) {
    let ts = client.current_timestamp().await.unwrap();
    let mut snapshot = client.snapshot(ts, TransactionOptions::default());
    for key in keys {
        let val = snapshot.get(key.clone()).await.unwrap();
        assert_eq!(Some(key), val);
    }
}

async fn must_rollbacked(client: &TransactionClient, keys: HashSet<Vec<u8>>) {
    let ts = client.current_timestamp().await.unwrap();
    let mut snapshot = client.snapshot(ts, TransactionOptions::default());
    for key in keys {
        let val = snapshot.get(key.clone()).await.unwrap();
        assert_eq!(None, val);
    }
}

/// Count the de-duplicated locks whose key falls in `[start_key, end_key)`.
///
/// The scan is bounded to the range on the server, so locks outside it — for example
/// async-commit residue still draining from an earlier serial test — are never fetched
/// and cannot inflate the count.
async fn count_locks_in_range(
    client: &TransactionClient,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
) -> Result<usize> {
    let ts = client.current_timestamp().await.unwrap();
    let locks = client.scan_locks(&ts, start_key..end_key, 65536).await?;
    // De-duplicated as `scan_locks` will return duplicated locks due to retry on region changes.
    let locks_set: HashSet<Vec<u8>> = locks.into_iter().map(|l| l.key).collect();
    Ok(locks_set.len())
}

/// Poll until exactly `expected` locks remain in `[start_key, end_key)`, giving up after
/// ~15s and returning whatever the final scan observes.
async fn wait_for_locks_count_in_range(
    client: &TransactionClient,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    expected: usize,
) -> Result<usize> {
    for _ in 0..30 {
        let remaining = count_locks_in_range(client, start_key.clone(), end_key.clone()).await?;
        if remaining == expected {
            return Ok(expected);
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
    }
    count_locks_in_range(client, start_key, end_key).await
}

/// The half-open `[lo, hi)` u32 range owned by `band`. The last band absorbs the remainder
/// of the (integer) division so the bands together tile the whole key space.
fn band_bounds(band: u32) -> (u32, u32) {
    let span = u32::MAX / NUM_KEY_BANDS;
    let lo = band * span;
    let hi = if band == NUM_KEY_BANDS - 1 {
        u32::MAX
    } else {
        lo + span
    };
    (lo, hi)
}

/// `band_bounds` as big-endian key bytes, ready to hand to a range scan or `cleanup_locks`.
fn band_range_bytes(band: u32) -> (Vec<u8>, Vec<u8>) {
    let (lo, hi) = band_bounds(band);
    (lo.to_be_bytes().to_vec(), hi.to_be_bytes().to_vec())
}

/// Count the de-duplicated locks held within a test's own key band.
async fn count_locks_in_band(client: &TransactionClient, band: u32) -> Result<usize> {
    let (lo, hi) = band_range_bytes(band);
    count_locks_in_range(client, lo, hi).await
}

/// Poll until exactly `expected` locks remain within a test's own key band.
async fn wait_for_locks_count_in_band(
    client: &TransactionClient,
    band: u32,
    expected: usize,
) -> Result<usize> {
    let (lo, hi) = band_range_bytes(band);
    wait_for_locks_count_in_range(client, lo, hi, expected).await
}

/// Count whether a single `key` currently holds a lock (0 or 1), scanning only that key.
///
/// Used by the single-key tests; residual locks on any other key are never fetched.
async fn count_locks_of_key(client: &TransactionClient, key: Vec<u8>) -> Result<usize> {
    let ts = client.current_timestamp().await.unwrap();
    let locks = client.scan_locks(&ts, key.clone()..=key, 1024).await?;
    let locks_set: HashSet<Vec<u8>> = locks.into_iter().map(|l| l.key).collect();
    Ok(locks_set.len())
}

// Note: too many transactions or keys will make CI unstable due to timeout.
const TXN_COUNT: usize = 16;
const KEY_COUNT: usize = 32;
const REGION_BACKOFF: Backoff = Backoff::no_jitter_backoff(2, 5000, 20);
const OPTIMISTIC_BACKOFF: Backoff = Backoff::no_jitter_backoff(2, 500, 10);

async fn write_data(
    client: &Client,
    band: u32,
    async_commit: bool,
    commit_error: bool,
) -> Result<HashSet<Vec<u8>>> {
    let mut rng = thread_rng();
    // Generate keys inside this case's band so its locks stay within `[lo, hi)` and never
    // collide with another (serial) case's keys, while remaining spread across the band's
    // regions under `MULTI_REGION`.
    let (lo, hi) = band_bounds(band);
    let mut keys: HashSet<Vec<u8>> = HashSet::new();
    while keys.len() < TXN_COUNT * KEY_COUNT {
        keys.insert(rng.gen_range(lo..hi).to_be_bytes().to_vec());
    }
    let mut txns = Vec::with_capacity(TXN_COUNT);

    let mut options = TransactionOptions::new_optimistic()
        .retry_options(RetryOptions {
            region_backoff: REGION_BACKOFF,
            lock_backoff: OPTIMISTIC_BACKOFF,
        })
        .drop_check(CheckLevel::Warn);
    if async_commit {
        options = options.use_async_commit();
    }

    for _ in 0..TXN_COUNT {
        let txn = client.begin_with_options(options.clone()).await?;
        txns.push(txn);
    }

    for (i, key) in keys.iter().enumerate() {
        txns[i % TXN_COUNT]
            .put(key.to_owned(), key.to_owned())
            .await?;
    }

    for txn in &mut txns {
        let res = txn.commit().await;
        assert_eq!(res.is_err(), commit_error, "error: {res:?}");
    }
    Ok(keys)
}

// Deterministic pause gate built on `fail::cfg_callback` (avoids `fail` 0.4's built-in `pause`
// action, whose `eval()` holds `actions.read()` while waiting on the condvar).
struct PauseGate {
    hits: std::sync::atomic::AtomicUsize,
    pause_on_hit: usize,
    entered: (std::sync::Mutex<bool>, std::sync::Condvar),
    released: (std::sync::Mutex<bool>, std::sync::Condvar),
}

impl PauseGate {
    fn new(pause_on_hit: usize) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            hits: std::sync::atomic::AtomicUsize::new(0),
            pause_on_hit,
            entered: (std::sync::Mutex::new(false), std::sync::Condvar::new()),
            released: (std::sync::Mutex::new(false), std::sync::Condvar::new()),
        })
    }

    fn hook(&self) {
        let hit = self.hits.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        if hit != self.pause_on_hit {
            return;
        }
        // Hand off this Tokio worker thread's LIFO slot and local run queue before parking on the
        // condvar so tasks just spawned on the same worker (such as `resolve_in_background`) keep
        // making progress while the failpoint is paused.
        let wait = || {
            {
                let mut entered = self.entered.0.lock().unwrap();
                *entered = true;
                self.entered.1.notify_all();
            }
            let mut released = self.released.0.lock().unwrap();
            while !*released {
                released = self.released.1.wait(released).unwrap();
            }
        };
        if tokio::runtime::Handle::try_current().is_ok() {
            tokio::task::block_in_place(wait);
        } else {
            wait();
        }
    }

    fn wait_entered(&self, timeout: Duration) {
        let deadline = std::time::Instant::now() + timeout;
        let mut entered = self.entered.0.lock().unwrap();
        while !*entered {
            let rem = deadline
                .checked_duration_since(std::time::Instant::now())
                .expect("timed out waiting for failpoint pause gate");
            let (g, res) = self.entered.1.wait_timeout(entered, rem).unwrap();
            entered = g;
            assert!(
                !res.timed_out() || *entered,
                "timed out waiting for failpoint pause gate"
            );
        }
    }

    fn release(&self) {
        let mut released = self.released.0.lock().unwrap();
        *released = true;
        self.released.1.notify_all();
    }
}

// go: client-go integration_tests.TestRetryMaxTsPointGetSkipLock L2
//
// Verifies that a MaxTS (`u64::MAX`) point get only resolves the first transaction lock it
// encounters; if a retry encounters a lock from a newer transaction, it records the newer lock's
// `start_ts` in `resolved_locks` and bypasses it to read the earlier committed value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_max_ts_point_get_skip_lock() -> Result<()> {
    init().await?;
    let scenario = FailScenario::setup();
    let gate = PauseGate::new(2);
    let gate_cleanup = gate.clone();
    defer! {{
        gate_cleanup.release();
        let _ = fail::cfg("after-prewrite", "off");
        let _ = fail::cfg("before-send-point-get", "off");
    }}

    let client =
        TransactionClient::new_with_config(pd_addrs(), Config::default().with_default_keyspace())
            .await?;
    let (lo, hi) = band_bounds(BAND_MAX_TS_SKIP_LOCK);
    let k1 = (lo + 1).to_be_bytes().to_vec();
    let k2 = (hi - 2).to_be_bytes().to_vec();

    // 1. Prewrite (k1, k2) with async commit and stop before commit, leaving uncommitted locks.
    fail::cfg("after-prewrite", "return").unwrap();
    let mut txn1 = client
        .begin_with_options(
            TransactionOptions::new_optimistic()
                .use_async_commit()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(CheckLevel::Warn),
        )
        .await?;
    txn1.put(k1.clone(), b"v1".to_vec()).await?;
    txn1.put(k2.clone(), b"v2".to_vec()).await?;
    assert!(txn1.commit().await.is_err());

    // Wait for txn1's default 3s prewrite lock TTL to expire so the MaxTS point get resolves it.
    tokio::time::sleep(Duration::from_secs(4)).await;

    // 2. Start a MaxTS point get on k2 that passes its first Get (hitting txn1's expired lock and
    // resolving/committing txn1) and pauses right before sending the retry Get (2nd hit).
    let gate_cb = gate.clone();
    fail::cfg_callback("before-send-point-get", move || gate_cb.hook()).unwrap();
    let mut snapshot = client.snapshot(
        Timestamp::from_version(u64::MAX),
        TransactionOptions::new_optimistic(),
    );
    let k2_read = k2.clone();
    let reader = tokio::spawn(async move { snapshot.get(k2_read).await });

    // Wait deterministically until the retry Get is parked at `before-send-point-get` (hit #2).
    let gate_wait = gate.clone();
    tokio::task::spawn_blocking(move || gate_wait.wait_entered(Duration::from_secs(10)))
        .await
        .unwrap();
    assert!(
        !reader.is_finished(),
        "MaxTS point get should still be paused at before-send-point-get"
    );

    // Wait briefly for txn1's background `resolve_in_background` lock cleanup on k2 to drain so
    // txn2 can prewrite k1/k2 cleanly without hitting txn1's already-committed lock.
    let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while count_locks_of_key(&client, k2.clone()).await? > 0
        || count_locks_of_key(&client, k1.clone()).await? > 0
    {
        if tokio::time::Instant::now() >= drain_deadline {
            let ts = client.current_timestamp().await?;
            let l1 = client.scan_locks(&ts, k1.clone()..=k1.clone(), 16).await?;
            let l2 = client.scan_locks(&ts, k2.clone()..=k2.clone(), 16).await?;
            panic!("txn1 background lock cleanup did not drain: ts={ts:?} l1={l1:?} l2={l2:?}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // 3. While the retry Get is paused, prewrite (k1, k2) again with a live async-commit txn2
    // (stopped after prewrite so its locks stay active).
    let mut txn2 = client
        .begin_with_options(
            TransactionOptions::new_optimistic()
                .use_async_commit()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(CheckLevel::Warn),
        )
        .await?;
    txn2.put(k1.clone(), b"v3".to_vec()).await?;
    txn2.put(k2.clone(), b"v4".to_vec()).await?;
    assert!(txn2.commit().await.is_err());
    assert_eq!(count_locks_of_key(&client, k2.clone()).await?, 1);

    // 4. Resume the MaxTS point get: it must bypass txn2's live lock (different start_ts from
    // `first_lock`) and return txn1's committed value `"v2"` promptly without waiting for TTL.
    fail::cfg("before-send-point-get", "off").unwrap();
    gate.release();
    let val = tokio::time::timeout(Duration::from_secs(2), reader)
        .await
        .expect("MaxTS point get timed out instead of skipping second lock")
        .unwrap()?;
    assert_eq!(val, Some(b"v2".to_vec()));

    // txn2's lock must still be present (skipped, not resolved).
    assert_eq!(count_locks_of_key(&client, k2.clone()).await?, 1);

    fail::cfg("after-prewrite", "off").unwrap();
    scenario.teardown();
    Ok(())
}

// go: client-go integration_tests.TestRetryPointGetResolveTS L2
//
// Verifies that a MaxTS (`u64::MAX`) point get encountering a live non-async-commit 2PC
// secondary lock bypasses the uncommitted lock immediately (reading the prior committed value)
// without stalling for the lock TTL or breaking the in-flight 2PC commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_max_ts_point_get_does_not_push_min_commit_ts() -> Result<()> {
    init().await?;
    let scenario = FailScenario::setup();
    let gate = PauseGate::new(1);
    let gate_cleanup = gate.clone();
    defer! {{
        gate_cleanup.release();
        let _ = fail::cfg("after-prewrite", "off");
    }}

    let client =
        TransactionClient::new_with_config(pd_addrs(), Config::default().with_default_keyspace())
            .await?;
    let (lo, hi) = band_bounds(BAND_MAX_TS_RESOLVE_TS);
    let k1 = (lo + 1).to_be_bytes().to_vec();
    let k2 = (hi - 2).to_be_bytes().to_vec();

    // Pause a standard 2PC (non-async-commit, non-1PC) transaction right between prewrite and
    // commit so both primary (`k1`) and secondary (`k2`) locks are live in TiKV.
    let gate_cb = gate.clone();
    fail::cfg_callback("after-prewrite", move || gate_cb.hook()).unwrap();
    let mut txn = client
        .begin_with_options(
            TransactionOptions::new_optimistic()
                .heartbeat_option(HeartbeatOption::FixedTime(Duration::from_secs(1)))
                .drop_check(CheckLevel::Warn),
        )
        .await?;
    txn.put(k1.clone(), b"v1".to_vec()).await?;
    txn.put(k2.clone(), b"v2".to_vec()).await?;
    let committer = tokio::spawn(async move { txn.commit().await });

    // Wait deterministically until prewrite finishes and `after-prewrite` is parked.
    let gate_wait = gate.clone();
    tokio::task::spawn_blocking(move || gate_wait.wait_entered(Duration::from_secs(10)))
        .await
        .unwrap();
    assert_eq!(count_locks_of_key(&client, k1.clone()).await?, 1);
    assert_eq!(count_locks_of_key(&client, k2.clone()).await?, 1);

    // A MaxTS point get on the secondary key `k2` must return `None` immediately (without waiting
    // for the 3s lock TTL or rolling back the live transaction).
    let mut max_snap = client.snapshot(
        Timestamp::from_version(u64::MAX),
        TransactionOptions::new_optimistic(),
    );
    let before_commit = tokio::time::timeout(Duration::from_secs(2), max_snap.get(k2.clone()))
        .await
        .expect("MaxTS point get stalled on live non-async-commit secondary lock")?;
    assert_eq!(before_commit, None);

    // Unpause the 2PC transaction and verify it commits cleanly and becomes visible at its
    // commit timestamp (and at MaxTS).
    fail::cfg("after-prewrite", "off").unwrap();
    gate.release();
    let commit_ts = committer
        .await
        .unwrap()?
        .expect("2PC commit must return commit_ts");

    let mut snap_at_commit = client.snapshot(commit_ts, TransactionOptions::new_optimistic());
    assert_eq!(snap_at_commit.get(k2.clone()).await?, Some(b"v2".to_vec()));
    let mut snap_after = client.snapshot(
        Timestamp::from_version(u64::MAX),
        TransactionOptions::new_optimistic(),
    );
    assert_eq!(snap_after.get(k2).await?, Some(b"v2".to_vec()));

    scenario.teardown();
    Ok(())
}

// go: client-go tikv.KVStore.updateSafeTS L2
//
// Exercises `SafeTsCache` against real TiKV stores with injected regression, `u64::MAX`, and
// store RPC error failpoints, plus opt-in background refresh start/stop.
#[tokio::test]
#[serial]
async fn txn_safe_ts_cache_failpoints() -> Result<()> {
    init().await?;
    let scenario = FailScenario::setup();
    defer! {{
        let _ = fail::cfg("safe-ts-store-error", "off");
        let _ = fail::cfg("safe-ts-override", "off");
    }}

    let client =
        TransactionClient::new_with_config(pd_addrs(), Config::default().with_default_keyspace())
            .await?;

    // Background refresh is disabled by default; initial min_safe_ts is 0.
    assert!(!client.is_safe_ts_refresh_enabled());
    assert_eq!(client.get_min_safe_ts("global"), 0);

    // Perform one transaction so real TiKV resolved_ts advances past 0, then refresh once.
    let mut seed = client.begin_optimistic().await?;
    seed.put(b"safe-ts-seed".to_vec(), b"1".to_vec()).await?;
    seed.commit().await?;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let ts1 = loop {
        client.update_safe_ts().await?;
        let cur = client.get_min_safe_ts("global");
        if cur > 0 {
            break cur;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "real TiKV cluster never reported non-zero safe_ts"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let now_ts = client.current_timestamp().await?.version();
    assert!(ts1 > 0 && ts1 <= now_ts, "ts1={ts1}, now_ts={now_ts}");

    // 1. Regressed safe_ts (< ts1) must be skipped (monotonic non-decreasing).
    fail::cfg("safe-ts-override", "return(1)").unwrap();
    client.update_safe_ts().await?;
    assert_eq!(client.get_min_safe_ts("global"), ts1);

    // 2. `u64::MAX` safe_ts must be rejected.
    fail::cfg("safe-ts-override", "return(max)").unwrap();
    client.update_safe_ts().await?;
    assert_eq!(client.get_min_safe_ts("global"), ts1);
    fail::cfg("safe-ts-override", "off").unwrap();

    // 3. All-store RPC error must preserve the previously cached min_safe_ts.
    fail::cfg("safe-ts-store-error", "return").unwrap();
    client.update_safe_ts().await?;
    assert_eq!(client.get_min_safe_ts("global"), ts1);
    fail::cfg("safe-ts-store-error", "off").unwrap();

    // 4. Clearing failpoints and enabling opt-in background refresh advances min_safe_ts cleanly.
    client.set_safe_ts_update_interval(Duration::from_millis(200))?;
    client.set_safe_ts_refresh_enabled(true);
    assert!(client.is_safe_ts_refresh_enabled());
    tokio::time::sleep(Duration::from_millis(600)).await;
    let ts2 = client.get_min_safe_ts("global");
    assert!(ts2 >= ts1 && ts2 < u64::MAX, "ts1={ts1}, ts2={ts2}");
    client.set_safe_ts_refresh_enabled(false);
    assert!(!client.is_safe_ts_refresh_enabled());

    scenario.teardown();
    Ok(())
}

// go: client-go internal/client.batchCommandsClient.batchRecvLoop L2
//
// Exercises mid-flight `BatchCommands` stream loss and stream-reopen failures against a real
// multi-region TiKV cluster, verifying pending reads fail fast and retry transparently on the
// recreated stream across `get`, `batch_get`, `scan`, and `MaxTS` point get.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_batch_commands_stream_loss_recovery() -> Result<()> {
    init().await?;
    let scenario = FailScenario::setup();
    defer! {{
        let _ = fail::cfg("batch-commands-open-error", "off");
        let _ = fail::cfg("batch-commands-recv-error", "off");
    }}

    // Pin to 1 gRPC connection per store with BatchCommands enabled so every read uses the
    // single BatchCommands stream and stream-loss injection hits deterministically.
    let cfg = Config::default()
        .with_default_keyspace()
        .with_grpc_connection_count(1)
        .with_batch(BatchConfig {
            max_batch_size: 128,
            ..BatchConfig::default()
        });
    let client = TransactionClient::new_with_config(pd_addrs(), cfg).await?;

    let (lo, hi) = band_bounds(BAND_BATCH_STREAM_LOSS);
    let step = (hi - lo) / 8;
    let pairs: Vec<(Vec<u8>, Vec<u8>)> = (0..6u32)
        .map(|i| {
            let k = (lo + 1 + i * step).to_be_bytes().to_vec();
            let v = format!("batch-val-{i}").into_bytes();
            (k, v)
        })
        .collect();

    let mut w = client.begin_optimistic().await?;
    for (k, v) in &pairs {
        w.put(k.clone(), v.clone()).await?;
    }
    w.commit().await?;

    // Warm up BatchCommands streams and region cache.
    let ts = client.current_timestamp().await?;
    let mut warm = client.snapshot(ts.clone(), TransactionOptions::new_optimistic());
    assert_eq!(
        warm.get(pairs[0].0.clone()).await?,
        Some(pairs[0].1.clone())
    );

    // 1. Inject two mid-flight stream recv errors during concurrent get / batch_get / scan /
    // MaxTS point get; retries must transparently recreate the stream and return exact data.
    fail::cfg("batch-commands-recv-error", "2*return").unwrap();
    let read_opts = TransactionOptions::new_optimistic().retry_options(RetryOptions {
        region_backoff: Backoff::time_budget(20_000),
        lock_backoff: Backoff::time_budget(20_000),
    });
    let mut s_get = client.snapshot(ts.clone(), read_opts.clone());
    let mut s_bget = client.snapshot(ts.clone(), read_opts.clone());
    let mut s_scan = client.snapshot(ts.clone(), read_opts.clone());
    let mut s_max = client.snapshot(Timestamp::from_version(u64::MAX), read_opts.clone());

    let k0 = pairs[0].0.clone();
    let all_keys: Vec<Vec<u8>> = pairs.iter().map(|(k, _)| k.clone()).collect();
    let (r_lo, r_hi) = band_range_bytes(BAND_BATCH_STREAM_LOSS);
    let k_last = pairs.last().unwrap().0.clone();

    let (v_get, v_bget, v_scan, v_max) = tokio::try_join!(
        async move { s_get.get(k0).await },
        async move {
            let res: Vec<_> = s_bget.batch_get(all_keys).await?.collect();
            Ok(res)
        },
        async move {
            let res: Vec<_> = s_scan.scan(r_lo..r_hi, 64).await?.collect();
            Ok(res)
        },
        async move { s_max.get(k_last).await },
    )?;

    assert_eq!(v_get, Some(pairs[0].1.clone()));
    assert_eq!(v_bget.len(), pairs.len());
    for (k, v) in &pairs {
        assert!(
            v_bget
                .iter()
                .any(|kv| kv.key() == &tikv_client::Key::from(k.clone()) && kv.value() == v),
            "missing batch_get pair for key {k:?}"
        );
    }
    assert_eq!(v_scan.len(), pairs.len());
    assert_eq!(v_max, Some(pairs.last().unwrap().1.clone()));

    // 2. Drop the active stream and fail the next 2 stream-open attempts (exercising
    // `recv_loop`'s `failed_unused` + `BoTiKVRPC` backoff); reads must recover once the 3rd
    // stream open succeeds.
    fail::cfg("batch-commands-open-error", "2*return").unwrap();
    fail::cfg("batch-commands-recv-error", "1*return").unwrap();
    let mut s_recover = client.snapshot(ts, read_opts);
    assert_eq!(
        s_recover.get(pairs[1].0.clone()).await?,
        Some(pairs[1].1.clone())
    );

    fail::cfg("batch-commands-open-error", "off").unwrap();
    fail::cfg("batch-commands-recv-error", "off").unwrap();
    scenario.teardown();
    Ok(())
}
