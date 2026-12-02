// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
//
// Real-cluster integration test suites mirroring `client-go/integration_tests/`
// (`snapshot_test.go`, `scan_test.go`, `split_test.go`, `safepoint_test.go`).
// See `specs/testing/spec.md` §3 for the traceability matrix and known differences.

#![cfg(feature = "integration-tests")]
#![allow(clippy::result_large_err)]

mod common;

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use common::{ctl, init, pd_addrs, DeferContext};
use fail::FailScenario;
use serial_test::serial;
use tikv_client::{
    Config, IsolationLevel, Key, KvPair, ReplicaRead, Result, ScanOptions, Timestamp, TimestampExt,
    TransactionClient, TransactionOptions, Value,
};

/// Deterministic pause gate built on `fail::cfg_callback` (avoids `fail` 0.4's built-in `pause`
/// action, whose `eval()` holds `actions.read()` while waiting on the condvar).
struct PauseGate {
    hits: AtomicUsize,
    pause_on_hit: usize,
    entered: (Mutex<bool>, Condvar),
    released: (Mutex<bool>, Condvar),
}

impl PauseGate {
    fn new(pause_on_hit: usize) -> Arc<Self> {
        Arc::new(Self {
            hits: AtomicUsize::new(0),
            pause_on_hit,
            entered: (Mutex::new(false), Condvar::new()),
            released: (Mutex::new(false), Condvar::new()),
        })
    }

    fn hook(&self) {
        let hit = self.hits.fetch_add(1, Ordering::SeqCst) + 1;
        if hit != self.pause_on_hit {
            return;
        }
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
        let deadline = Instant::now() + timeout;
        let mut entered = self.entered.0.lock().unwrap();
        while !*entered {
            let rem = deadline
                .checked_duration_since(Instant::now())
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

async fn new_client() -> Result<TransactionClient> {
    TransactionClient::new_with_config(pd_addrs(), Config::default().with_default_keyspace()).await
}

fn make_key(prefix: &str, i: usize) -> Vec<u8> {
    format!("{prefix}_key_{i:08}").into_bytes()
}

fn make_val(i: usize) -> Vec<u8> {
    format!("val_{i:08}").into_bytes()
}

fn prefix_end(prefix: &str) -> Vec<u8> {
    let mut end = prefix.as_bytes().to_vec();
    for b in end.iter_mut().rev() {
        if *b < 0xff {
            *b += 1;
            return end;
        }
    }
    end.push(0);
    end
}

async fn delete_keys(client: &TransactionClient, keys: &[Vec<u8>]) -> Result<()> {
    let mut txn = client.begin_optimistic().await?;
    for k in keys {
        txn.delete(k.clone()).await?;
    }
    txn.commit().await?;
    Ok(())
}

async fn collect_scanner(
    client: &TransactionClient,
    ts: Timestamp,
    range: std::ops::Range<Vec<u8>>,
    options: ScanOptions,
) -> Result<Vec<KvPair>> {
    let mut scanner = client.scanner(ts, TransactionOptions::new_optimistic(), range, options);
    let mut out = Vec::new();
    while let Some(pair) = scanner.next().await? {
        out.push(pair);
    }
    Ok(out)
}

// ============================================================================
// Suite 1: Snapshot (`client-go/integration_tests/snapshot_test.go`)
// ============================================================================

// go: client-go integration_tests.TestBatchGet L2
// go: client-go integration_tests.TestBatchGetNotExist L2
//
// Verifies multi-region `Snapshot::batch_get` across `[1, 100, 191]` rows (both all-present and
// with a missing key), cross-checking every entry against a full `Snapshot::scan`.
#[tokio::test]
#[serial]
async fn txn_snapshot_batch_get_and_not_exist() -> Result<()> {
    init().await?;
    let client = new_client().await?;
    let prefix = "cg_snap_bg";

    for row_num in [1usize, 100, 191] {
        let keys: Vec<Vec<u8>> = (0..row_num).map(|i| make_key(prefix, i)).collect();
        let mut txn = client.begin_optimistic().await?;
        for (i, k) in keys.iter().enumerate() {
            txn.put(k.clone(), make_val(i)).await?;
        }
        txn.commit().await?;

        let ts = client.current_timestamp().await?;
        let mut snap = client.snapshot(ts, TransactionOptions::new_optimistic());

        // 1. All keys exist.
        let got: HashMap<Key, Value> = snap
            .batch_get(keys.clone())
            .await?
            .map(|p| (p.0, p.1))
            .collect();
        let scanned: Vec<KvPair> = snap
            .scan(
                prefix.as_bytes().to_vec()..prefix_end(prefix),
                (row_num + 16) as u32,
            )
            .await?
            .collect();
        assert_eq!(scanned.len(), row_num);
        assert_eq!(got.len(), row_num);
        for pair in &scanned {
            assert_eq!(got.get(&pair.0), Some(&pair.1));
        }

        // 2. Include a non-existent key alongside existing keys.
        let mut with_missing = keys.clone();
        with_missing.push(format!("{prefix}_no_such_key").into_bytes());
        let got_missing: HashMap<Key, Value> = snap
            .batch_get(with_missing)
            .await?
            .map(|p| (p.0, p.1))
            .collect();
        assert_eq!(got_missing.len(), row_num);
        for (i, k) in keys.iter().enumerate() {
            assert_eq!(got_missing.get(&Key::from(k.clone())), Some(&make_val(i)));
        }

        delete_keys(&client, &keys).await?;
    }

    Ok(())
}

// go: client-go integration_tests.TestRCRead L2
//
// Verifies that an `IsolationLevel::Rc` snapshot (`get` and `batch_get`) skips a live uncommitted
// prewrite lock and immediately returns the previously committed value without blocking for TTL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_snapshot_rc_read_skips_uncommitted_lock() -> Result<()> {
    init().await?;
    let _scenario = FailScenario::setup();
    let client = new_client().await?;
    let prefix = "cg_snap_rc";

    let row_num = 64usize;
    let keys: Vec<Vec<u8>> = (0..row_num).map(|i| make_key(prefix, i)).collect();
    let mut setup = client.begin_optimistic().await?;
    for (i, k) in keys.iter().enumerate() {
        setup.put(k.clone(), make_val(i)).await?;
    }
    setup.commit().await?;

    // Pause a 2PC writer on `keys[0]` right after prewrite so an uncommitted lock is held live.
    let gate = PauseGate::new(1);
    let gate_hook = Arc::clone(&gate);
    fail::cfg_callback("after-prewrite", move || gate_hook.hook()).unwrap();
    defer!({
        gate.release();
        fail::remove("after-prewrite");
    });

    let writer_client = new_client().await?;
    let key0 = keys[0].clone();
    let writer = tokio::spawn(async move {
        let mut txn = writer_client.begin_optimistic().await?;
        txn.put(key0, b"rc_updated_v1".to_vec()).await?;
        txn.put(b"cg_snap_rc_secondary".to_vec(), b"sec".to_vec())
            .await?;
        txn.commit().await?;
        Ok::<(), tikv_client::Error>(())
    });

    gate.wait_entered(Duration::from_secs(10));

    // RC snapshot reads must bypass the uncommitted lock immediately and return old committed data.
    let rc_opts = TransactionOptions::new_optimistic().isolation_level(Some(IsolationLevel::Rc));
    let ts = client.current_timestamp().await?;
    let mut rc_snap = client.snapshot(ts, rc_opts.clone());

    let start = Instant::now();
    let got0 = rc_snap.get(keys[0].clone()).await?;
    assert_eq!(got0, Some(make_val(0)));
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "RC get blocked on uncommitted lock: {:?}",
        start.elapsed()
    );

    let start_bg = Instant::now();
    let bg: HashMap<Key, Value> = rc_snap
        .batch_get(keys.clone())
        .await?
        .map(|p| (p.0, p.1))
        .collect();
    assert!(
        start_bg.elapsed() < Duration::from_millis(500),
        "RC batch_get blocked on uncommitted lock: {:?}",
        start_bg.elapsed()
    );
    assert_eq!(bg.len(), row_num);
    for (i, k) in keys.iter().enumerate() {
        assert_eq!(bg.get(&Key::from(k.clone())), Some(&make_val(i)));
    }

    // Release writer, wait for commit, and verify a fresh RC snapshot observes the updated value.
    gate.release();
    writer.await.unwrap()?;

    let ts_after = client.current_timestamp().await?;
    let mut rc_after = client.snapshot(ts_after, rc_opts);
    assert_eq!(
        rc_after.get(keys[0].clone()).await?,
        Some(b"rc_updated_v1".to_vec())
    );

    Ok(())
}

// go: client-go integration_tests.TestPointGetSkipTxnLock L2
//
// Verifies that a `MaxTS` (`u64::MAX`) snapshot point get on a secondary key skips an active
// 2PC prewrite lock immediately (`< 500ms`) and reads committed data once the 2PC commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_snapshot_point_get_skip_txn_lock() -> Result<()> {
    init().await?;
    let _scenario = FailScenario::setup();
    let client = new_client().await?;

    let key_x = b"cg_pg_skip_x".to_vec();
    let key_y = b"cg_pg_skip_y".to_vec();

    let gate = PauseGate::new(1);
    let gate_hook = Arc::clone(&gate);
    fail::cfg_callback("after-prewrite", move || gate_hook.hook()).unwrap();
    defer!({
        gate.release();
        fail::remove("after-prewrite");
    });

    let writer_client = new_client().await?;
    let kx = key_x.clone();
    let ky = key_y.clone();
    let writer = tokio::spawn(async move {
        let mut txn = writer_client.begin_optimistic().await?;
        txn.put(kx, b"x".to_vec()).await?;
        txn.put(ky, b"y".to_vec()).await?;
        txn.commit().await?;
        Ok::<(), tikv_client::Error>(())
    });

    gate.wait_entered(Duration::from_secs(10));

    let mut max_snap = client.snapshot(
        Timestamp::from_version(u64::MAX),
        TransactionOptions::new_optimistic(),
    );
    let t0 = Instant::now();
    assert_eq!(max_snap.get(key_y.clone()).await?, None);
    assert!(
        t0.elapsed() < Duration::from_millis(500),
        "MaxTS point get on secondary key stalled on lock: {:?}",
        t0.elapsed()
    );

    gate.release();
    writer.await.unwrap()?;

    let mut max_snap_after = client.snapshot(
        Timestamp::from_version(u64::MAX),
        TransactionOptions::new_optimistic(),
    );
    let t1 = Instant::now();
    assert_eq!(max_snap_after.get(key_y).await?, Some(b"y".to_vec()));
    assert!(t1.elapsed() < Duration::from_millis(500));

    Ok(())
}

// go: client-go integration_tests.TestSnapshotThreadSafe L2
//
// Verifies concurrent `get` and `batch_get` operations across 5 tasks × 30 iterations sharing
// one `TransactionClient` (for both `MaxTS` and fixed-TS snapshots).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_snapshot_concurrent_reads() -> Result<()> {
    init().await?;
    let client = Arc::new(new_client().await?);
    let key = b"cg_snap_threadsafe_k".to_vec();
    let missing = b"cg_snap_threadsafe_missing".to_vec();

    let mut txn = client.begin_optimistic().await?;
    txn.put(key.clone(), b"x".to_vec()).await?;
    txn.commit().await?;

    let fixed_ts = client.current_timestamp().await?;
    let mut handles = Vec::new();
    for worker in 0..5usize {
        let client = Arc::clone(&client);
        let key = key.clone();
        let missing = missing.clone();
        let ts = if worker % 2 == 0 {
            Timestamp::from_version(u64::MAX)
        } else {
            fixed_ts.clone()
        };
        handles.push(tokio::spawn(async move {
            let mut snap = client.snapshot(ts, TransactionOptions::new_optimistic());
            for _ in 0..30 {
                assert_eq!(snap.get(key.clone()).await?, Some(b"x".to_vec()));
                let bg: HashMap<Key, Value> = snap
                    .batch_get(vec![key.clone(), missing.clone()])
                    .await?
                    .map(|p| (p.0, p.1))
                    .collect();
                assert_eq!(bg.len(), 1);
                assert_eq!(bg.get(&Key::from(key.clone())), Some(&b"x".to_vec()));
            }
            Ok::<(), tikv_client::Error>(())
        }));
    }

    for h in handles {
        h.await.unwrap()?;
    }

    Ok(())
}

// go: client-go integration_tests.TestReplicaReadAdjuster L3
//
// Exercises `Snapshot::set_replica_read` across `Leader`, `Follower`, and `Mixed` policies on a
// 3-TiKV cluster for `get`, `batch_get`, `scan`, and paginated `KVScanner`.
#[tokio::test]
#[serial]
async fn txn_snapshot_replica_read_modes() -> Result<()> {
    init().await?;
    let client = new_client().await?;
    let prefix = "cg_replica_read";
    let keys: Vec<Vec<u8>> = (0..16).map(|i| make_key(prefix, i)).collect();

    let mut txn = client.begin_optimistic().await?;
    for (i, k) in keys.iter().enumerate() {
        txn.put(k.clone(), make_val(i)).await?;
    }
    txn.commit().await?;

    let ts = client.current_timestamp().await?;
    for mode in [
        ReplicaRead::leader(),
        ReplicaRead::follower(),
        ReplicaRead::mixed(),
    ] {
        let mut snap = client.snapshot(ts.clone(), TransactionOptions::new_optimistic());
        snap.set_replica_read(mode.clone());
        assert_eq!(snap.replica_read(), &mode);

        assert_eq!(snap.get(keys[0].clone()).await?, Some(make_val(0)));
        let bg: HashMap<Key, Value> = snap
            .batch_get(keys.clone())
            .await?
            .map(|p| (p.0, p.1))
            .collect();
        assert_eq!(bg.len(), keys.len());
        for (i, k) in keys.iter().enumerate() {
            assert_eq!(bg.get(&Key::from(k.clone())), Some(&make_val(i)));
        }

        let scanned: Vec<KvPair> = snap
            .scan(prefix.as_bytes().to_vec()..prefix_end(prefix), 64)
            .await?
            .collect();
        assert_eq!(scanned.len(), keys.len());

        let paged = collect_scanner(
            &client,
            ts.clone(),
            prefix.as_bytes().to_vec()..prefix_end(prefix),
            ScanOptions::new().batch_size(4).replica_read(Some(mode)),
        )
        .await?;
        assert_eq!(paged, scanned);
    }

    Ok(())
}

// ============================================================================
// Suite 2: Scan (`client-go/integration_tests/scan_test.go`)
// ============================================================================

// go: client-go integration_tests.TestScan L2
//
// Exercises forward scan, reverse scan, upper-bounded scan, `key_only` toggle, paginated
// `KVScanner`, live region splits at key indices 123 and 456, and `IsolationLevel::Rc` scan
// bypassing an active uncommitted prewrite lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_scan_forward_reverse_key_only_and_rc() -> Result<()> {
    init().await?;
    let _scenario = FailScenario::setup();
    let client = new_client().await?;
    let prefix = "cg_scan_suite";

    // Mirrors client-go's `[1, scanBatchSize, scanBatchSize+1, scanBatchSize*3]` with 256 batch.
    for row_num in [1usize, 128, 256, 257, 600] {
        let keys: Vec<Vec<u8>> = (0..row_num).map(|i| make_key(prefix, i)).collect();
        let mut txn = client.begin_optimistic().await?;
        for (i, k) in keys.iter().enumerate() {
            txn.put(k.clone(), make_val(i)).await?;
        }
        txn.commit().await?;

        // Split regions across the range on larger datasets, matching client-go's 123 & 456 splits.
        if row_num > 123 {
            ctl::split_region_at_txn_key(&keys[123]).await?;
        }
        if row_num > 456 {
            ctl::split_region_at_txn_key(&keys[456]).await?;
        }

        let ts = client.current_timestamp().await?;
        let full_range = prefix.as_bytes().to_vec()..prefix_end(prefix);
        let upper_idx = row_num / 2;
        let bounded_range = prefix.as_bytes().to_vec()..make_key(prefix, upper_idx);

        // 1. Forward scan + KVScanner (unbounded and upper-bounded).
        let mut snap = client.snapshot(ts.clone(), TransactionOptions::new_optimistic());
        assert_eq!(snap.get(keys[0].clone()).await?, Some(make_val(0)));

        let fwd_all = collect_scanner(
            &client,
            ts.clone(),
            full_range.clone(),
            ScanOptions::new().batch_size(256),
        )
        .await?;
        assert_eq!(fwd_all.len(), row_num);
        for (i, pair) in fwd_all.iter().enumerate() {
            assert_eq!(pair.0, Key::from(keys[i].clone()));
            assert_eq!(pair.1, make_val(i));
        }

        let fwd_bounded = collect_scanner(
            &client,
            ts.clone(),
            bounded_range.clone(),
            ScanOptions::new().batch_size(256),
        )
        .await?;
        assert_eq!(fwd_bounded.len(), upper_idx);
        for (i, pair) in fwd_bounded.iter().enumerate() {
            assert_eq!(pair.0, Key::from(keys[i].clone()));
            assert_eq!(pair.1, make_val(i));
        }

        // 2. Reverse KVScanner (unbounded and upper-bounded).
        let rev_all = collect_scanner(
            &client,
            ts.clone(),
            full_range.clone(),
            ScanOptions::new().batch_size(256).reverse(true),
        )
        .await?;
        assert_eq!(rev_all.len(), row_num);
        for (idx, pair) in rev_all.iter().enumerate() {
            let expected_i = row_num - 1 - idx;
            assert_eq!(pair.0, Key::from(keys[expected_i].clone()));
            assert_eq!(pair.1, make_val(expected_i));
        }

        // 3. `key_only(true)` then back to `key_only(false)`.
        let key_only_all = collect_scanner(
            &client,
            ts.clone(),
            full_range.clone(),
            ScanOptions::new().batch_size(256).key_only(true),
        )
        .await?;
        assert_eq!(key_only_all.len(), row_num);
        for (i, pair) in key_only_all.iter().enumerate() {
            assert_eq!(pair.0, Key::from(keys[i].clone()));
            assert!(pair.1.is_empty(), "key_only scan must return empty values");
        }

        let key_only_bounded: Vec<Key> = snap
            .scan_keys(bounded_range.clone(), (upper_idx + 16) as u32)
            .await?
            .collect();
        assert_eq!(key_only_bounded.len(), upper_idx);
        for (i, k) in key_only_bounded.iter().enumerate() {
            assert_eq!(*k, Key::from(keys[i].clone()));
        }

        // 4. RC scan skips an uncommitted prewrite lock on `keys[0]` without blocking.
        let gate = PauseGate::new(1);
        let gate_hook = Arc::clone(&gate);
        fail::cfg_callback("after-prewrite", move || gate_hook.hook()).unwrap();
        defer!({
            gate.release();
            fail::remove("after-prewrite");
        });

        let writer_client = new_client().await?;
        let lock_key = keys[0].clone();
        let writer = tokio::spawn(async move {
            let mut w = writer_client.begin_optimistic().await?;
            w.put(lock_key, b"rc_scan_locked".to_vec()).await?;
            w.put(b"cg_scan_rc_sec".to_vec(), b"s".to_vec()).await?;
            w.commit().await?;
            Ok::<(), tikv_client::Error>(())
        });
        gate.wait_entered(Duration::from_secs(10));

        let rc_ts = client.current_timestamp().await?;
        let t0 = Instant::now();
        let rc_pairs = collect_scanner(
            &client,
            rc_ts,
            full_range.clone(),
            ScanOptions::new()
                .batch_size(256)
                .isolation_level(Some(IsolationLevel::Rc)),
        )
        .await?;
        assert!(
            t0.elapsed() < Duration::from_secs(2),
            "RC scan blocked on uncommitted lock: {:?}",
            t0.elapsed()
        );
        assert_eq!(rc_pairs.len(), row_num);
        assert_eq!(rc_pairs[0].1, make_val(0));

        gate.release();
        fail::remove("after-prewrite");
        writer.await.unwrap()?;

        delete_keys(&client, &keys).await?;
    }

    Ok(())
}

// ============================================================================
// Suite 3: Split (`client-go/integration_tests/split_test.go`)
// ============================================================================

// go: client-go integration_tests.TestSplitBatchGet L2
// go: client-go integration_tests.TestBatchGetUsingAsyncAPI L2
//
// Warms the client's `RegionCache`, splits the region live via PD's `split-region` operator
// without invalidating the cache, and verifies that `get`, `batch_get`, `scan`, and `KVScanner`
// transparently recover from `EpochNotMatch` (both cleanly and when combined with a live lock).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_split_region_live_get_batch_get_and_scan() -> Result<()> {
    init().await?;
    let _scenario = FailScenario::setup();
    let client = new_client().await?;
    let run_id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let prefix = format!("cg_split_live_{run_id}");

    let row_num = 64usize;
    let keys: Vec<Vec<u8>> = (0..row_num).map(|i| make_key(&prefix, i)).collect();
    let mut txn = client.begin_optimistic().await?;
    for (i, k) in keys.iter().enumerate() {
        txn.put(k.clone(), make_val(i)).await?;
    }
    txn.commit().await?;

    // Warm the client's RegionCache across the full range BEFORE splitting.
    let ts_warm = client.current_timestamp().await?;
    let mut warm_snap = client.snapshot(ts_warm, TransactionOptions::new_optimistic());
    assert_eq!(warm_snap.get(keys[0].clone()).await?, Some(make_val(0)));
    assert_eq!(
        warm_snap.get(keys[row_num - 1].clone()).await?,
        Some(make_val(row_num - 1))
    );
    let _warm_bg: Vec<_> = warm_snap.batch_get(keys.clone()).await?.collect();

    // Split live at midpoint keys strictly between keys[20]/keys[21] and keys[44]/keys[45]
    // WITHOUT clearing the client's RegionCache (unique per-run prefix ensures the cluster
    // never already has a boundary at these split points).
    let split_1 = [keys[20].as_slice(), b"_mid"].concat();
    let split_2 = [keys[44].as_slice(), b"_mid"].concat();
    let split_3 = [keys[32].as_slice(), b"_mid"].concat();

    let reg_before = ctl::find_region_for_txn_key(&split_1).await?;
    let reg_after_1 = ctl::split_region_at_txn_key(&split_1).await?;
    assert!(
        reg_after_1.id != reg_before.id || reg_after_1.version > reg_before.version,
        "first live split must advance region metadata"
    );
    let reg_before_2 = ctl::find_region_for_txn_key(&split_2).await?;
    let reg_after_2 = ctl::split_region_at_txn_key(&split_2).await?;
    assert!(
        reg_after_2.id != reg_before_2.id || reg_after_2.version > reg_before_2.version,
        "second live split must advance region metadata"
    );

    // Every read below uses the existing `client` whose cache still holds the pre-split epoch,
    // forcing `EpochNotMatch` recovery across `get`, `batch_get`, `scan`, and `KVScanner`.
    let ts = client.current_timestamp().await?;
    let mut snap = client.snapshot(ts.clone(), TransactionOptions::new_optimistic());

    // 1. Point gets in all three post-split child regions.
    for idx in [0usize, 19, 20, 43, 44, row_num - 1] {
        assert_eq!(snap.get(keys[idx].clone()).await?, Some(make_val(idx)));
    }

    // 2. Multi-region batch_get spanning all split halves + a missing key.
    let mut bg_keys = keys.clone();
    bg_keys.push(format!("{prefix}_missing").into_bytes());
    let bg: HashMap<Key, Value> = snap.batch_get(bg_keys).await?.map(|p| (p.0, p.1)).collect();
    assert_eq!(bg.len(), row_num);
    for (i, k) in keys.iter().enumerate() {
        assert_eq!(bg.get(&Key::from(k.clone())), Some(&make_val(i)));
    }

    // 3. Forward and reverse KVScanner spanning the newly split boundaries.
    let range = prefix.as_bytes().to_vec()..prefix_end(&prefix);
    let fwd = collect_scanner(
        &client,
        ts.clone(),
        range.clone(),
        ScanOptions::new().batch_size(16),
    )
    .await?;
    assert_eq!(fwd.len(), row_num);
    for (i, p) in fwd.iter().enumerate() {
        assert_eq!(p.0, Key::from(keys[i].clone()));
        assert_eq!(p.1, make_val(i));
    }

    let rev = collect_scanner(
        &client,
        ts,
        range,
        ScanOptions::new().batch_size(16).reverse(true),
    )
    .await?;
    assert_eq!(rev.len(), row_num);
    for (idx, p) in rev.iter().enumerate() {
        let i = row_num - 1 - idx;
        assert_eq!(p.0, Key::from(keys[i].clone()));
        assert_eq!(p.1, make_val(i));
    }

    // 4. Split again at `split_3` while an uncommitted lock sits on `keys[0]` (RC batch_get).
    ctl::split_region_at_txn_key(&split_3).await?;
    let gate = PauseGate::new(1);
    let gate_hook = Arc::clone(&gate);
    fail::cfg_callback("after-prewrite", move || gate_hook.hook()).unwrap();
    defer!({
        gate.release();
        fail::remove("after-prewrite");
    });

    let writer_client = new_client().await?;
    let k0 = keys[0].clone();
    let writer = tokio::spawn(async move {
        let mut w = writer_client.begin_optimistic().await?;
        w.put(k0, b"after_split_lock".to_vec()).await?;
        w.put(b"cg_split_lock_sec".to_vec(), b"s".to_vec()).await?;
        w.commit().await?;
        Ok::<(), tikv_client::Error>(())
    });
    gate.wait_entered(Duration::from_secs(10));

    let ts_rc = client.current_timestamp().await?;
    let mut rc_snap = client.snapshot(
        ts_rc,
        TransactionOptions::new_optimistic().isolation_level(Some(IsolationLevel::Rc)),
    );
    let bg_locked: HashMap<Key, Value> = rc_snap
        .batch_get(vec![
            keys[0].clone(),
            keys[31].clone(),
            keys[32].clone(),
            keys[63].clone(),
        ])
        .await?
        .map(|p| (p.0, p.1))
        .collect();
    assert_eq!(bg_locked.len(), 4);
    assert_eq!(
        bg_locked.get(&Key::from(keys[0].clone())),
        Some(&make_val(0))
    );
    assert_eq!(
        bg_locked.get(&Key::from(keys[32].clone())),
        Some(&make_val(32))
    );

    gate.release();
    writer.await.unwrap()?;

    Ok(())
}

// ============================================================================
// Suite 4: SafePoint / GC (`client-go/integration_tests/safepoint_test.go`)
// ============================================================================

// go: client-go integration_tests.TestSafePoint L2
//
// Exercises PD GC safepoint advancement via `TransactionClient::gc`, monotonic non-regression
// (re-submitting an older safepoint returns `Ok(false)`), and `validate_read_ts` stale-read
// boundary validation against live PD timestamps.
//
// Note: client-side `SafePointCache::check_visibility` (`ErrGCTooEarly` / `9001`) currently lives
// in `tidb-rs/crates/store` rather than `client-rust::Snapshot` (documented in `specs/testing/spec.md`).
#[tokio::test]
#[serial]
async fn txn_safepoint_gc_monotonic_and_stale_read_validation() -> Result<()> {
    init().await?;
    let client = new_client().await?;
    let prefix = "cg_safepoint";

    let keys: Vec<Vec<u8>> = (0..10).map(|i| make_key(prefix, i)).collect();
    let mut txn = client.begin_optimistic().await?;
    for (i, k) in keys.iter().enumerate() {
        txn.put(k.clone(), make_val(i)).await?;
    }
    txn.commit().await?;

    let older_ts = client.current_timestamp().await?;
    let mut snap = client.snapshot(older_ts.clone(), TransactionOptions::new_optimistic());
    assert_eq!(snap.get(keys[0].clone()).await?, Some(make_val(0)));

    // Advance PD's GC safepoint to a newer timestamp (`newer_ts > older_ts`).
    let newer_ts = client.current_timestamp().await?;
    assert!(newer_ts.version() > older_ts.version());
    assert!(
        client.gc(newer_ts.clone()).await?,
        "advancing PD GC safepoint to a newer TSO must succeed"
    );

    // Attempting to move PD's GC safepoint backwards must be rejected monotonically (`Ok(false)`).
    assert!(
        !client.gc(older_ts.clone()).await?,
        "regressing PD GC safepoint to an older TSO must return false"
    );

    // Live PD `validate_read_ts` checks:
    // - `u64::MAX` is rejected for stale reads (`is_stale_read = true`), accepted for non-stale.
    // - A timestamp ahead of PD's current TSO is rejected for stale reads.
    // - A current/past timestamp is accepted for both stale and non-stale reads.
    assert!(client.validate_read_ts(u64::MAX, true).await.is_err());
    client.validate_read_ts(u64::MAX, false).await?;

    let now_ts = client.current_timestamp().await?;
    client.validate_read_ts(now_ts.version(), false).await?;
    client.validate_read_ts(older_ts.version(), true).await?;

    // +60s physical offset ahead of PD TSO must be rejected as a future stale read.
    let future_ts = now_ts.version() + (60_000u64 << 18);
    assert!(
        client.validate_read_ts(future_ts, true).await.is_err(),
        "stale read at future TSO must be rejected by validate_read_ts"
    );

    // A fresh snapshot at `now_ts` continues to read committed keys cleanly after GC safepoint update.
    let mut fresh_snap = client.snapshot(now_ts, TransactionOptions::new_optimistic());
    let bg: HashMap<Key, Value> = fresh_snap
        .batch_get(keys.clone())
        .await?
        .map(|p| (p.0, p.1))
        .collect();
    assert_eq!(bg.len(), keys.len());

    Ok(())
}
