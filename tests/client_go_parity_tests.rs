// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
//
// Real-cluster integration test suites mirroring `client-go/integration_tests/`
// (`snapshot_test.go`, `scan_test.go`, `split_test.go`, `safepoint_test.go`,
// `isolation_test.go`, `lock_test.go`, `1pc_test.go`, `async_commit_test.go`, `2pc_test.go`,
// `async_commit_fail_test.go`, `prewrite_test.go`, `delete_range_test.go`).
// See `specs/testing/spec.md` §3-§8 for the traceability matrix and known differences.

#![cfg(feature = "integration-tests")]
#![allow(clippy::result_large_err)]

mod common;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use common::{ctl, init, pd_addrs, DeferContext};
use fail::FailScenario;
use serial_test::serial;
use tikv_client::proto::kvrpcpb;
use tikv_client::transaction::{HeartbeatOption, ResolveLocksOptions};
use tikv_client::{
    Backoff, BoundRange, CheckLevel, Config, Error, IsolationLevel, Key, KvPair, ReplicaRead,
    Result, ScanOptions, Timestamp, TimestampExt, TransactionClient, TransactionOptions, Value,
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

/// Poll `scan_locks` over `range` until TiKV reports no remaining locks.
///
/// An empty `scan_locks` confirms TiKV has applied the secondary-key commit (or lock cleanup),
/// while the trailing 20 ms sleep is a test heuristic to let the detached `commit_secondary`
/// Tokio task finish dropping before runtime teardown.
async fn wait_for_no_locks(
    client: &TransactionClient,
    range: impl Into<BoundRange> + Clone,
) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let ts = client.current_timestamp().await?;
        let locks = client.scan_locks(&ts, range.clone(), 1024).await?;
        if locks.is_empty() {
            // Heuristic grace period so the detached `commit_secondary` task can drop cleanly
            // after TiKV has applied the secondary commit RPC.
            tokio::time::sleep(Duration::from_millis(20)).await;
            return Ok(());
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {} lock(s) to drain",
            locks.len()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn delete_keys(client: &TransactionClient, keys: &[Vec<u8>]) -> Result<()> {
    if keys.is_empty() {
        return Ok(());
    }
    let mut txn = client.begin_optimistic().await?;
    for k in keys {
        txn.delete(k.clone()).await?;
    }
    txn.commit().await?;
    let min_k = keys.iter().min().unwrap().clone();
    let max_k = keys.iter().max().unwrap().clone();
    wait_for_no_locks(client, min_k..=max_k).await?;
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

    let secondary_key = b"cg_snap_rc_secondary".to_vec();
    wait_for_no_locks(&client, secondary_key.clone()..=secondary_key.clone()).await?;
    let ts_after = client.current_timestamp().await?;
    let mut rc_after = client.snapshot(ts_after, rc_opts);
    assert_eq!(
        rc_after.get(keys[0].clone()).await?,
        Some(b"rc_updated_v1".to_vec())
    );
    assert_eq!(
        rc_after.get(secondary_key.clone()).await?,
        Some(b"sec".to_vec())
    );
    delete_keys(&client, &[secondary_key]).await?;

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
    wait_for_no_locks(&client, key_x.clone()..=key_y.clone()).await?;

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

        // Drain the detached background secondary-key commit before deleting keys / exiting so
        // Tokio runtime shutdown never cancels it or leaves a residual secondary lock.
        let rc_sec_key = b"cg_scan_rc_sec".to_vec();
        wait_for_no_locks(&client, rc_sec_key.clone()..=rc_sec_key.clone()).await?;
        let mut cleanup_keys = keys;
        cleanup_keys.push(rc_sec_key);
        delete_keys(&client, &cleanup_keys).await?;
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
    let split_sec_key = b"cg_split_lock_sec".to_vec();
    wait_for_no_locks(&client, split_sec_key.clone()..=split_sec_key.clone()).await?;
    delete_keys(&client, &[split_sec_key]).await?;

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

    delete_keys(&client, &keys).await?;

    Ok(())
}

// ============================================================================
// Suite 5: Isolation (`client-go/integration_tests/isolation_test.go`)
// ============================================================================

// go: client-go integration_tests.TestWriteWriteConflict L2
//
// Runs 10 concurrent optimistic writers retrying write-write conflicts on one contended key
// and asserts all committed `[start_ts, commit_ts]` intervals are strictly non-overlapping.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_isolation_write_write_conflict() -> Result<()> {
    init().await?;
    let client = Arc::new(new_client().await?);
    let key = b"cg_iso_ww_k".to_vec();

    const THREAD_COUNT: usize = 10;
    const SETS_PER_THREAD: usize = 25;

    let mut handles = Vec::with_capacity(THREAD_COUNT);
    for worker in 0..THREAD_COUNT {
        let client = Arc::clone(&client);
        let key = key.clone();
        handles.push(tokio::spawn(async move {
            let mut local = Vec::with_capacity(SETS_PER_THREAD);
            for iter in 0..SETS_PER_THREAD {
                let val = format!("w{worker}_{iter}").into_bytes();
                let mut committed = None;
                for _attempt in 0..200 {
                    let mut txn = client
                        .begin_with_options(
                            TransactionOptions::new_optimistic().drop_check(CheckLevel::None),
                        )
                        .await?;
                    let start_ts = txn.start_timestamp().version();
                    txn.put(key.clone(), val.clone()).await?;
                    if let Ok(Some(commit_ts)) = txn.commit().await {
                        committed = Some((start_ts, commit_ts.version()));
                        break;
                    }
                }
                local.push(committed.expect("contended optimistic writer exceeded retry budget"));
            }
            Ok::<Vec<(u64, u64)>, tikv_client::Error>(local)
        }));
    }

    let mut writes = Vec::with_capacity(THREAD_COUNT * SETS_PER_THREAD);
    for h in handles {
        writes.extend(h.await.unwrap()?);
    }
    assert_eq!(writes.len(), THREAD_COUNT * SETS_PER_THREAD);

    writes.sort_by_key(|&(start_ts, _)| start_ts);
    for pair in writes.windows(2) {
        let (prev_start, prev_commit) = pair[0];
        let (next_start, _next_commit) = pair[1];
        assert!(
            prev_commit < next_start,
            "overlapping committed write intervals: [{prev_start}, {prev_commit}] vs start {next_start}"
        );
    }

    delete_keys(&client, &[key]).await?;
    Ok(())
}

// go: client-go integration_tests.TestReadWriteConflict L2
//
// Runs 8 concurrent snapshot-isolation readers against a sequential writer updating a single key
// through versions `0..=15` and verifies every read observes the exact value committed before
// its `start_ts` (no dirty reads, no skipped or regressed versions).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_isolation_read_write_conflict() -> Result<()> {
    init().await?;
    let client = Arc::new(new_client().await?);
    let key = b"cg_iso_rw_k".to_vec();

    const READ_THREAD_COUNT: usize = 8;
    const WRITE_COUNT: usize = 15;

    // Seed initial version "0".
    let mut seed = client.begin_optimistic().await?;
    seed.put(key.clone(), b"0".to_vec()).await?;
    seed.commit().await?;

    let write_done = Arc::new(AtomicBool::new(false));
    let writer_client = Arc::clone(&client);
    let writer_key = key.clone();
    let writer_done = Arc::clone(&write_done);
    let writer = tokio::spawn(async move {
        let mut writes = Vec::with_capacity(WRITE_COUNT);
        for i in 1..=WRITE_COUNT {
            let val = i.to_string().into_bytes();
            let mut rec = None;
            for _attempt in 0..50 {
                let mut txn = writer_client
                    .begin_with_options(
                        TransactionOptions::new_optimistic().drop_check(CheckLevel::None),
                    )
                    .await?;
                let start_ts = txn.start_timestamp().version();
                txn.put(writer_key.clone(), val.clone()).await?;
                if let Ok(Some(commit_ts)) = txn.commit().await {
                    rec = Some((start_ts, commit_ts.version()));
                    break;
                }
            }
            writes.push(rec.expect("sequential writer failed to commit"));
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        writer_done.store(true, Ordering::Release);
        Ok::<Vec<(u64, u64)>, tikv_client::Error>(writes)
    });

    let mut readers = Vec::with_capacity(READ_THREAD_COUNT);
    for _ in 0..READ_THREAD_COUNT {
        let client = Arc::clone(&client);
        let key = key.clone();
        let done = Arc::clone(&write_done);
        readers.push(tokio::spawn(async move {
            let mut local = Vec::new();
            while !done.load(Ordering::Acquire) {
                let mut txn = client
                    .begin_with_options(
                        TransactionOptions::new_optimistic().drop_check(CheckLevel::None),
                    )
                    .await?;
                let start_ts = txn.start_timestamp().version();
                // Do not swallow errors or `Ok(None)`: after seeding `"0"`, the key must always
                // exist under Snapshot Isolation, and only explicitly retryable KeyErrors may
                // be retried (matching client-go `GetWithRetry`, `isolation_test.go:117-133`).
                match txn.get(key.clone()).await {
                    Ok(Some(val)) => local.push((start_ts, val)),
                    Ok(None) => {
                        panic!("SI violation: seeded key returned None at start_ts={start_ts}");
                    }
                    Err(Error::KeyError(ke)) if !ke.retryable.is_empty() => continue,
                    Err(err) => return Err(err),
                }
            }
            Ok::<Vec<(u64, Value)>, tikv_client::Error>(local)
        }));
    }

    let writes = writer.await.unwrap()?;
    assert_eq!(writes.len(), WRITE_COUNT);
    let mut reads = Vec::new();
    for r in readers {
        reads.extend(r.await.unwrap()?);
    }
    assert!(
        reads.len() >= 10,
        "expected concurrent reads while writer progressed, got {}",
        reads.len()
    );

    reads.sort_by_key(|(start_ts, _)| *start_ts);
    let distinct: HashSet<Vec<u8>> = reads.iter().map(|(_, v)| v.clone()).collect();
    assert!(
        distinct.len() >= 2,
        "expected readers to observe multiple versions, saw {:?}",
        distinct
    );

    // Every read whose `start_ts < writes[i].commit_ts` must see version `i` (committed before it).
    let mut j = 0usize;
    for (i, &(_w_start, w_commit)) in writes.iter().enumerate() {
        let expected = i.to_string().into_bytes();
        while j < reads.len() && reads[j].0 < w_commit {
            assert_eq!(
                reads[j].1, expected,
                "SI violation at read start_ts={} (before write {} commit_ts={})",
                reads[j].0, i, w_commit
            );
            j += 1;
        }
    }
    let final_expected = WRITE_COUNT.to_string().into_bytes();
    while j < reads.len() {
        assert_eq!(
            reads[j].1, final_expected,
            "SI violation after last commit at read start_ts={}",
            reads[j].0
        );
        j += 1;
    }

    delete_keys(&client, &[key]).await?;
    Ok(())
}

// ============================================================================
// Suite 6: Lock Resolution, TTL & Heartbeat (`client-go/integration_tests/lock_test.go`)
// ============================================================================

/// Leaves an uncommitted or partially-committed 2-key 2PC transaction where `primary_key`
/// is always written first so `Buffer::get_primary_key()` selects it as the transaction primary.
async fn leave_2pc_lock(
    client: &TransactionClient,
    primary_key: Vec<u8>,
    primary_val: Vec<u8>,
    secondary_key: Vec<u8>,
    secondary_val: Option<Vec<u8>>,
    commit_primary: bool,
) -> Result<()> {
    let mut txn = client
        .begin_with_options(
            TransactionOptions::new_optimistic()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(CheckLevel::None),
        )
        .await?;
    txn.put(primary_key, primary_val).await?;
    match secondary_val {
        Some(v) => txn.put(secondary_key, v).await?,
        None => txn.delete(secondary_key).await?,
    }
    if commit_primary {
        // `before-commit-secondary = return(0)` commits primary synchronously and aborts
        // the background secondary commit so `secondary_key` keeps its prewrite lock.
        txn.commit().await?;
    } else {
        // `after-prewrite = return` stops right after prewrite, leaving both locks uncommitted.
        assert!(txn.commit().await.is_err());
    }
    Ok(())
}

// go: client-go integration_tests.TestScanLockResolveWithGet L2
// go: client-go integration_tests.TestScanLockResolveWithSeek L2
// go: client-go integration_tests.TestScanLockResolveWithSeekKeyOnly L2
// go: client-go integration_tests.TestScanLockResolveWithBatchGet L2
// go: client-go integration_tests.TestCleanLock L2
//
// Pre-populates 5 disjoint alphabet subsets with both committed-primary/uncommitted-secondary
// locks (Put + Delete) and expired uncommitted prewrite locks, then verifies lock resolution
// across `get`, `batch_get`, forward `KVScanner`, `key_only` scan, and optimistic overwrite.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_lock_resolve_on_get_batch_get_scan_and_key_only() -> Result<()> {
    init().await?;
    let _scenario = FailScenario::setup();
    let client = new_client().await?;
    let base = "cg_lres";
    let sub_key = |sub: usize, name: &str| format!("{base}_{sub}_{name}").into_bytes();

    defer!({
        fail::remove("after-prewrite");
        fail::remove("before-commit-secondary");
    });

    // 1. Seed a..=z, bar, and initial "cc" on c across subsets 0..4.
    for sub in 0..4usize {
        let mut seed = client.begin_optimistic().await?;
        for ch in b'a'..=b'z' {
            let name = (ch as char).to_string();
            seed.put(sub_key(sub, &name), vec![ch]).await?;
        }
        seed.put(sub_key(sub, "bar"), b"bar".to_vec()).await?;
        seed.put(sub_key(sub, "c"), b"cc".to_vec()).await?;
        seed.commit().await?;
    }
    wait_for_no_locks(&client, base.as_bytes().to_vec()..prefix_end(base)).await?;

    // 2. Leave committed-primary / uncommitted-secondary locks on `c` (Put "c") and `bar` (Delete)
    //    for subsets 0..4.
    fail::cfg("before-commit-secondary", "return(0)").unwrap();
    for sub in 0..4usize {
        leave_2pc_lock(
            &client,
            sub_key(sub, "z1"),
            b"z1".to_vec(),
            sub_key(sub, "c"),
            Some(b"c".to_vec()),
            true,
        )
        .await?;
        leave_2pc_lock(
            &client,
            sub_key(sub, "z4"),
            b"z4".to_vec(),
            sub_key(sub, "bar"),
            None,
            true,
        )
        .await?;
    }
    // Give the detached `commit_secondary` tasks a moment to observe `return(0)` and exit
    // before removing the failpoint.
    tokio::time::sleep(Duration::from_millis(150)).await;
    fail::remove("before-commit-secondary");

    // 3. Leave uncommitted prewrite locks on `d` ("dd") and `foo` ("foo") for subsets 0..4,
    //    plus lock every key `a..=z` individually as its own uncommitted primary in subset 4
    //    (matching client-go `TestCleanLock`, `lock_test.go:222-235`).
    fail::cfg("after-prewrite", "return").unwrap();
    for sub in 0..4usize {
        leave_2pc_lock(
            &client,
            sub_key(sub, "z2"),
            b"z2".to_vec(),
            sub_key(sub, "d"),
            Some(b"dd".to_vec()),
            false,
        )
        .await?;
        leave_2pc_lock(
            &client,
            sub_key(sub, "z3"),
            b"z3".to_vec(),
            sub_key(sub, "foo"),
            Some(b"foo".to_vec()),
            false,
        )
        .await?;
    }
    for ch in b'a'..=b'z' {
        let k = sub_key(4, &(ch as char).to_string());
        let mut txn = client
            .begin_with_options(
                TransactionOptions::new_optimistic()
                    .heartbeat_option(HeartbeatOption::NoHeartbeat)
                    .drop_check(CheckLevel::None),
            )
            .await?;
        txn.put(k, vec![ch]).await?;
        assert!(txn.commit().await.is_err());
    }
    fail::remove("after-prewrite");

    // Verify locks are actually present before waiting once for the 3 s prewrite TTL to expire.
    let ts_locked = client.current_timestamp().await?;
    let locks_before = client
        .scan_locks(&ts_locked, base.as_bytes().to_vec()..prefix_end(base), 1024)
        .await?;
    assert!(
        locks_before.len() >= 4 * 6 + 26,
        "expected >= 50 seeded locks (4 subsets x 6 + 26 TestCleanLock primaries), got {}",
        locks_before.len()
    );

    tokio::time::sleep(Duration::from_secs(4)).await;

    // Subset 0: resolve via `get` (TestScanLockResolveWithGet).
    {
        let mut txn = client.begin_optimistic().await?;
        for ch in b'a'..=b'z' {
            let name = (ch as char).to_string();
            assert_eq!(txn.get(sub_key(0, &name)).await?, Some(vec![ch]));
        }
        assert_eq!(txn.get(sub_key(0, "bar")).await?, None);
        assert_eq!(txn.get(sub_key(0, "foo")).await?, None);
        txn.rollback().await?;
    }

    // Subset 1: resolve via `batch_get` (TestScanLockResolveWithBatchGet).
    {
        let mut keys: Vec<Vec<u8>> = (b'a'..=b'z')
            .map(|ch| sub_key(1, &(ch as char).to_string()))
            .collect();
        keys.push(sub_key(1, "bar"));
        keys.push(sub_key(1, "foo"));
        let mut txn = client.begin_optimistic().await?;
        let got: HashMap<Key, Value> = txn.batch_get(keys).await?.map(|p| (p.0, p.1)).collect();
        assert_eq!(got.len(), 26);
        for ch in b'a'..=b'z' {
            let k = Key::from(sub_key(1, &(ch as char).to_string()));
            assert_eq!(got.get(&k), Some(&vec![ch]));
        }
        assert!(!got.contains_key(&Key::from(sub_key(1, "bar"))));
        assert!(!got.contains_key(&Key::from(sub_key(1, "foo"))));
        txn.rollback().await?;
    }

    // Subset 2: resolve via forward `KVScanner` (TestScanLockResolveWithSeek).
    {
        let ts = client.current_timestamp().await?;
        let range = sub_key(2, "a")..sub_key(2, "z0");
        let pairs = collect_scanner(&client, ts, range, ScanOptions::new().batch_size(16)).await?;
        assert_eq!(pairs.len(), 26);
        for (idx, ch) in (b'a'..=b'z').enumerate() {
            assert_eq!(
                pairs[idx].0,
                Key::from(sub_key(2, &(ch as char).to_string()))
            );
            assert_eq!(pairs[idx].1, vec![ch]);
        }
    }

    // Subset 3: resolve via `key_only` `KVScanner` (TestScanLockResolveWithSeekKeyOnly).
    {
        let ts = client.current_timestamp().await?;
        let range = sub_key(3, "a")..sub_key(3, "z0");
        let pairs = collect_scanner(
            &client,
            ts,
            range,
            ScanOptions::new().batch_size(16).key_only(true),
        )
        .await?;
        assert_eq!(pairs.len(), 26);
        for (idx, ch) in (b'a'..=b'z').enumerate() {
            assert_eq!(
                pairs[idx].0,
                Key::from(sub_key(3, &(ch as char).to_string()))
            );
            if ch == b'c' || ch == b'd' {
                // Per-pair lock resolution (`resolve_current_lock`, mirroring client-go
                // `txnkv/txnsnapshot/scan.go:164-193`) falls back to a point `Get`, so the
                // resolved key may carry its value even when `key_only` is enabled.
                assert!(
                    pairs[idx].1.is_empty() || pairs[idx].1 == vec![ch],
                    "unexpected resolved value for key_only locked key {}: {:?}",
                    ch as char,
                    pairs[idx].1
                );
            } else {
                assert!(
                    pairs[idx].1.is_empty(),
                    "unlocked key {} in key_only scan must have empty value",
                    ch as char
                );
            }
        }
    }

    // Subset 4: resolve all 26 primary locks during optimistic write commit (TestCleanLock).
    {
        let mut txn = client.begin_optimistic().await?;
        for ch in b'a'..=b'z' {
            let name = (ch as char).to_string();
            txn.put(sub_key(4, &name), vec![ch + 1]).await?;
        }
        txn.commit().await?;

        let ts = client.current_timestamp().await?;
        let mut snap = client.snapshot(ts, TransactionOptions::new_optimistic());
        for ch in b'a'..=b'z' {
            let name = (ch as char).to_string();
            assert_eq!(snap.get(sub_key(4, &name)).await?, Some(vec![ch + 1]));
        }
    }

    // Wait for any background read-side lock cleanups to finish, then verify 0 locks on a..z0.
    for sub in 0..5usize {
        wait_for_no_locks(&client, sub_key(sub, "a")..sub_key(sub, "z0")).await?;
    }
    // Clean up remaining primary keys (`z2`, `z3`) via `cleanup_locks`.
    let ts_clean = client.current_timestamp().await?;
    client
        .cleanup_locks(
            base.as_bytes().to_vec()..prefix_end(base),
            &ts_clean,
            ResolveLocksOptions {
                async_commit_only: false,
                ..Default::default()
            },
        )
        .await?;
    wait_for_no_locks(&client, base.as_bytes().to_vec()..prefix_end(base)).await?;

    Ok(())
}

// go: client-go integration_tests.TestTxnHeartBeat L3
// go: client-go integration_tests.TestCheckTxnStatusTTL L3
// go: client-go integration_tests.TestCheckTxnStatus L3
// go: client-go integration_tests.TestZeroMinCommitTS L2
// go: client-go integration_tests.TestResolveLocksForRead L3
//
// Exercises explicit `send_heart_beat` (including rejection after external lock rollback),
// `mvcc_get_by_key`, `TestZeroMinCommitTS` (`min_commit_ts == 0` with `caller_start_ts = 0`
// vs `u64::MAX`), and `resolve_lock_info` (`for_read = false/true`) across live and expired TTL.
// Note: `client-rust` does not expose custom `advise_lock_ttl` or raw `TransactionStatus`
// (`action`/`commit_ts`) publicly; status classification is unit-tested in `src/transaction/lock.rs`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_lock_check_status_resolve_lock_info_and_heartbeat() -> Result<()> {
    init().await?;
    let _scenario = FailScenario::setup();
    let client = new_client().await?;
    defer!({
        fail::remove("after-prewrite");
    });

    let region_backoff = || Backoff::no_jitter_backoff(2, 500, 10);

    // Part A: Explicit `send_heart_beat` + `mvcc_get_by_key` on a pessimistic primary lock,
    // plus TiKV rejection when heartbeating after the primary lock is externally rolled back.
    let hb_key = b"cg_lock_hb_k".to_vec();
    {
        let mut ptxn = client
            .begin_with_options(
                TransactionOptions::new_pessimistic()
                    .heartbeat_option(HeartbeatOption::NoHeartbeat)
                    .drop_check(CheckLevel::None),
            )
            .await?;
        ptxn.lock_keys(vec![hb_key.clone()]).await?;

        let mvcc_locked = client
            .mvcc_get_by_key(hb_key.clone(), region_backoff())
            .await?;
        assert!(mvcc_locked.error.is_empty());
        let lock_info = mvcc_locked
            .info
            .as_ref()
            .and_then(|i| i.lock.as_ref())
            .expect("mvcc_get_by_key must report active pessimistic lock");
        assert_eq!(lock_info.start_ts, ptxn.start_timestamp().version());

        // `send_heart_beat` updates TTL to `elapsed + MAX_TTL (20000 ms)`.
        let new_ttl = ptxn.send_heart_beat().await?;
        assert!(
            new_ttl >= 20_000,
            "expected send_heart_beat to extend TTL to >= 20000ms, got {new_ttl}"
        );
        let new_ttl_2 = ptxn.send_heart_beat().await?;
        assert!(
            new_ttl_2 >= new_ttl,
            "heartbeat TTL must not regress: {new_ttl_2} < {new_ttl}"
        );

        // Force-clean the lock externally via GC `cleanup_locks` while `ptxn` stays Active,
        // matching `TestTxnHeartBeat` (`lock_test.go:310-316`): TiKV must reject heartbeat.
        let safepoint = client.current_timestamp().await?;
        client
            .cleanup_locks(
                hb_key.clone()..=hb_key.clone(),
                &safepoint,
                ResolveLocksOptions {
                    async_commit_only: false,
                    ..Default::default()
                },
            )
            .await?;
        wait_for_no_locks(&client, hb_key.clone()..=hb_key.clone()).await?;

        let hb_after_rollback = ptxn.send_heart_beat().await;
        assert!(
            hb_after_rollback.is_err(),
            "send_heart_beat must fail after primary lock is rolled back, got {hb_after_rollback:?}"
        );

        let mvcc_after = client
            .mvcc_get_by_key(hb_key.clone(), region_backoff())
            .await?;
        assert!(
            mvcc_after
                .info
                .as_ref()
                .and_then(|i| i.lock.as_ref())
                .is_none(),
            "pessimistic lock must be absent after rollback"
        );
    }

    // Part B: `resolve_lock_info` on a live zero-`min_commit_ts` prewrite lock vs after TTL expiry.
    // Mirror `client-go/integration_tests/lock_test.go:581-608` (`TestZeroMinCommitTS`), which
    // uses `mockZeroCommitTS` (`prewrite.go:127-132`) to inject `min_commit_ts == 0` into a 2PC
    // prewrite lock.
    let k_pri = b"cg_lock_rli_pri".to_vec();
    let k_sec = b"cg_lock_rli_sec".to_vec();
    fail::cfg("mock-zero-min-commit-ts", "return").unwrap();
    fail::cfg("after-prewrite", "return").unwrap();
    defer! {{
        fail::remove("mock-zero-min-commit-ts");
        fail::remove("after-prewrite");
    }}
    leave_2pc_lock(
        &client,
        k_pri.clone(),
        b"pri_val".to_vec(),
        k_sec.clone(),
        Some(b"sec_val".to_vec()),
        false,
    )
    .await?;
    fail::remove("mock-zero-min-commit-ts");
    fail::remove("after-prewrite");

    let scan_ts = client.current_timestamp().await?;
    let sec_locks = client
        .scan_locks(&scan_ts, k_sec.clone()..=k_sec.clone(), 16)
        .await?;
    assert_eq!(sec_locks.len(), 1);
    let sec_lock = sec_locks[0].clone();
    assert_eq!(
        sec_lock.min_commit_ts, 0,
        "expected injected zero min_commit_ts on prewrite lock"
    );

    let mvcc_pri = client
        .mvcc_get_by_key(k_pri.clone(), region_backoff())
        .await?;
    assert!(
        mvcc_pri
            .info
            .as_ref()
            .and_then(|i| i.lock.as_ref())
            .is_some(),
        "primary key must hold active prewrite lock"
    );

    // 1. Live lock with `for_read = false`: must report `ms_before_expired > 0` without rolling back.
    let caller_ts = client.current_timestamp().await?.version();
    let ms_live = client
        .resolve_lock_info(sec_lock.clone(), caller_ts, false, region_backoff())
        .await?;
    assert!(
        ms_live > 0,
        "live non-expired lock must return ms_before_expired > 0 for_read=false, got {ms_live}"
    );
    assert_eq!(
        client
            .scan_locks(&scan_ts, k_pri.clone()..=k_sec.clone(), 16)
            .await?
            .len(),
        2,
        "live lock must not be rolled back before TTL expires"
    );

    // 2. `TestZeroMinCommitTS` (`lock_test.go:581-608`):
    //    - `for_read = true` with `caller_start_ts = 0`: cannot push `min_commit_ts`, waits (`> 0`).
    //    - `for_read = true` with `caller_start_ts = u64::MAX`: pushes `min_commit_ts` (`== 0`)
    //      while keeping the live lock intact.
    let ms_zero_caller = client
        .resolve_lock_info(sec_lock.clone(), 0, true, region_backoff())
        .await?;
    assert!(
        ms_zero_caller > 0,
        "for_read=true with caller_start_ts=0 must wait on live lock, got {ms_zero_caller}"
    );
    let ms_max_caller = client
        .resolve_lock_info(sec_lock.clone(), u64::MAX, true, region_backoff())
        .await?;
    assert_eq!(
        ms_max_caller, 0,
        "for_read=true with caller_start_ts=u64::MAX must push min_commit_ts and return 0"
    );
    assert_eq!(
        client
            .scan_locks(&scan_ts, k_pri.clone()..=k_sec.clone(), 16)
            .await?
            .len(),
        2,
        "pushing min_commit_ts for_read must leave the live lock intact"
    );

    // 3. Wait past the 3 s prewrite TTL, then resolve with `for_read = false`: must roll back
    //    both primary and secondary locks and return `0`.
    tokio::time::sleep(Duration::from_secs(4)).await;
    let expired_caller_ts = client.current_timestamp().await?.version();
    let ms_expired = client
        .resolve_lock_info(sec_lock, expired_caller_ts, false, region_backoff())
        .await?;
    assert_eq!(ms_expired, 0, "expired lock must resolve cleanly");

    wait_for_no_locks(&client, k_pri.clone()..=k_sec.clone()).await?;
    let mvcc_resolved = client
        .mvcc_get_by_key(k_pri.clone(), region_backoff())
        .await?;
    assert!(
        mvcc_resolved
            .info
            .as_ref()
            .and_then(|i| i.lock.as_ref())
            .is_none(),
        "primary lock must be cleared after expired lock resolution"
    );

    Ok(())
}

// go: client-go integration_tests.TestPrewriteEncountersLargerTsLock L2
// go: client-go integration_tests.TestBatchResolveLocks L2
//
// Part A: While a newer transaction (`t2`, `start_ts > t1.start_ts`) stays paused at
// `after-prewrite` holding live locks on `k1`/`k2`, an older optimistic transaction (`t1`)
// must fail within 1 s with `Error::KeyError(WriteConflict)` without waiting for `t2`'s TTL.
// Part B: Multi-region `cleanup_locks` across a live PD split resolves UNEXPIRED locks
// immediately (without sleeping for TTL), rolling back the 2PC transaction and recovering/
// committing the async-commit transaction.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_lock_prewrite_encounters_larger_ts_and_batch_resolve() -> Result<()> {
    init().await?;
    let _scenario = FailScenario::setup();
    let client = new_client().await?;
    defer!({
        fail::remove("after-prewrite");
    });

    // ---- Part A: Prewrite encounters larger-TS lock (Go-faithful: t2 stays paused) ----
    {
        let k1 = b"cg_lock_lts_k1".to_vec();
        let k2 = b"cg_lock_lts_k2".to_vec();

        let mut t1 = client
            .begin_with_options(TransactionOptions::new_optimistic().drop_check(CheckLevel::None))
            .await?;
        let t1_start = t1.start_timestamp().version();
        t1.put(k1.clone(), b"t1_v1".to_vec()).await?;
        t1.put(k2.clone(), b"t1_v2".to_vec()).await?;

        let gate = PauseGate::new(1);
        let gate_hook = Arc::clone(&gate);
        fail::cfg_callback("after-prewrite", move || gate_hook.hook()).unwrap();
        defer!({
            gate.release();
            fail::remove("after-prewrite");
        });

        let t2_client = new_client().await?;
        let t2_k1 = k1.clone();
        let t2_k2 = k2.clone();
        let t2_start_cell = Arc::new(AtomicU64::new(0));
        let t2_start_writer = Arc::clone(&t2_start_cell);
        let t2_handle = tokio::spawn(async move {
            let mut t2 = t2_client.begin_optimistic().await?;
            let t2_ts = t2.start_timestamp().version();
            assert!(t2_ts > t1_start);
            t2_start_writer.store(t2_ts, Ordering::Release);
            t2.put(t2_k1, b"t2_v1".to_vec()).await?;
            t2.put(t2_k2, b"t2_v2".to_vec()).await?;
            t2.commit().await?;
            Ok::<(), tikv_client::Error>(())
        });

        // Wait until `t2` holds live prewrite locks on `k1` and `k2`, and keep `t2` PAUSED.
        gate.wait_entered(Duration::from_secs(10));
        let t2_start = t2_start_cell.load(Ordering::Acquire);
        assert!(t2_start > t1_start);

        // `t1.commit()` must fail immediately (< 1 s) with `WriteConflict` while `t2` is still
        // paused holding its 3 s TTL locks (matching `lock_test.go:922-927`).
        let commit_started = Instant::now();
        let t1_res = t1.commit().await;
        let t1_elapsed = commit_started.elapsed();
        assert!(
            t1_elapsed < Duration::from_secs(1),
            "optimistic prewrite against larger-TS lock stalled instead of returning WriteConflict immediately: {:?}",
            t1_elapsed
        );
        match t1_res {
            Err(Error::KeyError(ke)) => {
                let conflict = ke
                    .conflict
                    .expect("expected WriteConflict KeyError on larger-TS lock");
                assert_eq!(conflict.start_ts, t1_start);
                assert_eq!(conflict.conflict_ts, t2_start);
                assert_eq!(
                    conflict.reason,
                    kvrpcpb::write_conflict::Reason::Optimistic as i32
                );
            }
            other => {
                panic!("expected Error::KeyError(WriteConflict) for larger-TS lock, got {other:?}")
            }
        }

        // Only after `t1` has returned `WriteConflict` do we release `t2` to finish committing.
        gate.release();
        fail::remove("after-prewrite");
        t2_handle.await.unwrap()?;

        wait_for_no_locks(&client, k1.clone()..=k2.clone()).await?;
        let ts = client.current_timestamp().await?;
        let mut snap = client.snapshot(ts, TransactionOptions::new_optimistic());
        assert_eq!(snap.get(k1.clone()).await?, Some(b"t2_v1".to_vec()));
        assert_eq!(snap.get(k2.clone()).await?, Some(b"t2_v2".to_vec()));
        delete_keys(&client, &[k1, k2]).await?;
    }

    // ---- Part B: Multi-region batch resolve of UNEXPIRED locks (no TTL sleep) ----
    {
        let run_id = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let prefix = format!("cg_lock_batch_{run_id}");
        let k_2pc_lo = format!("{prefix}_a_2pc_lo").into_bytes();
        let k_ac_lo = format!("{prefix}_b_ac_lo").into_bytes();
        let split_mid = format!("{prefix}_m_split").into_bytes();
        let k_2pc_hi = format!("{prefix}_y_2pc_hi").into_bytes();
        let k_ac_hi = format!("{prefix}_z_ac_hi").into_bytes();

        // Split the key range so each transaction spans two regions.
        let reg_before = ctl::find_region_for_txn_key(&split_mid).await?;
        let reg_after = ctl::split_region_at_txn_key(&split_mid).await?;
        assert!(
            reg_after.id != reg_before.id || reg_after.version > reg_before.version,
            "live split must advance region metadata for multi-region batch resolve"
        );

        fail::cfg("after-prewrite", "return").unwrap();
        // 1. Standard 2PC txn spanning both split halves (will roll back).
        leave_2pc_lock(
            &client,
            k_2pc_lo.clone(),
            b"2pc_lo".to_vec(),
            k_2pc_hi.clone(),
            Some(b"2pc_hi".to_vec()),
            false,
        )
        .await?;

        // 2. Async-commit txn spanning both split halves (will recover & commit).
        let mut ac_txn = client
            .begin_with_options(
                TransactionOptions::new_optimistic()
                    .use_async_commit()
                    .heartbeat_option(HeartbeatOption::NoHeartbeat)
                    .drop_check(CheckLevel::None),
            )
            .await?;
        ac_txn.put(k_ac_lo.clone(), b"ac_lo".to_vec()).await?;
        ac_txn.put(k_ac_hi.clone(), b"ac_hi".to_vec()).await?;
        assert!(ac_txn.commit().await.is_err());
        fail::remove("after-prewrite");

        let range = prefix.as_bytes().to_vec()..prefix_end(&prefix);
        let ts_locked = client.current_timestamp().await?;
        let locks = client.scan_locks(&ts_locked, range.clone(), 64).await?;
        assert_eq!(locks.len(), 4);
        // Verify every lock is strictly unexpired BEFORE calling `cleanup_locks`
        // (matching `TestBatchResolveLocks`, `lock_test.go:540-553`).
        let now_physical_ms = ts_locked.version() >> 18;
        for lock in &locks {
            let expire_ms = (lock.lock_version >> 18).saturating_add(lock.lock_ttl);
            assert!(
                expire_ms > now_physical_ms,
                "lock on {:?} was already expired before cleanup_locks (expire={expire_ms}, now={now_physical_ms})",
                lock.key
            );
        }

        // Resolve immediately WITHOUT sleeping for TTL: GC `cleanup_locks` forces resolution
        // even for non-expired locks (`current_ts = u64::MAX`).
        let cleanup_started = Instant::now();
        let safepoint = client.current_timestamp().await?;
        let res = client
            .cleanup_locks(
                range.clone(),
                &safepoint,
                ResolveLocksOptions {
                    async_commit_only: false,
                    ..Default::default()
                },
            )
            .await?;
        assert!(
            cleanup_started.elapsed() < Duration::from_secs(2),
            "cleanup_locks waited on live TTL instead of resolving immediately: {:?}",
            cleanup_started.elapsed()
        );
        assert!(
            res.resolved_locks >= 4,
            "expected >= 4 resolved locks across split regions, got {}",
            res.resolved_locks
        );
        wait_for_no_locks(&client, range).await?;

        let read_ts = client.current_timestamp().await?;
        let mut snap = client.snapshot(read_ts, TransactionOptions::new_optimistic());
        // 2PC transaction rolled back.
        assert_eq!(snap.get(k_2pc_lo).await?, None);
        assert_eq!(snap.get(k_2pc_hi).await?, None);
        // Async-commit transaction recovered and committed across both regions.
        assert_eq!(snap.get(k_ac_lo.clone()).await?, Some(b"ac_lo".to_vec()));
        assert_eq!(snap.get(k_ac_hi.clone()).await?, Some(b"ac_hi".to_vec()));

        delete_keys(&client, &[k_ac_lo, k_ac_hi]).await?;
    }

    Ok(())
}

// ============================================================================
// Suite 7: One-Phase Commit (`client-go/integration_tests/1pc_test.go`)
// ============================================================================

// go: client-go integration_tests.Test1PC L2
// go: client-go integration_tests.Test1PCIsolation L2
// go: client-go integration_tests.Test1PCDisallowMultiRegion L2
// go: client-go integration_tests.Test1PCLinearizability L2
//
// Exercises single-region 1PC commits (verified to bypass `commit_secondary`), MVCC
// overwrite visibility at `commit_ts` vs `commit_ts - 1`, 1PC Snapshot Isolation,
// linearizability (`t2` committing before `t1` gets a smaller `commit_ts`), and transparent
// fallback from 1PC to 2PC across a live PD region split.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_one_pc_basic_isolation_and_multi_region_fallback() -> Result<()> {
    init().await?;
    let _scenario = FailScenario::setup();
    let client = new_client().await?;
    let run_id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let prefix = format!("cg_1pc_{run_id}");
    defer!({
        fail::remove("before-commit-secondary");
    });

    // 1. Single-region 1PC multi-key commit + MVCC overwrite (`Test1PC`).
    //    Enable `before-commit-secondary = return(0)` to prove true 1PC does not invoke
    //    `commit_secondary` and leaves 0 locks immediately upon return.
    let k1 = format!("{prefix}_a_k1").into_bytes();
    let k2 = format!("{prefix}_a_k2").into_bytes();
    let k3 = format!("{prefix}_a_k3").into_bytes();
    // Ensure k1..k3 live in one region (no split between them).
    let r_k1 = ctl::find_region_for_txn_key(&k1).await?;
    let r_k3 = ctl::find_region_for_txn_key(&k3).await?;
    assert_eq!(
        r_k1.id, r_k3.id,
        "single-region 1PC keys must share one region"
    );

    fail::cfg("before-commit-secondary", "return(0)").unwrap();
    let mut txn = client
        .begin_with_options(TransactionOptions::new_optimistic().try_one_pc())
        .await?;
    let start_ts = txn.start_timestamp().version();
    txn.put(k1.clone(), b"v1".to_vec()).await?;
    txn.put(k2.clone(), b"v2".to_vec()).await?;
    txn.put(k3.clone(), b"v3".to_vec()).await?;
    let commit_ts = txn
        .commit()
        .await?
        .expect("1PC commit must return commit_ts");
    assert!(commit_ts.version() > start_ts);

    // True 1PC leaves 0 locks immediately even while `before-commit-secondary = return(0)`.
    let ts_now = client.current_timestamp().await?;
    assert!(
        client
            .scan_locks(&ts_now, k1.clone()..=k3.clone(), 64)
            .await?
            .is_empty(),
        "single-region 1PC must not leave uncommitted secondary locks"
    );
    fail::remove("before-commit-secondary");

    // Atomic visibility at `commit_ts` vs absence at `commit_ts - 1`.
    let mut snap_at = client.snapshot(commit_ts.clone(), TransactionOptions::new_optimistic());
    assert_eq!(snap_at.get(k1.clone()).await?, Some(b"v1".to_vec()));
    assert_eq!(snap_at.get(k2.clone()).await?, Some(b"v2".to_vec()));
    assert_eq!(snap_at.get(k3.clone()).await?, Some(b"v3".to_vec()));

    let mut snap_before = client.snapshot(
        Timestamp::from_version(commit_ts.version() - 1),
        TransactionOptions::new_optimistic(),
    );
    assert_eq!(snap_before.get(k1.clone()).await?, None);
    assert_eq!(snap_before.get(k2.clone()).await?, None);
    assert_eq!(snap_before.get(k3.clone()).await?, None);

    // Overwrite `k3` via 1PC and verify both old and new MVCC versions.
    let mut ov = client
        .begin_with_options(TransactionOptions::new_optimistic().try_one_pc())
        .await?;
    ov.put(k3.clone(), b"v3_new".to_vec()).await?;
    let ov_ts = ov
        .commit()
        .await?
        .expect("1PC overwrite must return commit_ts");
    assert!(ov_ts.version() > commit_ts.version());
    assert_eq!(
        client
            .snapshot(ov_ts.clone(), TransactionOptions::new_optimistic())
            .get(k3.clone())
            .await?,
        Some(b"v3_new".to_vec())
    );
    assert_eq!(
        client
            .snapshot(
                Timestamp::from_version(ov_ts.version() - 1),
                TransactionOptions::new_optimistic()
            )
            .get(k3.clone())
            .await?,
        Some(b"v3".to_vec())
    );

    // 2. 1PC Snapshot Isolation (`Test1PCIsolation`).
    let k_iso = format!("{prefix}_b_iso").into_bytes();
    let mut seed = client
        .begin_with_options(TransactionOptions::new_optimistic().try_one_pc())
        .await?;
    seed.put(k_iso.clone(), b"iso_v1".to_vec()).await?;
    seed.commit().await?;

    let mut t_write = client
        .begin_with_options(TransactionOptions::new_optimistic().try_one_pc())
        .await?;
    t_write.put(k_iso.clone(), b"iso_v2".to_vec()).await?;
    for _ in 0..10 {
        let _ = client.current_timestamp().await?;
    }
    let mut t_read = client
        .begin_with_options(TransactionOptions::new_optimistic().try_one_pc())
        .await?;
    assert_eq!(t_read.get(k_iso.clone()).await?, Some(b"iso_v1".to_vec()));

    let write_cts = t_write
        .commit()
        .await?
        .expect("1PC write commit must return commit_ts");
    // `t_read` started before `t_write` committed and must keep seeing `iso_v1`.
    assert_eq!(t_read.get(k_iso.clone()).await?, Some(b"iso_v1".to_vec()));
    t_read.rollback().await?;
    assert_eq!(
        client
            .snapshot(write_cts.clone(), TransactionOptions::new_optimistic())
            .get(k_iso.clone())
            .await?,
        Some(b"iso_v2".to_vec())
    );
    assert_eq!(
        client
            .snapshot(
                Timestamp::from_version(write_cts.version() - 1),
                TransactionOptions::new_optimistic()
            )
            .get(k_iso.clone())
            .await?,
        Some(b"iso_v1".to_vec())
    );

    // 3. 1PC Linearizability (`Test1PCLinearizability`): `t2` commits before `t1` -> `cts2 < cts1`.
    let k_lin1 = format!("{prefix}_c_lin1").into_bytes();
    let k_lin2 = format!("{prefix}_c_lin2").into_bytes();
    let mut t1 = client
        .begin_with_options(TransactionOptions::new_optimistic().try_one_pc())
        .await?;
    let mut t2 = client
        .begin_with_options(TransactionOptions::new_optimistic().try_one_pc())
        .await?;
    t1.put(k_lin1.clone(), b"l1".to_vec()).await?;
    t2.put(k_lin2.clone(), b"l2".to_vec()).await?;
    let cts2 = t2.commit().await?.unwrap().version();
    let cts1 = t1.commit().await?.unwrap().version();
    assert!(
        cts2 < cts1,
        "expected t2 commit_ts ({cts2}) < t1 commit_ts ({cts1})"
    );

    // 4. Multi-region 1PC fallback (`Test1PCDisallowMultiRegion`):
    //    Split live between `k_mr_lo` and `k_mr_hi`; `try_one_pc()` must disable 1PC on both
    //    shards and commit cleanly via 2PC.
    let k_mr_lo = format!("{prefix}_d_mr_a").into_bytes();
    let split_mid = format!("{prefix}_d_mr_m").into_bytes();
    let k_mr_hi = format!("{prefix}_d_mr_z").into_bytes();
    let reg_before = ctl::find_region_for_txn_key(&split_mid).await?;
    let reg_after = ctl::split_region_at_txn_key(&split_mid).await?;
    assert!(reg_after.id != reg_before.id || reg_after.version > reg_before.version);
    assert_ne!(
        ctl::find_region_for_txn_key(&k_mr_lo).await?.id,
        ctl::find_region_for_txn_key(&k_mr_hi).await?.id
    );

    let mut mr = client
        .begin_with_options(TransactionOptions::new_optimistic().try_one_pc())
        .await?;
    let mr_start = mr.start_timestamp().version();
    mr.put(k_mr_lo.clone(), b"mr_lo".to_vec()).await?;
    mr.put(k_mr_hi.clone(), b"mr_hi".to_vec()).await?;
    let mr_cts = mr
        .commit()
        .await?
        .expect("multi-region 1PC fallback must commit");
    assert!(mr_cts.version() > mr_start);
    wait_for_no_locks(&client, k_mr_lo.clone()..=k_mr_hi.clone()).await?;

    let mut mr_snap = client.snapshot(mr_cts.clone(), TransactionOptions::new_optimistic());
    assert_eq!(mr_snap.get(k_mr_lo.clone()).await?, Some(b"mr_lo".to_vec()));
    assert_eq!(mr_snap.get(k_mr_hi.clone()).await?, Some(b"mr_hi".to_vec()));
    let mut mr_before = client.snapshot(
        Timestamp::from_version(mr_cts.version() - 1),
        TransactionOptions::new_optimistic(),
    );
    assert_eq!(mr_before.get(k_mr_lo.clone()).await?, None);
    assert_eq!(mr_before.get(k_mr_hi.clone()).await?, None);

    delete_keys(
        &client,
        &[k1, k2, k3, k_iso, k_lin1, k_lin2, k_mr_lo, k_mr_hi],
    )
    .await?;
    Ok(())
}

// ============================================================================
// Suite 8: Async Commit (`client-go/integration_tests/async_commit_test.go`)
// ============================================================================

// go: client-go integration_tests.TestRepeatableRead L2
// go: client-go integration_tests.TestAsyncCommitLinearizability L2
// go: client-go integration_tests.TestPessimisticTxnResolveAsyncCommitLock L2
//
// Verifies repeatable read under async commit (both optimistic and pessimistic), async-commit
// linearizability (`t2` committing before `t1` gets smaller `commit_ts`), and a pessimistic
// transaction resolving an expired multi-region async-commit lock via `get_for_update`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_async_commit_repeatable_read_and_multi_region() -> Result<()> {
    init().await?;
    let _scenario = FailScenario::setup();
    let client = new_client().await?;
    let run_id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let prefix = format!("cg_ac_{run_id}");
    defer!({
        fail::remove("after-prewrite");
    });

    // 1. Repeatable read for both optimistic and pessimistic async-commit transactions.
    for is_pessimistic in [false, true] {
        let k = format!("{prefix}_rr_{is_pessimistic}").into_bytes();
        let mut seed = client
            .begin_with_options(TransactionOptions::new_optimistic().use_async_commit())
            .await?;
        seed.put(k.clone(), b"v1".to_vec()).await?;
        seed.commit().await?;
        wait_for_no_locks(&client, k.clone()..=k.clone()).await?;

        let opts1 = if is_pessimistic {
            TransactionOptions::new_pessimistic().use_async_commit()
        } else {
            TransactionOptions::new_optimistic().use_async_commit()
        };
        let mut txn1 = client.begin_with_options(opts1).await?;
        assert_eq!(txn1.get(k.clone()).await?, Some(b"v1".to_vec()));
        txn1.put(k.clone(), b"v2".to_vec()).await?;

        for _ in 0..20 {
            let _ = client.current_timestamp().await?;
        }
        let mut txn2 = client
            .begin_with_options(TransactionOptions::new_optimistic().use_async_commit())
            .await?;
        assert_eq!(txn2.get(k.clone()).await?, Some(b"v1".to_vec()));

        let cts1 = txn1
            .commit()
            .await?
            .expect("async commit must return commit_ts");
        assert!(cts1.version() > txn1.start_timestamp().version());
        wait_for_no_locks(&client, k.clone()..=k.clone()).await?;

        // `txn2` must keep seeing `v1` (repeatable read).
        assert_eq!(txn2.get(k.clone()).await?, Some(b"v1".to_vec()));
        txn2.rollback().await?;

        // A fresh transaction observes `v2`.
        let mut txn3 = client
            .begin_with_options(TransactionOptions::new_optimistic().use_async_commit())
            .await?;
        assert_eq!(txn3.get(k.clone()).await?, Some(b"v2".to_vec()));
        txn3.rollback().await?;
        delete_keys(&client, &[k]).await?;
    }

    // 2. Async-commit linearizability (`TestAsyncCommitLinearizability`).
    {
        let ka = format!("{prefix}_lin_a").into_bytes();
        let kb = format!("{prefix}_lin_b").into_bytes();
        let mut t1 = client
            .begin_with_options(TransactionOptions::new_optimistic().use_async_commit())
            .await?;
        let mut t2 = client
            .begin_with_options(TransactionOptions::new_optimistic().use_async_commit())
            .await?;
        t1.put(ka.clone(), b"a1".to_vec()).await?;
        t2.put(kb.clone(), b"b1".to_vec()).await?;
        let cts2 = t2.commit().await?.unwrap().version();
        let cts1 = t1.commit().await?.unwrap().version();
        assert!(
            cts2 < cts1,
            "async commit linearizability violated: t2 ({cts2}) >= t1 ({cts1})"
        );
        wait_for_no_locks(&client, ka.clone()..=kb.clone()).await?;
        delete_keys(&client, &[ka, kb]).await?;
    }

    // 3. Pessimistic transaction resolves an expired multi-region async-commit lock
    //    (`TestPessimisticTxnResolveAsyncCommitLock`).
    {
        let k_pri = format!("{prefix}_pess_a_pri").into_bytes();
        let split_mid = format!("{prefix}_pess_m_split").into_bytes();
        let k_sec = format!("{prefix}_pess_z_sec").into_bytes();

        let reg_before = ctl::find_region_for_txn_key(&split_mid).await?;
        let reg_after = ctl::split_region_at_txn_key(&split_mid).await?;
        assert!(reg_after.id != reg_before.id || reg_after.version > reg_before.version);
        assert_ne!(
            ctl::find_region_for_txn_key(&k_pri).await?.id,
            ctl::find_region_for_txn_key(&k_sec).await?.id
        );

        fail::cfg("after-prewrite", "return").unwrap();
        let mut ac = client
            .begin_with_options(
                TransactionOptions::new_optimistic()
                    .use_async_commit()
                    .heartbeat_option(HeartbeatOption::NoHeartbeat)
                    .drop_check(CheckLevel::None),
            )
            .await?;
        ac.put(k_pri.clone(), b"ac_pri_val".to_vec()).await?;
        ac.put(k_sec.clone(), b"ac_sec_val".to_vec()).await?;
        assert!(ac.commit().await.is_err());
        fail::remove("after-prewrite");

        let ts_locked = client.current_timestamp().await?;
        assert_eq!(
            client
                .scan_locks(&ts_locked, k_pri.clone()..=k_sec.clone(), 16)
                .await?
                .len(),
            2
        );

        // Wait past 3 s prewrite TTL; pessimistic `get_for_update` on `k_sec` must recover
        // and commit the async-commit txn and return `ac_sec_val`.
        tokio::time::sleep(Duration::from_secs(4)).await;

        let mut ptxn = client.begin_pessimistic().await?;
        assert_eq!(
            ptxn.get_for_update(k_sec.clone()).await?,
            Some(b"ac_sec_val".to_vec())
        );
        ptxn.put(k_sec.clone(), b"pess_updated".to_vec()).await?;
        ptxn.commit().await?;

        wait_for_no_locks(&client, k_pri.clone()..=k_sec.clone()).await?;
        let read_ts = client.current_timestamp().await?;
        let mut snap = client.snapshot(read_ts, TransactionOptions::new_optimistic());
        assert_eq!(snap.get(k_pri.clone()).await?, Some(b"ac_pri_val".to_vec()));
        assert_eq!(
            snap.get(k_sec.clone()).await?,
            Some(b"pess_updated".to_vec())
        );
        delete_keys(&client, &[k_pri, k_sec]).await?;
    }

    Ok(())
}

// ============================================================================
// Suite 9: 2PC & Pessimistic Transactions (`client-go/integration_tests/2pc_test.go`)
// ============================================================================

// go: client-go integration_tests.TestCommitRollback L2
// go: client-go integration_tests.TestPrewriteRollback L2
// go: client-go integration_tests.TestDeleteAllYourWrites L2
// go: client-go integration_tests.TestCommitMultipleRegions L2
//
// Exercises commit vs rollback semantics (including post-commit operation rejection),
// delete-all-your-writes across split regions (optimistic & pessimistic), and atomic
// multi-region 2PC commits spanning 3+ live-split regions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_two_pc_commit_rollback_delete_your_writes_and_multi_region() -> Result<()> {
    init().await?;
    let client = new_client().await?;
    let run_id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let prefix = format!("cg_2pc_{run_id}");

    // 1. Commit / Rollback + OperationAfterCommitError (`TestCommitRollback`).
    {
        let k_rb = format!("{prefix}_rb").into_bytes();
        let k_cm = format!("{prefix}_cm").into_bytes();

        let mut t_rb = client.begin_optimistic().await?;
        t_rb.put(k_rb.clone(), b"rolled_back".to_vec()).await?;
        t_rb.rollback().await?;

        let mut t_cm = client.begin_optimistic().await?;
        t_cm.put(k_cm.clone(), b"committed".to_vec()).await?;
        let cts = t_cm.commit().await?.expect("commit must return commit_ts");
        assert!(cts.version() > t_cm.start_timestamp().version());
        // Mutating or committing again after commit must fail with `OperationAfterCommitError`.
        assert!(matches!(
            t_cm.put(k_cm.clone(), b"late".to_vec()).await,
            Err(Error::OperationAfterCommitError)
        ));
        assert!(matches!(
            t_cm.commit().await,
            Err(Error::OperationAfterCommitError)
        ));

        let ts = client.current_timestamp().await?;
        let mut snap = client.snapshot(ts, TransactionOptions::new_optimistic());
        assert_eq!(snap.get(k_rb).await?, None);
        assert_eq!(snap.get(k_cm.clone()).await?, Some(b"committed".to_vec()));
        delete_keys(&client, &[k_cm]).await?;
    }

    // 2. Multi-region splits for DeleteAllYourWrites + CommitMultipleRegions.
    let keys: Vec<Vec<u8>> = (0..32)
        .map(|i| format!("{prefix}_mr_{i:04}").into_bytes())
        .collect();
    let split_1 = [keys[10].as_slice(), b"_mid"].concat();
    let split_2 = [keys[21].as_slice(), b"_mid"].concat();
    ctl::split_region_at_txn_key(&split_1).await?;
    ctl::split_region_at_txn_key(&split_2).await?;
    let r0 = ctl::find_region_for_txn_key(&keys[0]).await?.id;
    let r1 = ctl::find_region_for_txn_key(&keys[15]).await?.id;
    let r2 = ctl::find_region_for_txn_key(&keys[31]).await?.id;
    assert!(
        r0 != r1 && r1 != r2 && r0 != r2,
        "expected 3 distinct regions, got {r0}, {r1}, {r2}"
    );

    // 3. Delete-all-your-writes across 3 regions for both optimistic & pessimistic txns.
    for is_pessimistic in [false, true] {
        let mut txn = if is_pessimistic {
            client.begin_pessimistic().await?
        } else {
            client.begin_optimistic().await?
        };
        for &idx in &[0usize, 15, 31] {
            txn.put(keys[idx].clone(), b"ephemeral".to_vec()).await?;
            txn.delete(keys[idx].clone()).await?;
        }
        txn.commit().await?;
        wait_for_no_locks(&client, keys[0].clone()..=keys[31].clone()).await?;

        let ts = client.current_timestamp().await?;
        let mut snap = client.snapshot(ts, TransactionOptions::new_optimistic());
        for &idx in &[0usize, 15, 31] {
            assert_eq!(snap.get(keys[idx].clone()).await?, None);
        }
    }

    // 4. Multi-region atomic 2PC commit across all 32 keys (optimistic then pessimistic).
    for (round, is_pessimistic) in [false, true].into_iter().enumerate() {
        let mut txn = if is_pessimistic {
            client.begin_pessimistic().await?
        } else {
            client.begin_optimistic().await?
        };
        for (i, k) in keys.iter().enumerate() {
            txn.put(k.clone(), format!("r{round}_v{i:04}").into_bytes())
                .await?;
        }
        let cts = txn
            .commit()
            .await?
            .expect("multi-region 2PC must return commit_ts");
        wait_for_no_locks(&client, keys[0].clone()..=keys[31].clone()).await?;

        let mut snap_at = client.snapshot(cts.clone(), TransactionOptions::new_optimistic());
        let bg_at: HashMap<Key, Value> = snap_at
            .batch_get(keys.clone())
            .await?
            .map(|p| (p.0, p.1))
            .collect();
        assert_eq!(bg_at.len(), keys.len());
        for (i, k) in keys.iter().enumerate() {
            assert_eq!(
                bg_at.get(&Key::from(k.clone())),
                Some(&format!("r{round}_v{i:04}").into_bytes())
            );
        }

        let mut snap_before = client.snapshot(
            Timestamp::from_version(cts.version() - 1),
            TransactionOptions::new_optimistic(),
        );
        let bg_before: HashMap<Key, Value> = snap_before
            .batch_get(keys.clone())
            .await?
            .map(|p| (p.0, p.1))
            .collect();
        if round == 0 {
            assert!(bg_before.is_empty());
        } else {
            assert_eq!(bg_before.len(), keys.len());
            for (i, k) in keys.iter().enumerate() {
                assert_eq!(
                    bg_before.get(&Key::from(k.clone())),
                    Some(&format!("r0_v{i:04}").into_bytes())
                );
            }
        }
    }

    delete_keys(&client, &keys).await?;
    Ok(())
}

// go: client-go integration_tests.TestPessimisticLockReturnValues L2
// go: client-go integration_tests.TestPessimisticPrewriteRequest L2
// go: client-go integration_tests.TestPessimisticLockPrimary L3
//
// Exercises pessimistic `get_for_update` / `batch_get_for_update` advancing `for_update_ts`
// to read newer committed values, cross-region pessimistic lock contention & recovery after
// the holder commits, and mixed locked-only + mutated keys commit/rollback with zero residual
// locks verified via both `scan_locks` and `mvcc_get_by_key`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_pessimistic_lock_values_primary_conflict_and_rollback() -> Result<()> {
    init().await?;
    let client = new_client().await?;
    let run_id = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let prefix = format!("cg_pess_{run_id}");
    let region_backoff = || Backoff::no_jitter_backoff(2, 500, 10);

    let k1 = format!("{prefix}_a_k1").into_bytes();
    let split_mid = format!("{prefix}_m_split").into_bytes();
    let k2 = format!("{prefix}_y_k2").into_bytes();
    let k_missing = format!("{prefix}_z_missing").into_bytes();

    ctl::split_region_at_txn_key(&split_mid).await?;
    assert_ne!(
        ctl::find_region_for_txn_key(&k1).await?.id,
        ctl::find_region_for_txn_key(&k2).await?.id
    );

    // Seed k1 and k2.
    let mut seed = client.begin_optimistic().await?;
    seed.put(k1.clone(), b"v1_init".to_vec()).await?;
    seed.put(k2.clone(), b"v2_init".to_vec()).await?;
    seed.commit().await?;
    wait_for_no_locks(&client, k1.clone()..=k2.clone()).await?;

    // 1. Pessimistic `get_for_update` & `batch_get_for_update` advance `for_update_ts` to read
    //    values committed AFTER `ptxn.start_timestamp()` (`TestPessimisticLockReturnValues`).
    let mut ptxn = client.begin_pessimistic().await?;
    let mut concurrent = client.begin_optimistic().await?;
    concurrent
        .put(k1.clone(), b"v1_after_start".to_vec())
        .await?;
    concurrent
        .put(k2.clone(), b"v2_after_start".to_vec())
        .await?;
    concurrent.commit().await?;
    wait_for_no_locks(&client, k1.clone()..=k2.clone()).await?;

    // Snapshot `get` at `ptxn.start_timestamp()` sees the old value, while `get_for_update`
    // and `batch_get_for_update` lock at latest `for_update_ts` and return the new values.
    assert_eq!(ptxn.get(k1.clone()).await?, Some(b"v1_init".to_vec()));
    assert_eq!(
        ptxn.get_for_update(k1.clone()).await?,
        Some(b"v1_after_start".to_vec())
    );
    let bg_fu: HashMap<Key, Value> = ptxn
        .batch_get_for_update(vec![k1.clone(), k2.clone(), k_missing.clone()])
        .await?
        .into_iter()
        .map(|p| (p.0, p.1))
        .collect();
    assert_eq!(bg_fu.len(), 2);
    assert_eq!(
        bg_fu.get(&Key::from(k1.clone())),
        Some(&b"v1_after_start".to_vec())
    );
    assert_eq!(
        bg_fu.get(&Key::from(k2.clone())),
        Some(&b"v2_after_start".to_vec())
    );
    assert!(!bg_fu.contains_key(&Key::from(k_missing.clone())));
    ptxn.rollback().await?;
    wait_for_no_locks(&client, k1.clone()..=k_missing.clone()).await?;

    // 2. Cross-region pessimistic contention: `holder` locks `k1` (region 1), `contender`
    //    with `no_resolve_locks` fails immediately on `k1`, `holder` updates `k1` + locks `k2`
    //    (locked-only, untouched) and commits; then `contender` retries and observes `holder`'s
    //    new value (`TestPessimisticLockPrimary` / `TestPessimisticPrewriteRequest`).
    let mut holder = client.begin_pessimistic().await?;
    holder.lock_keys(vec![k1.clone()]).await?;

    let mut contender = client
        .begin_with_options(
            TransactionOptions::new_pessimistic()
                .no_resolve_locks()
                .drop_check(CheckLevel::None),
        )
        .await?;
    assert!(
        contender.lock_keys(vec![k1.clone()]).await.is_err(),
        "contender must fail while holder holds pessimistic lock on k1"
    );

    // Holder mutates `k1` and acquires a lock-only pessimistic lock on `k2` (different region).
    holder.lock_keys(vec![k2.clone()]).await?;
    holder.put(k1.clone(), b"v1_by_holder".to_vec()).await?;
    holder.commit().await?;
    wait_for_no_locks(&client, k1.clone()..=k2.clone()).await?;

    // Verify `mvcc_get_by_key` reports zero remaining locks on both mutated `k1` and lock-only `k2`.
    for k in [&k1, &k2] {
        let mvcc = client.mvcc_get_by_key(k.clone(), region_backoff()).await?;
        assert!(
            mvcc.info.as_ref().and_then(|i| i.lock.as_ref()).is_none(),
            "expected no residual pessimistic lock on {:?}",
            k
        );
    }

    // Contender now acquires `k1` and sees `v1_by_holder`.
    assert_eq!(
        contender.get_for_update(k1.clone()).await?,
        Some(b"v1_by_holder".to_vec())
    );
    contender.rollback().await?;
    wait_for_no_locks(&client, k1.clone()..=k2.clone()).await?;

    delete_keys(&client, &[k1, k2]).await?;
    Ok(())
}

// ===========================================================================
// Suite 10: Async Commit Failpoints & Prewrite Parity
//           (client-go/integration_tests/async_commit_fail_test.go, prewrite_test.go)
// ===========================================================================

// go: client-go integration_tests.TestPointGetWithAsyncCommit L2
// go: client-go integration_tests.TestSecondaryListInPrimaryLock L2
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_async_commit_point_get_and_secondary_list_in_primary_lock() -> Result<()> {
    init().await?;
    let _scenario = FailScenario::setup();
    defer! {{
        fail::remove("before-commit-secondary");
    }}
    let client = new_client().await?;

    // Part A: `TestPointGetWithAsyncCommit` (`async_commit_fail_test.go:136-161`).
    // 1. Seed keys `a` and `b` across two live-split regions.
    let ka = b"cg_acfail_a".to_vec();
    let kb = b"cg_acfail_z".to_vec();
    let split_mid = b"cg_acfail_m".to_vec();
    let mut seed = client.begin_optimistic().await?;
    seed.put(ka.clone(), b"a0".to_vec()).await?;
    seed.put(kb.clone(), b"b0".to_vec()).await?;
    seed.commit().await?;
    wait_for_no_locks(&client, ka.clone()..=kb.clone()).await?;
    ctl::split_region_at_txn_key(&split_mid).await?;

    // 2. Commit an async-commit txn with `before-commit-secondary` short-circuited so the
    //    async-commit locks remain in TiKV (`asyncCommitDoNothing`).
    let mut txn = client
        .begin_with_options(
            TransactionOptions::new_optimistic()
                .use_async_commit()
                .drop_check(CheckLevel::Warn),
        )
        .await?;
    txn.put(ka.clone(), b"v1".to_vec()).await?;
    txn.put(kb.clone(), b"v2".to_vec()).await?;

    // Before commit, MaxTS point gets still see old values.
    let mut max_snap_before = client.snapshot(
        Timestamp::from_version(u64::MAX),
        TransactionOptions::new_optimistic(),
    );
    assert_eq!(max_snap_before.get(ka.clone()).await?, Some(b"a0".to_vec()));
    assert_eq!(max_snap_before.get(kb.clone()).await?, Some(b"b0".to_vec()));

    fail::cfg("before-commit-secondary", "return(0)").unwrap();
    let ac_commit_ts = txn
        .commit()
        .await?
        .expect("async commit must return commit_ts");
    assert!(ac_commit_ts.version() > 0);
    // MaxTS point get MUST NOT ignore async-commit locks: with Go's 20 s read budget
    // (`getMaxBackoff`), it waits out the 3 s async-commit TTL, recovers the async-commit
    // transaction from secondaries, and returns the committed values `v1` and `v2`.
    let mut max_snap_after = client.snapshot(
        Timestamp::from_version(u64::MAX),
        TransactionOptions::new_optimistic().retry_options(tikv_client::RetryOptions::new(
            Backoff::time_budget(20_000),
            Backoff::time_budget(20_000),
        )),
    );
    assert_eq!(max_snap_after.get(ka.clone()).await?, Some(b"v1".to_vec()));
    assert_eq!(max_snap_after.get(kb.clone()).await?, Some(b"v2".to_vec()));
    fail::remove("before-commit-secondary");
    wait_for_no_locks(&client, ka.clone()..=kb.clone()).await?;

    // MaxTS point get must not have pushed `max_ts` to `u64::MAX`: a normal transaction can
    // still read `v1`/`v2` and commit a fresh async-commit write.
    let mut check_txn = client
        .begin_with_options(
            TransactionOptions::new_optimistic()
                .use_async_commit()
                .drop_check(CheckLevel::Warn),
        )
        .await?;
    assert_eq!(check_txn.get(ka.clone()).await?, Some(b"v1".to_vec()));
    assert_eq!(check_txn.get(kb.clone()).await?, Some(b"v2".to_vec()));
    check_txn.put(ka.clone(), b"v1_next".to_vec()).await?;
    let next_ts = check_txn
        .commit()
        .await?
        .expect("subsequent async commit must succeed");
    assert!(next_ts.version() > ac_commit_ts.version());
    wait_for_no_locks(&client, ka.clone()..=kb.clone()).await?;
    delete_keys(&client, &[ka, kb]).await?;

    // Part B: `TestSecondaryListInPrimaryLock` (`async_commit_fail_test.go:163-248`).
    // Split across 4 regions (`h`, `o`, `u`) and verify via `scan_locks` that for every key set
    // (1, 2, 3, and 5 keys spanning multiple regions):
    // - The primary lock stores the exact set of secondary keys and `use_async_commit = true`.
    // - Every secondary lock has an EMPTY `secondaries` list (`apply_shard` parity).
    let range_lo = b"cg_acsec_a".to_vec();
    let range_hi = b"cg_acsec_z".to_vec();
    for mid in [b"cg_acsec_h", b"cg_acsec_o", b"cg_acsec_u"] {
        ctl::split_region_at_txn_key(mid).await?;
    }

    let cases: &[&[&[u8]]] = &[
        &[b"cg_acsec_a"],
        &[b"cg_acsec_a", b"cg_acsec_b"],
        &[b"cg_acsec_a", b"cg_acsec_b", b"cg_acsec_d"],
        &[
            b"cg_acsec_a",
            b"cg_acsec_b",
            b"cg_acsec_h",
            b"cg_acsec_i",
            b"cg_acsec_u",
        ],
        &[
            b"cg_acsec_i",
            b"cg_acsec_a",
            b"cg_acsec_z",
            b"cg_acsec_u",
            b"cg_acsec_b",
        ],
    ];

    // Keep `before-commit-secondary` active across the entire loop so detached `commit_secondary`
    // tasks spawned by `txn.commit()` can never slip through before `scan_locks` runs.
    fail::cfg("before-commit-secondary", "return(0)").unwrap();
    for (case_idx, keys) in cases.iter().enumerate() {
        let mut txn = client
            .begin_with_options(
                TransactionOptions::new_optimistic()
                    .use_async_commit()
                    .heartbeat_option(HeartbeatOption::NoHeartbeat)
                    .drop_check(CheckLevel::Warn),
            )
            .await?;
        for (i, k) in keys.iter().enumerate() {
            txn.put(k.to_vec(), format!("c{case_idx}_v{i}").into_bytes())
                .await?;
        }
        txn.commit()
            .await?
            .expect("async commit must return commit_ts");

        let scan_ts = client.current_timestamp().await?;
        let locks = client
            .scan_locks(&scan_ts, range_lo.clone()..=range_hi.clone(), 64)
            .await?;
        assert_eq!(
            locks.len(),
            keys.len(),
            "case {case_idx}: expected {} live async-commit locks",
            keys.len()
        );

        let primary_key = locks[0].primary_lock.clone();
        let mut expected_secondaries: Vec<Vec<u8>> = keys
            .iter()
            .map(|k| k.to_vec())
            .filter(|k| k != &primary_key)
            .collect();
        expected_secondaries.sort();

        let mut saw_primary = false;
        for lock in &locks {
            assert!(
                lock.use_async_commit,
                "case {case_idx}: lock on {:?} must have use_async_commit=true",
                lock.key
            );
            assert_eq!(lock.primary_lock, primary_key);
            if lock.key == primary_key {
                saw_primary = true;
                let mut got_secondaries = lock.secondaries.clone();
                got_secondaries.sort();
                assert_eq!(
                    got_secondaries, expected_secondaries,
                    "case {case_idx}: primary lock secondaries mismatch"
                );
            } else {
                assert!(
                    lock.secondaries.is_empty(),
                    "case {case_idx}: secondary lock on {:?} must have empty secondaries, got {:?}",
                    lock.key,
                    lock.secondaries
                );
            }
        }
        assert!(saw_primary, "case {case_idx}: primary lock not found");

        // Clean up (recover & commit) all locks for this case before the next case.
        client
            .cleanup_locks(
                range_lo.clone()..=range_hi.clone(),
                &scan_ts,
                ResolveLocksOptions::default(),
            )
            .await?;
        wait_for_no_locks(&client, range_lo.clone()..=range_hi.clone()).await?;
    }
    fail::remove("before-commit-secondary");

    let all_keys: Vec<Vec<u8>> = vec![
        b"cg_acsec_a".to_vec(),
        b"cg_acsec_b".to_vec(),
        b"cg_acsec_d".to_vec(),
        b"cg_acsec_h".to_vec(),
        b"cg_acsec_i".to_vec(),
        b"cg_acsec_u".to_vec(),
        b"cg_acsec_z".to_vec(),
    ];
    delete_keys(&client, &all_keys).await?;
    Ok(())
}

// go: client-go integration_tests.TestSetMinCommitTSInAsyncCommit L2
// go: client-go integration_tests.TestAsyncCommitPrewriteCancelled L2
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_async_commit_prewrite_failure_and_plain_2pc_min_commit_ts() -> Result<()> {
    init().await?;
    let _scenario = FailScenario::setup();
    defer! {{
        fail::remove("after-prewrite");
    }}
    let client = new_client().await?;

    // Part A (`dulao5/client-rust#58`, `prewrite.go:121-125`):
    // Plain 2PC optimistic and pessimistic prewrites set `min_commit_ts == max(start_ts, for_update_ts) + 1`.
    let k_opt = b"cg_mincts_opt".to_vec();
    let k_pess = b"cg_mincts_pess".to_vec();

    // 1. Plain 2PC optimistic: `min_commit_ts == start_ts + 1`.
    fail::cfg("after-prewrite", "return").unwrap();
    let mut opt_txn = client
        .begin_with_options(
            TransactionOptions::new_optimistic()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(CheckLevel::None),
        )
        .await?;
    opt_txn.put(k_opt.clone(), b"opt_v".to_vec()).await?;
    assert!(opt_txn.commit().await.is_err());
    fail::remove("after-prewrite");

    let scan_ts = client.current_timestamp().await?;
    let opt_locks = client
        .scan_locks(&scan_ts, k_opt.clone()..=k_opt.clone(), 16)
        .await?;
    assert_eq!(opt_locks.len(), 1);
    let opt_start_ts = opt_locks[0].lock_version;
    assert_eq!(
        opt_locks[0].min_commit_ts,
        opt_start_ts + 1,
        "plain optimistic 2PC prewrite must set min_commit_ts = start_ts + 1"
    );
    // A snapshot reader at `opt_start_ts` must bypass the lock immediately (no TTL wait).
    let mut snap_opt = client.snapshot(
        Timestamp::from_version(opt_start_ts),
        TransactionOptions::new_optimistic(),
    );
    let read_start = Instant::now();
    assert_eq!(snap_opt.get(k_opt.clone()).await?, None);
    assert!(
        read_start.elapsed() < Duration::from_secs(1),
        "reader at start_ts must not wait on plain 2PC lock with min_commit_ts = start_ts + 1"
    );
    client
        .cleanup_locks(
            k_opt.clone()..=k_opt.clone(),
            &scan_ts,
            ResolveLocksOptions::default(),
        )
        .await?;
    wait_for_no_locks(&client, k_opt.clone()..=k_opt.clone()).await?;

    // 2. Plain 2PC pessimistic with advanced `for_update_ts`: `min_commit_ts > start_ts + 1`
    //    (specifically `for_update_ts + 1`).
    let mut pess_txn = client
        .begin_with_options(
            TransactionOptions::new_pessimistic()
                .heartbeat_option(HeartbeatOption::NoHeartbeat)
                .drop_check(CheckLevel::None),
        )
        .await?;
    // Advance PD TSO with an intermediate timestamp so `for_update_ts > pess_start_ts`.
    let mid_ts = client.current_timestamp().await?.version();
    pess_txn.put(k_pess.clone(), b"pess_v".to_vec()).await?;
    fail::cfg("after-prewrite", "return").unwrap();
    assert!(pess_txn.commit().await.is_err());
    fail::remove("after-prewrite");

    let scan_ts2 = client.current_timestamp().await?;
    let pess_locks = client
        .scan_locks(&scan_ts2, k_pess.clone()..=k_pess.clone(), 16)
        .await?;
    assert_eq!(pess_locks.len(), 1);
    assert!(mid_ts > pess_locks[0].lock_version);
    assert!(
        pess_locks[0].min_commit_ts > mid_ts,
        "plain pessimistic 2PC prewrite must set min_commit_ts = for_update_ts + 1 (> mid_ts={mid_ts}), got {}",
        pess_locks[0].min_commit_ts
    );
    // A reader at `mid_ts` (between `start_ts` and `for_update_ts`) must bypass immediately.
    let mut snap_pess = client.snapshot(
        Timestamp::from_version(mid_ts),
        TransactionOptions::new_optimistic(),
    );
    let pess_read_start = Instant::now();
    assert_eq!(snap_pess.get(k_pess.clone()).await?, None);
    assert!(
        pess_read_start.elapsed() < Duration::from_secs(1),
        "reader at mid_ts <= for_update_ts must bypass pessimistic 2PC lock immediately"
    );
    client
        .cleanup_locks(
            k_pess.clone()..=k_pess.clone(),
            &scan_ts2,
            ResolveLocksOptions::default(),
        )
        .await?;
    wait_for_no_locks(&client, k_pess.clone()..=k_pess.clone()).await?;

    // Part B (`TestAsyncCommitPrewriteCancelled`, `async_commit_fail_test.go:103-134`):
    // Multi-region async-commit prewrite hitting a newer write conflict on the second region must
    // return a deterministic `WriteConflict` (NOT `UndeterminedError`), and after rollback leave
    // zero residual locks and the conflicting commit's value intact.
    let k_left = b"cg_accancel_a".to_vec();
    let k_mid = b"cg_accancel_s".to_vec();
    let k_right = b"cg_accancel_z".to_vec();
    ctl::split_region_at_txn_key(&k_mid).await?;

    let mut ac_txn = client
        .begin_with_options(
            TransactionOptions::new_optimistic()
                .use_async_commit()
                .drop_check(CheckLevel::Warn),
        )
        .await?;
    ac_txn.put(k_left.clone(), b"left_loser".to_vec()).await?;
    ac_txn.put(k_right.clone(), b"right_loser".to_vec()).await?;

    // Concurrent transaction commits `k_right` at a newer timestamp.
    let mut winner = client.begin_optimistic().await?;
    winner
        .put(k_right.clone(), b"right_winner".to_vec())
        .await?;
    winner.commit().await?;
    wait_for_no_locks(&client, k_left.clone()..=k_right.clone()).await?;

    let err = ac_txn
        .commit()
        .await
        .expect_err("async-commit prewrite must fail with WriteConflict");
    assert!(
        !matches!(err, Error::UndeterminedError(_)),
        "write conflict on async-commit prewrite must not be UndeterminedError, got {err:?}"
    );
    assert!(
        matches!(
            &err,
            Error::KeyError(ke) if ke.conflict.is_some()
        ) || matches!(
            &err,
            Error::MultipleKeyErrors(errs) if errs.iter().any(|e| matches!(e, Error::KeyError(ke) if ke.conflict.is_some()))
        ),
        "expected WriteConflict, got {err:?}"
    );
    ac_txn.rollback().await?;
    wait_for_no_locks(&client, k_left.clone()..=k_right.clone()).await?;

    let ts = client.current_timestamp().await?;
    let mut snap = client.snapshot(ts, TransactionOptions::new_optimistic());
    assert_eq!(snap.get(k_left.clone()).await?, None);
    assert_eq!(
        snap.get(k_right.clone()).await?,
        Some(b"right_winner".to_vec())
    );
    delete_keys(&client, &[k_left, k_right]).await?;
    Ok(())
}

// ===========================================================================
// Suite 11: Multi-Region DeleteRange / UnsafeDestroyRange
//           (client-go/integration_tests/delete_range_test.go)
// ===========================================================================

// go: client-go integration_tests.TestDeleteRange L2
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_unsafe_destroy_range_multi_region() -> Result<()> {
    init().await?;
    let client = new_client().await?;

    let prefix = b"cg_delrange_";
    let key = |ch: u8, digit: u8| -> Vec<u8> {
        let mut k = prefix.to_vec();
        k.push(ch);
        k.push(digit);
        k
    };

    // Split into 4 regions at `b`, `c`, `d` (`delete_range_test.go:62`).
    for ch in [b'b', b'c', b'd'] {
        let mut split_k = prefix.to_vec();
        split_k.push(ch);
        ctl::split_region_at_txn_key(&split_k).await?;
    }

    // Seed 40 keys (`a0`..`d9`).
    let mut expected: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut seed = client.begin_optimistic().await?;
    for ch in *b"abcd" {
        for digit in b'0'..=b'9' {
            let k = key(ch, digit);
            let v = vec![ch, digit, b'_', b'v'];
            seed.put(k.clone(), v.clone()).await?;
            expected.insert(k, v);
        }
    }
    seed.commit().await?;
    let lo = {
        let mut k = prefix.to_vec();
        k.push(b'a');
        k
    };
    let hi = {
        let mut k = prefix.to_vec();
        k.push(b'z');
        k
    };
    wait_for_no_locks(&client, lo.clone()..=hi.clone()).await?;

    let check_data = |client: &TransactionClient,
                      expected: &BTreeMap<Vec<u8>, Vec<u8>>,
                      lo: Vec<u8>,
                      hi: Vec<u8>| {
        let client = client.clone();
        let expected = expected.clone();
        async move {
            let ts = client.current_timestamp().await?;
            let mut snap = client.snapshot(ts, TransactionOptions::new_optimistic());
            let pairs: BTreeMap<Vec<u8>, Vec<u8>> = snap
                .scan(lo..hi, 128)
                .await?
                .map(|p| (Vec::from(p.0), p.1))
                .collect();
            assert_eq!(pairs, expected);
            Ok::<_, Error>(())
        }
    };

    check_data(&client, &expected, lo.clone(), hi.clone()).await?;

    // Apply the same sub-range deletions as `delete_range_test.go:157-161`:
    // 1. `[b, c0)` (cross-region)
    // 2. `[d0\0, d1\0)` (single-region interior)
    // 3. `[c5, d5)` (cross-region partial)
    // 4. `[a, z)` (full 4-region range)
    let mut b_start = prefix.to_vec();
    b_start.push(b'b');
    let mut d0_null = key(b'd', b'0');
    d0_null.push(0);
    let mut d1_null = key(b'd', b'1');
    d1_null.push(0);

    let ranges = [
        (b_start, key(b'c', b'0')),
        (d0_null, d1_null),
        (key(b'c', b'5'), key(b'd', b'5')),
        (lo.clone(), hi.clone()),
    ];
    for (start, end) in ranges {
        client
            .unsafe_destroy_range(start.clone()..end.clone())
            .await?;
        expected.retain(|k, _| k < &start || k >= &end);
        check_data(&client, &expected, lo.clone(), hi.clone()).await?;
    }
    assert!(expected.is_empty());
    Ok(())
}
