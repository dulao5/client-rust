// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
//
// Cross-client wire-interop tests (`dulao5/client-rust#43` §5 bullet 4):
// runs the pinned `client-go` v2 helper (`tools/gointerop/`, commit `c3b50791b9fb`) against
// the live API V2 3-TiKV cluster to leave real Go-produced 2PC, pessimistic, and async-commit
// locks (plus 1PC commits), then verifies `client-rust` resolves/recovers them accurately —
// and tests the reverse direction (Rust crashed async-commit recovered by Go `client-go`).

#![cfg(feature = "integration-tests")]
#![allow(clippy::result_large_err)]

mod common;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;
use std::time::Duration;

use common::{ctl, init, pd_addrs, DeferContext};
use fail::FailScenario;
use serial_test::serial;
use tikv_client::proto::kvrpcpb;
use tikv_client::transaction::ResolveLocksOptions;
use tikv_client::{
    Backoff, Config, Key, Result, Timestamp, TimestampExt, TransactionClient, TransactionOptions,
};

const EXPECTED_CLIENT_GO_COMMIT: &str = "c3b50791b9fb02f3a880508867d804a37da98e01";

#[derive(Debug)]
struct GoInteropOutput {
    mode: String,
    start_ts: u64,
    commit_ts: u64,
    values: HashMap<String, Option<String>>,
    dropped: bool,
}

fn find_go_binary() -> PathBuf {
    if let Ok(explicit) = std::env::var("GO_BIN") {
        let p = PathBuf::from(explicit);
        assert!(p.is_file(), "GO_BIN={} does not exist", p.display());
        return p;
    }
    if let Ok(home) = std::env::var("HOME") {
        let sdk_go = PathBuf::from(home).join("sdk/go1.25.12/bin/go");
        if sdk_go.is_file() {
            return sdk_go;
        }
    }
    PathBuf::from("go")
}

fn local_pinned_client_go_dir(manifest_dir: &Path) -> Option<PathBuf> {
    let candidate = std::env::var("CLIENT_GO_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| manifest_dir.join("../client-go"));
    if !candidate.is_dir() {
        return None;
    }
    let out = Command::new("git")
        .args(["-C", candidate.to_str()?, "rev-parse", "HEAD"])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let rev = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    if rev == EXPECTED_CLIENT_GO_COMMIT {
        Some(candidate)
    } else {
        None
    }
}

fn gointerop_bin() -> &'static Path {
    static BIN: OnceLock<PathBuf> = OnceLock::new();
    BIN.get_or_init(|| {
        let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let gointerop_dir = manifest_dir.join("tools/gointerop");
        let go_bin = find_go_binary();
        let out_bin =
            std::env::temp_dir().join(format!("client-rust-gointerop-{}", std::process::id()));

        let mut cmd = Command::new(&go_bin);
        cmd.current_dir(&gointerop_dir)
            .env("GOWORK", "off")
            .env("GOTOOLCHAIN", "auto");

        // Keep temporary modfile dir alive until `go build` completes.
        let mut _tmp_mod_dir: Option<PathBuf> = None;
        if let Some(local_client_go) = local_pinned_client_go_dir(&manifest_dir) {
            let tmp = std::env::temp_dir()
                .join(format!("client-rust-gointerop-mod-{}", std::process::id()));
            std::fs::create_dir_all(&tmp).expect("create temp modfile dir");
            let mut go_mod = std::fs::read_to_string(gointerop_dir.join("go.mod"))
                .expect("read tools/gointerop/go.mod");
            go_mod.push_str(&format!(
                "\nreplace github.com/tikv/client-go/v2 => {}\n",
                local_client_go.display()
            ));
            let modfile = tmp.join("go.mod");
            std::fs::write(&modfile, go_mod).expect("write temp go.mod");
            std::fs::copy(gointerop_dir.join("go.sum"), tmp.join("go.sum")).expect("copy go.sum");
            cmd.args([
                "build",
                "-modfile",
                modfile.to_str().unwrap(),
                "-o",
                out_bin.to_str().unwrap(),
                ".",
            ]);
            _tmp_mod_dir = Some(tmp);
        } else {
            cmd.args(["build", "-o", out_bin.to_str().unwrap(), "."]);
        }

        let output = cmd
            .output()
            .expect("failed to invoke go build for tools/gointerop");
        if let Some(tmp) = _tmp_mod_dir {
            let _ = std::fs::remove_dir_all(tmp);
        }
        assert!(
            output.status.success(),
            "failed to build tools/gointerop (go={}):\nstdout:\n{}\nstderr:\n{}",
            go_bin.display(),
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        out_bin
    })
    .as_path()
}

fn run_gointerop(args: &[&str]) -> GoInteropOutput {
    let pd = pd_addrs().join(",");
    let output = Command::new(gointerop_bin())
        .arg("--pd")
        .arg(&pd)
        .args(args)
        .output()
        .expect("failed to execute gointerop binary");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "gointerop {:?} failed (status={}):\nstdout:\n{}\nstderr:\n{}",
        args,
        output.status,
        stdout,
        stderr
    );
    // `client-go` may emit zap logs to stderr; stdout holds our single JSON line.
    let json_line = stdout
        .lines()
        .rev()
        .find(|l| l.trim_start().starts_with('{'))
        .unwrap_or_else(|| {
            panic!(
                "no JSON output from gointerop {:?}:\nstdout:\n{stdout}\nstderr:\n{stderr}",
                args
            )
        });
    let v: serde_json::Value = serde_json::from_str(json_line).unwrap_or_else(|e| {
        panic!(
            "invalid JSON from gointerop {:?}: {e}\nline: {json_line}\nstderr:\n{stderr}",
            args
        )
    });
    let mut values = HashMap::new();
    if let Some(obj) = v.get("values").and_then(|x| x.as_object()) {
        for (k, val) in obj {
            values.insert(k.clone(), val.as_str().map(ToOwned::to_owned));
        }
    }
    GoInteropOutput {
        mode: v["mode"].as_str().unwrap_or_default().to_owned(),
        start_ts: v["start_ts"].as_u64().unwrap_or(0),
        commit_ts: v["commit_ts"].as_u64().unwrap_or(0),
        values,
        dropped: v["dropped"].as_bool().unwrap_or(false),
    }
}

async fn new_client() -> Result<TransactionClient> {
    TransactionClient::new_with_config(pd_addrs(), Config::default().with_default_keyspace()).await
}

async fn wait_for_no_locks(
    client: &TransactionClient,
    start: Vec<u8>,
    end: Vec<u8>,
    timeout: Duration,
) -> Result<()> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let locks = client
            .scan_locks(
                &Timestamp::from_version(u64::MAX),
                start.clone()..end.clone(),
                1024,
            )
            .await?;
        if locks.is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
            return Ok(());
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for locks in {:?}..{:?} to clear; remaining: {:?}",
            start,
            end,
            locks
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn read_budget_opts() -> TransactionOptions {
    TransactionOptions::new_optimistic()
        .read_only()
        .retry_options(tikv_client::RetryOptions::new(
            Backoff::time_budget(20_000),
            Backoff::time_budget(20_000),
        ))
}

fn write_budget_opts() -> TransactionOptions {
    TransactionOptions::new_optimistic().retry_options(tikv_client::RetryOptions::new(
        Backoff::time_budget(20_000),
        Backoff::time_budget(20_000),
    ))
}

async fn seed_kv(client: &TransactionClient, pairs: &[(&[u8], &[u8])]) -> Result<()> {
    let mut txn = client.begin_with_options(write_budget_opts()).await?;
    for (k, v) in pairs {
        txn.put(k.to_vec(), v.to_vec()).await?;
    }
    txn.commit().await?;
    Ok(())
}

// go: client-go txnlock.LockResolver.ResolveLocks L2
// Cross-client Go -> Rust wire interop for:
// 1. Go crashed plain 2PC (primary + secondary prewritten across 2 regions, never committed):
//    Rust verifies Go's real locks via `scan_locks`, resolves & rolls them back on read, and
//    observes prior committed values.
// 2. Go committed primary / crashed before secondary commit across 2 regions:
//    Rust reads the secondary key immediately (no TTL sleep), discovers Go's committed primary,
//    rolls forward Go's secondary lock, and returns Go's committed value.
// 3. Go crashed pessimistic lock across 2 regions:
//    Rust observes Go's `LockType::Pessimistic` locks, rolls them back on expiry, and commits a
//    Rust pessimistic update on the same keys.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_go_interop_2pc_and_pessimistic_leftover_locks() -> Result<()> {
    init().await?;
    let client = new_client().await?;

    // Split live regions so primary ("g1_a") and secondary ("g1_z") live on distinct regions.
    seed_kv(
        &client,
        &[(b"g1_a", b"old_a"), (b"g1_m", b"mid"), (b"g1_z", b"old_z")],
    )
    .await?;
    ctl::split_region_at_txn_key(b"g1_m").await?;

    // --- Part 1: Go crashed plain 2PC after prewrite (rollback recovery by Rust) ---
    let out1 = run_gointerop(&[
        "--mode",
        "2pc_crash_after_prewrite",
        "--kv",
        "g1_a=go_uncommitted_a",
        "--kv",
        "g1_z=go_uncommitted_z",
    ]);
    assert_eq!(out1.mode, "2pc_crash_after_prewrite");
    assert!(out1.dropped);
    assert!(out1.start_ts > 0);

    let locks1 = client
        .scan_locks(
            &Timestamp::from_version(u64::MAX),
            b"g1_".to_vec()..b"g2_".to_vec(),
            64,
        )
        .await?;
    assert_eq!(
        locks1.len(),
        2,
        "expected 2 real client-go 2PC prewrite locks, got {locks1:?}"
    );
    assert!(locks1
        .iter()
        .all(|l| l.lock_version == out1.start_ts && !l.use_async_commit));

    // While Go's 3s lock TTL is still live, a normal snapshot read pushes Go's `min_commit_ts`
    // and bypasses the lock immediately without rolling it back.
    let t_live = tokio::time::Instant::now();
    let mut r1_live = client.begin_with_options(read_budget_opts()).await?;
    assert_eq!(
        r1_live.get(b"g1_a".to_vec()).await?,
        Some(b"old_a".to_vec())
    );
    assert!(
        t_live.elapsed() < Duration::from_secs(2),
        "live 2PC lock should be bypassed via min_commit_ts push (took {:?})",
        t_live.elapsed()
    );

    // Once Go's 3s lock TTL expires, Rust resolves & rolls back both primary and secondary locks
    // (using separate transactions so `r1`'s `ReadLockHints::resolved_locks` does not skip `g1_z`).
    tokio::time::sleep(Duration::from_millis(3_500)).await;
    let mut r1 = client.begin_with_options(read_budget_opts()).await?;
    assert_eq!(r1.get(b"g1_a".to_vec()).await?, Some(b"old_a".to_vec()));
    let mut r1_z = client.begin_with_options(read_budget_opts()).await?;
    assert_eq!(r1_z.get(b"g1_z".to_vec()).await?, Some(b"old_z".to_vec()));
    wait_for_no_locks(
        &client,
        b"g1_".to_vec(),
        b"g2_".to_vec(),
        Duration::from_secs(5),
    )
    .await?;

    // --- Part 2: Go committed primary, crashed before committing secondary (immediate roll-forward) ---
    let out2 = run_gointerop(&[
        "--mode",
        "2pc_crash_before_secondary_commit",
        "--kv",
        "g1_a=go_committed_a",
        "--kv",
        "g1_z=go_committed_z",
    ]);
    assert!(out2.dropped);
    assert!(out2.commit_ts > out2.start_ts);

    let locks2 = client
        .scan_locks(
            &Timestamp::from_version(u64::MAX),
            b"g1_".to_vec()..b"g2_".to_vec(),
            64,
        )
        .await?;
    assert_eq!(
        locks2.len(),
        1,
        "expected 1 live secondary lock left behind by Go, got {locks2:?}"
    );
    assert_eq!(locks2[0].key, b"g1_z");
    assert_eq!(locks2[0].primary_lock, b"g1_a");

    // Primary is already committed, so Rust resolves & commits the secondary immediately (well under 3s TTL).
    let t0 = tokio::time::Instant::now();
    let mut r2 = client.begin_with_options(read_budget_opts()).await?;
    assert_eq!(
        r2.get(b"g1_z".to_vec()).await?,
        Some(b"go_committed_z".to_vec())
    );
    assert_eq!(
        r2.get(b"g1_a".to_vec()).await?,
        Some(b"go_committed_a".to_vec())
    );
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "committed-primary secondary resolution should not wait for TTL (took {:?})",
        t0.elapsed()
    );
    wait_for_no_locks(
        &client,
        b"g1_".to_vec(),
        b"g2_".to_vec(),
        Duration::from_secs(5),
    )
    .await?;

    // --- Part 3: Go crashed pessimistic lock (resolved & overwritten by Rust pessimistic txn) ---
    let out3 = run_gointerop(&[
        "--mode",
        "pessimistic_crash_lock",
        "--key",
        "g1_a",
        "--key",
        "g1_z",
    ]);
    assert!(out3.start_ts > 0);

    let locks3 = client
        .scan_locks(
            &Timestamp::from_version(u64::MAX),
            b"g1_".to_vec()..b"g2_".to_vec(),
            64,
        )
        .await?;
    assert_eq!(
        locks3.len(),
        2,
        "expected 2 real client-go pessimistic locks, got {locks3:?}"
    );
    assert!(locks3
        .iter()
        .all(|l| l.lock_type == kvrpcpb::Op::PessimisticLock as i32
            && l.lock_version == out3.start_ts));

    // Wait for Go's 3s pessimistic lock TTL, then acquire pessimistic locks and commit from Rust.
    tokio::time::sleep(Duration::from_millis(3_500)).await;
    let mut pess = client
        .begin_with_options(TransactionOptions::new_pessimistic().retry_options(
            tikv_client::RetryOptions::new(
                Backoff::time_budget(20_000),
                Backoff::time_budget(20_000),
            ),
        ))
        .await?;
    assert_eq!(
        pess.get_for_update(b"g1_a".to_vec()).await?,
        Some(b"go_committed_a".to_vec())
    );
    assert_eq!(
        pess.get_for_update(b"g1_z".to_vec()).await?,
        Some(b"go_committed_z".to_vec())
    );
    pess.put(b"g1_a".to_vec(), b"rust_after_go_pess_a".to_vec())
        .await?;
    pess.put(b"g1_z".to_vec(), b"rust_after_go_pess_z".to_vec())
        .await?;
    pess.commit().await?;

    let mut verify = client.begin_with_options(read_budget_opts()).await?;
    assert_eq!(
        verify.get(b"g1_a".to_vec()).await?,
        Some(b"rust_after_go_pess_a".to_vec())
    );
    assert_eq!(
        verify.get(b"g1_z".to_vec()).await?,
        Some(b"rust_after_go_pess_z".to_vec())
    );
    wait_for_no_locks(
        &client,
        b"g1_".to_vec(),
        b"g2_".to_vec(),
        Duration::from_secs(5),
    )
    .await?;
    Ok(())
}

// go: client-go txnlock.LockResolver.resolveAsyncCommitLock L2
// Cross-client Go -> Rust wire interop for crashed async-commit transactions across 3 regions:
// 1. All secondaries prewritten (`use_async_commit=true`, `secondaries` in Go's primary lock):
//    Rust runs `CheckSecondaryLocks`, recovers & COMMITS Go's transaction, and reads Go's values.
// 2. Partial prewrite (primary + 1 secondary prewritten, 2nd secondary missing):
//    Rust runs `CheckSecondaryLocks`, detects the missing secondary, ROLLS BACK Go's partial
//    async-commit transaction, and observes prior committed values.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_go_interop_async_commit_recovery_and_rollback() -> Result<()> {
    init().await?;
    let client = new_client().await?;

    // Split into 3 distinct regions for keys `g2_a`, `g2_m`, `g2_z`.
    seed_kv(
        &client,
        &[
            (b"g2_a", b"init_a"),
            (b"g2_f", b"split1"),
            (b"g2_m", b"init_m"),
            (b"g2_s", b"split2"),
            (b"g2_z", b"init_z"),
        ],
    )
    .await?;
    ctl::split_region_at_txn_key(b"g2_f").await?;
    ctl::split_region_at_txn_key(b"g2_s").await?;

    // --- Part 1: Go crashed async-commit with ALL 3 keys prewritten -> Rust recovers & COMMITS ---
    let out1 = run_gointerop(&[
        "--mode",
        "async_commit_all_prewritten",
        "--kv",
        "g2_a=go_ac_a",
        "--kv",
        "g2_m=go_ac_m",
        "--kv",
        "g2_z=go_ac_z",
    ]);
    assert!(out1.dropped);
    assert!(out1.start_ts > 0);

    let locks1 = client
        .scan_locks(
            &Timestamp::from_version(u64::MAX),
            b"g2_".to_vec()..b"g3_".to_vec(),
            64,
        )
        .await?;
    assert_eq!(
        locks1.len(),
        3,
        "expected 3 real client-go async-commit locks across 3 regions, got {locks1:?}"
    );
    let primary_lock = locks1
        .iter()
        .find(|l| l.key == l.primary_lock)
        .expect("missing Go async-commit primary lock");
    assert!(primary_lock.use_async_commit);
    assert_eq!(
        primary_lock.secondaries.len(),
        2,
        "Go primary lock must carry 2 secondaries, got {:?}",
        primary_lock.secondaries
    );

    // Wait past Go's 3s lock TTL and read from Rust (including MaxTS point-get on a secondary):
    // Rust must recover & COMMIT the async-commit transaction via `CheckSecondaryLocks`.
    let snap_max = client.snapshot(
        Timestamp::from_version(u64::MAX),
        TransactionOptions::new_optimistic().retry_options(tikv_client::RetryOptions::new(
            Backoff::time_budget(20_000),
            Backoff::time_budget(20_000),
        )),
    );
    let mut snap_max = snap_max;
    assert_eq!(
        snap_max.get(b"g2_z".to_vec()).await?,
        Some(b"go_ac_z".to_vec())
    );

    let mut r1 = client.begin_with_options(read_budget_opts()).await?;
    assert_eq!(r1.get(b"g2_a".to_vec()).await?, Some(b"go_ac_a".to_vec()));
    assert_eq!(r1.get(b"g2_m".to_vec()).await?, Some(b"go_ac_m".to_vec()));
    assert_eq!(r1.get(b"g2_z".to_vec()).await?, Some(b"go_ac_z".to_vec()));
    wait_for_no_locks(
        &client,
        b"g2_".to_vec(),
        b"g3_".to_vec(),
        Duration::from_secs(5),
    )
    .await?;

    // --- Part 2: Go crashed async-commit with ONE secondary missing -> Rust ROLLS BACK ---
    let out2 = run_gointerop(&[
        "--mode",
        "async_commit_partial_prewrite",
        "--drop-key",
        "g2_z",
        "--kv",
        "g2_a=go_partial_a",
        "--kv",
        "g2_m=go_partial_m",
        "--kv",
        "g2_z=go_partial_z",
    ]);
    assert!(out2.dropped);
    assert!(out2.start_ts > 0);

    let locks2 = client
        .scan_locks(
            &Timestamp::from_version(u64::MAX),
            b"g2_".to_vec()..b"g3_".to_vec(),
            64,
        )
        .await?;
    assert_eq!(
        locks2.len(),
        2,
        "expected exactly 2 partial client-go async-commit locks (g2_a + g2_m, missing g2_z), got {locks2:?}"
    );
    assert!(locks2
        .iter()
        .all(|l| l.use_async_commit && l.key != b"g2_z"));

    // Rust reads after Go's TTL expiry: `CheckSecondaryLocks` sees `g2_z` missing and rolls back.
    let mut r2 = client.begin_with_options(read_budget_opts()).await?;
    assert_eq!(r2.get(b"g2_a".to_vec()).await?, Some(b"go_ac_a".to_vec()));
    assert_eq!(r2.get(b"g2_m".to_vec()).await?, Some(b"go_ac_m".to_vec()));
    assert_eq!(r2.get(b"g2_z".to_vec()).await?, Some(b"go_ac_z".to_vec()));
    wait_for_no_locks(
        &client,
        b"g2_".to_vec(),
        b"g3_".to_vec(),
        Duration::from_secs(5),
    )
    .await?;
    Ok(())
}

// go: client-go txnkv.1PC / txnlock.LockResolver L2
// 1. Go 1PC commit read by Rust at `commit_ts - 1` (old value) and `commit_ts` / `MaxTS` (new value).
// 2. Reverse direction (Rust -> Go): Rust leaves a crashed multi-region async-commit transaction
//    (via `after-prewrite = return`), and real Go `client-go` recovers & commits it via `txn.Get`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn txn_go_interop_1pc_and_reverse_rust_to_go_async_commit() -> Result<()> {
    let scenario = FailScenario::setup();
    let _cleanup = DeferContext::new(|| {
        fail::remove("after-prewrite");
        scenario.teardown();
    });

    init().await?;
    let client = new_client().await?;

    // --- Part 1: Go single-region 1PC commit read by Rust at commit_ts - 1 vs commit_ts ---
    seed_kv(&client, &[(b"g3_k1", b"before_1"), (b"g3_k2", b"before_2")]).await?;

    let out1 = run_gointerop(&[
        "--mode",
        "commit_1pc",
        "--kv",
        "g3_k1=go_1pc_1",
        "--kv",
        "g3_k2=go_1pc_2",
    ]);
    assert!(
        out1.commit_ts > out1.start_ts,
        "expected Go 1PC commit_ts > start_ts, got {out1:?}"
    );

    let mut snap_before = client.snapshot(
        Timestamp::from_version(out1.commit_ts - 1),
        read_budget_opts(),
    );
    assert_eq!(
        snap_before.get(b"g3_k1".to_vec()).await?,
        Some(b"before_1".to_vec())
    );
    assert_eq!(
        snap_before.get(b"g3_k2".to_vec()).await?,
        Some(b"before_2".to_vec())
    );

    let mut snap_at = client.snapshot(Timestamp::from_version(out1.commit_ts), read_budget_opts());
    assert_eq!(
        snap_at.get(b"g3_k1".to_vec()).await?,
        Some(b"go_1pc_1".to_vec())
    );
    assert_eq!(
        snap_at.get(b"g3_k2".to_vec()).await?,
        Some(b"go_1pc_2".to_vec())
    );

    // --- Part 2: Reverse direction — Rust crashed multi-region async-commit recovered by Go ---
    seed_kv(
        &client,
        &[
            (b"g4_a", b"old4_a"),
            (b"g4_m", b"split4"),
            (b"g4_z", b"old4_z"),
        ],
    )
    .await?;
    ctl::split_region_at_txn_key(b"g4_m").await?;

    fail::cfg("after-prewrite", "return").unwrap();
    let mut rust_ac = client
        .begin_with_options(
            write_budget_opts()
                .use_async_commit()
                .drop_check(tikv_client::CheckLevel::None),
        )
        .await?;
    rust_ac.put(b"g4_a".to_vec(), b"rust_ac_a".to_vec()).await?;
    rust_ac.put(b"g4_z".to_vec(), b"rust_ac_z".to_vec()).await?;
    let _ = rust_ac.commit().await;
    fail::remove("after-prewrite");

    let rust_locks = client
        .scan_locks(
            &Timestamp::from_version(u64::MAX),
            b"g4_".to_vec()..b"g5_".to_vec(),
            64,
        )
        .await?;
    assert_eq!(
        rust_locks.len(),
        2,
        "expected 2 Rust async-commit locks across 2 regions, got {rust_locks:?}"
    );
    assert!(rust_locks.iter().all(|l| l.use_async_commit));

    // Real Go `client-go` reads both keys: waits past Rust's 3s TTL, runs `CheckSecondaryLocks`,
    // commits Rust's async-commit transaction, and returns Rust's values!
    let go_read = run_gointerop(&["--mode", "read_keys", "--key", "g4_a", "--key", "g4_z"]);
    assert_eq!(
        go_read.values.get("g4_a").and_then(|v| v.as_deref()),
        Some("rust_ac_a")
    );
    assert_eq!(
        go_read.values.get("g4_z").and_then(|v| v.as_deref()),
        Some("rust_ac_z")
    );

    // Clean up any trailing locks via cleanup_locks if needed and assert 0 locks remain.
    let _ = client
        .cleanup_locks(
            Key::from(b"g4_".to_vec())..Key::from(b"g5_".to_vec()),
            &Timestamp::from_version(u64::MAX),
            ResolveLocksOptions::default(),
        )
        .await?;
    wait_for_no_locks(
        &client,
        b"g4_".to_vec(),
        b"g5_".to_vec(),
        Duration::from_secs(5),
    )
    .await?;
    Ok(())
}
