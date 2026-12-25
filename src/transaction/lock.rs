// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;
use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;

use fail::fail_point;
use log::debug;
use log::error;
use log::info;
use log::warn;
use tokio::sync::RwLock;
use tokio::time::sleep;

use crate::backoff::Backoff;
use crate::backoff::BackoffStep;
use crate::backoff::DEFAULT_REGION_BACKOFF;
use crate::kv::HexRepr;
use crate::pd::LowResolutionTs;
use crate::pd::PdClient;
use crate::Key;

use crate::metrics;
use crate::metrics::BackoffType;
use crate::metrics::LockAction as LockMetric;
use crate::proto::kvrpcpb;
use crate::proto::kvrpcpb::TxnInfo;
use crate::proto::pdpb::Timestamp;
use crate::region::RegionVerId;
use crate::request::plan::is_grpc_error;
use crate::request::CollectSingle;
use crate::request::Keyspace;
use crate::request::Plan;
use crate::request::TruncateKeyspace;
use crate::store::RegionStore;
use crate::timestamp::TimestampExt;
use crate::transaction::requests;
use crate::transaction::requests::new_check_secondary_locks_request;
use crate::transaction::requests::new_check_txn_status_request;
use crate::transaction::requests::CollectSecondaryLocks;
use crate::transaction::requests::SecondaryLocksStatus;
use crate::transaction::requests::TransactionStatus;
use crate::transaction::requests::TransactionStatusKind;
use crate::Error;
use crate::Result;

// go: client-go txnlock.Lock.String L2
struct GoLockDisplay<'a>(&'a kvrpcpb::LockInfo);

impl std::fmt::Display for GoLockDisplay<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let l = self.0;
        let lock_type = kvrpcpb::Op::try_from(l.lock_type)
            .map(|op| op.as_str_name())
            .unwrap_or("Unknown");
        write!(
            f,
            "key: {}, primary: {}, txnStartTS: {}, lockForUpdateTS:{}, minCommitTs:{}, ttl: {}, type: {}, UseAsyncCommit: {}, txnSize: {}",
            HexRepr(&l.key),
            HexRepr(&l.primary_lock),
            l.lock_version,
            l.lock_for_update_ts,
            l.min_commit_ts,
            l.lock_ttl,
            lock_type,
            l.use_async_commit,
            l.txn_size,
        )
    }
}

// go: client-go txnlock.TxnStatus.String L2
struct GoTxnStatusDisplay<'a>(&'a TransactionStatus);

impl std::fmt::Display for GoTxnStatusDisplay<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (ttl, commit_ts) = match &self.0.kind {
            TransactionStatusKind::Committed(ts) => (0, ts.version()),
            TransactionStatusKind::RolledBack => (0, 0),
            TransactionStatusKind::Locked(ttl, _) => (*ttl, 0),
        };
        if let Some(raw) = self.0.unknown_action {
            write!(f, "ttl:{ttl} commit_ts:{commit_ts} action: Unknown({raw})")
        } else {
            write!(
                f,
                "ttl:{ttl} commit_ts:{commit_ts} action: {}",
                self.0.action.as_str_name()
            )
        }
    }
}

struct CompactKeyError<'a>(&'a kvrpcpb::KeyError);

impl std::fmt::Display for CompactKeyError<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kvrpcpb::KeyError {
            locked,
            retryable,
            abort,
            conflict,
            already_exist,
            deadlock,
            commit_ts_expired,
            txn_not_found,
            commit_ts_too_large,
            assertion_failed,
            primary_mismatch,
            txn_lock_not_found,
            debug_info,
        } = self.0;
        let mut first = true;
        macro_rules! sep {
            () => {
                if !first {
                    f.write_str(" ")?;
                }
                #[allow(unused_assignments)]
                {
                    first = false;
                }
            };
        }
        if let Some(locked) = locked {
            sep!();
            write!(f, "locked:<{}>", GoLockDisplay(locked))?;
        }
        if !retryable.is_empty() {
            sep!();
            write!(f, "retryable:{retryable:?}")?;
        }
        if !abort.is_empty() {
            sep!();
            write!(f, "abort:{abort:?}")?;
        }
        if let Some(v) = conflict {
            sep!();
            write!(f, "conflict:{v:?}")?;
        }
        if let Some(v) = already_exist {
            sep!();
            write!(f, "already_exist:{v:?}")?;
        }
        if let Some(v) = deadlock {
            sep!();
            write!(f, "deadlock:{v:?}")?;
        }
        if let Some(v) = commit_ts_expired {
            sep!();
            write!(f, "commit_ts_expired:{v:?}")?;
        }
        if let Some(v) = txn_not_found {
            sep!();
            write!(f, "txn_not_found:{v:?}")?;
        }
        if let Some(v) = commit_ts_too_large {
            sep!();
            write!(f, "commit_ts_too_large:{v:?}")?;
        }
        if let Some(v) = assertion_failed {
            sep!();
            write!(f, "assertion_failed:{v:?}")?;
        }
        if let Some(v) = primary_mismatch {
            sep!();
            write!(f, "primary_mismatch:{v:?}")?;
        }
        if let Some(v) = txn_lock_not_found {
            sep!();
            write!(f, "txn_lock_not_found:{v:?}")?;
        }
        if let Some(v) = debug_info {
            sep!();
            write!(f, "debug_info:{v:?}")?;
        }
        if first {
            f.write_str("<empty>")?;
        }
        Ok(())
    }
}

struct ResolveLockErrorDisplay<'a> {
    key_err: &'a kvrpcpb::KeyError,
    lock: &'a kvrpcpb::LockInfo,
}

impl std::fmt::Display for ResolveLockErrorDisplay<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "unexpected resolve err: {}, lock: {}",
            CompactKeyError(self.key_err),
            GoLockDisplay(self.lock),
        )
    }
}

// go: client-go txnlock.Lock.IsShared L1
/// Refuse to resolve a SHARED lock wrapper, as client-go does (`resolveLocks` /
/// `BatchResolveLocks`: "misuse ... trying to resolve a shared lock directly",
/// txnlock/lock_resolver.go:291, :605; `Lock.IsShared` is `Op_SharedLock`, :207).
///
/// The contract (`kvrpcpb.LockInfo.shared_lock_infos`) is explicit: a shared lock's real
/// holders live ONLY in `shared_lock_infos` — "DO NOT read from the wrapper LockInfo",
/// whose own `lock_version` is unset; resolving the wrapper would check transaction 0.
/// The one reader that expands a wrapper into its members is the coprocessor
/// ([`expand_shared_lock`], as TiDB's `copIteratorWorker.handleLockErr`); snapshot reads and
/// GC refuse it, as client-go. The members themselves are ordinary prewrite or pessimistic
/// locks (`SharedPessimisticLock` counts as pessimistic, [`is_pessimistic`]) and are not
/// refused.
///
/// TiKV v8.5.8 never returns a wrapper to a read: `check_ts_conflict` ignores shared locks
/// (components/txn_types/src/lock.rs:370-373, :431-434). Wrappers appear on write paths,
/// in `scan_lock`, and in a `PrimaryMismatch` from `CheckTxnStatus`.
pub(crate) fn reject_shared_locks(locks: &[kvrpcpb::LockInfo]) -> Result<()> {
    let wrapper = |l: &kvrpcpb::LockInfo| {
        !l.shared_lock_infos.is_empty() || l.lock_type == kvrpcpb::Op::SharedLock as i32
    };
    if locks.iter().any(wrapper) {
        return Err(Error::StringError(
            "misuse of resolve locks: trying to resolve a shared lock directly; its member \
             locks must be extracted and resolved one by one"
                .to_owned(),
        ));
    }
    Ok(())
}

// go: client-go txnlock.NewLock L2
/// The locks to resolve for a lock met by a coprocessor request: the members of a shared
/// lock wrapper, or the lock itself (TiDB `copIteratorWorker.handleLockErr`,
/// store/copr/coprocessor.go:1824-1831).
pub(crate) fn expand_shared_lock(lock: kvrpcpb::LockInfo) -> Vec<kvrpcpb::LockInfo> {
    if lock.shared_lock_infos.is_empty() {
        vec![lock]
    } else {
        lock.shared_lock_infos
    }
}

// go: client-go txnlock.Lock.IsPessimistic L1
/// client-go `Lock.IsPessimistic` (txnlock/lock_resolver.go:201): a pessimistic lock, or the
/// pessimistic member of a shared lock.
pub(crate) fn is_pessimistic(lock: &kvrpcpb::LockInfo) -> bool {
    lock.lock_type == kvrpcpb::Op::PessimisticLock as i32
        || lock.lock_type == kvrpcpb::Op::SharedPessimisticLock as i32
}

// go: client-go txnlock.LockResolver.ResolveLocks L2
/// _Resolves_ the given locks. Returns locks still live. When there is no live locks, all the given locks are resolved.
///
/// If a key has a lock, the latest status of the key is unknown. We need to "resolve" the lock,
/// which means the key is finally either committed or rolled back, before we read the value of
/// the key. We first use `CheckTxnStatus` to get the transaction's final status (committed or
/// rolled back), then use `ResolveLock` to resolve the remaining locks in the transaction.
///
/// An expired async-commit lock needs an extra step in between: TiKV refuses to roll it back
/// via `CheckTxnStatus`, so the transaction's final status is first recovered from all of its
/// secondary locks (`CheckSecondaryLocks`), and then every lock of the transaction is resolved.
/// [`resolve_locks`] that also reports how long until the first live lock expires
/// ([`ReadLocks::ms_before_expired`]), for callers that back off (client-go `ResolveLocks`
/// returns that TTL).
///
/// `region_backoff`: region-error retries of the resolution's own requests, the caller's
/// `RetryOptions::region_backoff` (client-go resolves with the read's `Backoffer`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn resolve_locks_with_expiry(
    locks: Vec<kvrpcpb::LockInfo>,
    timestamp: Timestamp,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    region_backoff: Backoff,
    rpc_target_observer: Option<crate::RpcTargetObserver>,
    rpc_trace_observer: Option<crate::RpcTraceObserver>,
    source_stmt: Option<crate::SourceStmtInfo>,
) -> Result<ReadLocks> {
    resolve_locks_impl(
        locks,
        timestamp,
        pd_client,
        keyspace,
        false,
        false,
        region_backoff,
        rpc_target_observer,
        rpc_trace_observer,
        source_stmt,
    )
    .await
}

#[cfg(test)]
pub async fn resolve_locks(
    locks: Vec<kvrpcpb::LockInfo>,
    timestamp: Timestamp,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
) -> Result<Vec<kvrpcpb::LockInfo> /* live_locks */> {
    Ok(resolve_locks_impl(
        locks,
        timestamp,
        pd_client,
        keyspace,
        false,
        false,
        DEFAULT_REGION_BACKOFF,
        None,
        None,
        None,
    )
    .await?
    .live)
}

/// What [`resolve_locks_for_read`] found out about the encountered locks: client-go's
/// `ResolveLockResult` (txnlock/lock_resolver.go:415) without the TTL.
#[derive(Debug, Default)]
pub(crate) struct ReadLocks {
    /// Locks of transactions that are still alive and must be waited for.
    pub live: Vec<kvrpcpb::LockInfo>,
    /// Start timestamps of transactions whose locks the read may ignore (`canIgnore`, sent as
    /// `Context.resolved_locks`): rolled back, committed after the read's timestamp, or alive
    /// with their `min_commit_ts` pushed past it.
    pub ignorable: Vec<u64>,
    /// Start timestamps of transactions committed at or before the read's timestamp
    /// (`canAccess`, sent as `Context.committed_locks`): TiKV reads through their locks.
    pub accessible: Vec<u64>,
    // go: client-go txnlock.txnExpireTime.value L1
    /// Milliseconds until the first of the `live` locks expires, 0 if none or already
    /// expired: client-go `msBeforeTxnExpired` (`txnExpireTime`, lock_resolver.go:671), the
    /// `TTL` of `ResolveLockResult`. Callers cap each lock-backoff sleep with it
    /// ([`lock_backoff_sleep`]).
    pub ms_before_expired: i64,
}

impl ReadLocks {
    // go: client-go txnlock.txnExpireTime.update L2
    /// client-go `txnExpireTime.update` (lock_resolver.go:676): keep the minimum, negatives
    /// as 0.
    fn update_expire(&mut self, ms: i64) {
        let ms = ms.max(0);
        if self.live.is_empty() || ms < self.ms_before_expired {
            self.ms_before_expired = ms;
        }
    }
}

/// The lock backoff of one read: how long to sleep before retrying after meeting live locks,
/// given what [`resolve_locks_for_read`] / [`resolve_locks_with_expiry`] found. client-go
/// calls `bo.BackoffWithMaxSleepTxnLockFast(msBeforeExpired)` when `msBeforeExpired > 0`
/// (txnsnapshot/snapshot.go:582, :927; TiDB store/copr/coprocessor.go:1843): the next delay,
/// capped at the time left until the first live lock expires, charged to a budget of total
/// **sleep time** (config/retry/backoff.go).
///
/// `Backoff` counts attempts instead, so the budget is kept in time here: a capped sleep
/// takes only part of the current step (the delay `Backoff` handed out), and an attempt is
/// spent only once the sleeps add up to a whole step. Without this, a read whose time left
/// stays short (the low-resolution timestamp, R7, changes only when refreshed) would burn one
/// attempt per millisecond-long sleep and fail long before client-go gives up (#8 review).
///
/// No time left: the retry is immediate, as client-go. Two such retries in a row mean the
/// low-resolution timestamp and TiKV disagree right at the lock's expiry; the second one
/// therefore asks the caller to refresh the timestamp with a TSO first
/// ([`LockWait::refresh_ts`]), so the read does not fail where client-go would not (#3 / #8
/// review). That round also sleeps [`Self::REFRESH_SLEEP`], charged to the budget like any
/// sleep (#8 review, non-blocking): if TiKV keeps the lock live even after fresh timestamps,
/// the read retries at most once per millisecond per two rounds instead of spinning, and
/// gives up only after the whole budget's worth of such rounds. (The alternative, spending
/// one attempt every 8 refreshes, would bound the count but not the rate: 8 × 2 back-to-back
/// CheckTxnStatus + TSO round trips per attempt.)
#[derive(Clone, Debug)]
pub(crate) struct LockBackoff {
    backoff: Backoff,
    /// What is left of the current step, if one is open.
    step_left: Option<Duration>,
    zero_streak: u32,
    pending_step: Option<BackoffStep>,
}

impl LockBackoff {
    /// The sleep of a round that refreshes the low-resolution timestamp.
    pub(crate) const REFRESH_SLEEP: Duration = Duration::from_millis(1);

    // glue: lock backoff with a time budget
    pub(crate) fn new(backoff: Backoff) -> LockBackoff {
        LockBackoff {
            backoff,
            step_left: None,
            zero_streak: 0,
            pending_step: None,
        }
    }

    /// Wait according to `ms_before_expired`, emitting `"backoff"` / `"retry later"` logs and
    /// updating the budget, or return the exhausted error when no wait remains.
    pub(crate) async fn wait_or_exhausted(
        &mut self,
        ms_before_expired: i64,
        pd_client: Arc<impl PdClient>,
        live_locks: Vec<kvrpcpb::LockInfo>,
    ) -> Result<()> {
        let Some(wait) = self.next_wait(ms_before_expired) else {
            return Err(self.backoff.exhausted_for(
                Some(BackoffType::TikvLockFast),
                Error::ResolveLockError(live_locks),
            ));
        };
        if !wait.sleep.is_zero() {
            let err = Error::ResolveLockError(live_locks);
            if let Some(step) = self.pending_step.take() {
                Backoff::log_backoff_step(&step);
            }
            self.backoff.record_error(&err);
            metrics::backoff(BackoffType::TikvLockFast, wait.sleep);
            let bo_guard = crate::util::exec_details::BackoffGuard::new(wait.sleep);
            sleep(wait.sleep).await;
            bo_guard.complete();
            self.backoff
                .record_backoff_stat(BackoffType::TikvLockFast, wait.sleep);
            self.backoff
                .log_retry_later(BackoffType::TikvLockFast, &err);
        }
        if wait.refresh_ts {
            pd_client.get_timestamp().await?;
        }
        Ok(())
    }

    /// What to do before the next retry, or `None` when the budget is spent.
    pub(crate) fn next_wait(&mut self, ms_before_expired: i64) -> Option<LockWait> {
        if ms_before_expired <= 0 {
            self.zero_streak += 1;
            if !self.zero_streak.is_multiple_of(2) {
                return Some(LockWait {
                    sleep: Duration::ZERO,
                    refresh_ts: false,
                });
            }
            let sleep = self.charge(Self::REFRESH_SLEEP)?;
            return Some(LockWait {
                sleep,
                refresh_ts: true,
            });
        }
        self.zero_streak = 0;
        let sleep = self.charge(Duration::from_millis(ms_before_expired as u64))?;
        Some(LockWait {
            sleep,
            refresh_ts: false,
        })
    }

    /// Take up to `cap` of sleep from the current step (opening the next one if needed),
    /// or `None` when the budget is spent.
    fn charge(&mut self, cap: Duration) -> Option<Duration> {
        if self.backoff.is_time_budget() {
            // client-go `BackoffWithMaxSleepTxnLockFast(msBeforeExpired)`: the `txnLockFast`
            // curve, capped, and the capped sleep charged to the read's shared budget
            // (backoff.go:127). No steps to keep: the budget is time.
            let step = self
                .backoff
                .next_step(BackoffType::TikvLockFast, Some(cap))?;
            self.pending_step = Some(step);
            return Some(step.delay);
        }
        let left = match self.step_left {
            Some(left) => left,
            None => {
                let step = self.backoff.next_delay_duration_with_meta()?;
                self.pending_step = Some(step);
                step.delay
            }
        };
        let sleep = left.min(cap);
        let rest = left - sleep;
        self.step_left = (!rest.is_zero()).then_some(rest);
        Some(sleep)
    }
}

/// See [`LockBackoff::next_wait`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LockWait {
    /// Sleep this long before retrying (possibly zero).
    pub sleep: Duration,
    /// Fetch a TSO before retrying, which refreshes the low-resolution timestamp.
    pub refresh_ts: bool,
}

/// The lock hints of a snapshot or of one coprocessor request: client-go's pair of
/// `util.TSSet`s, `KVSnapshot.resolvedLocks` / `committedLocks`
/// (txnsnapshot/snapshot.go:124) and TiDB's `copIterator.resolvedLocks` / `committedLocks`
/// (store/copr/coprocessor.go:708). A read that resolves locks for read adds the
/// transactions it may ignore or read through; every later request of the same snapshot (or
/// coprocessor request) sends the whole sets in `Context.resolved_locks` /
/// `Context.committed_locks`, as `ClientHelper.SendReqCtx` does with `GetAll()`
/// (txnsnapshot/client_helper.go). Cheap to clone: the sets are shared.
///
/// **The sets are only valid for one fixed read timestamp.** Whether a transaction may be
/// ignored (committed after the read, min_commit_ts pushed past it) or read through
/// (committed at or before it) depends on the read's timestamp, so the hints must never be
/// shared by reads at different timestamps: a future read-committed mode, a pessimistic
/// `for_update_ts` read or a stale read needs its own hints. The timestamp is recorded at
/// creation and checked (`debug_assert`) whenever results are recorded.
#[derive(Clone, Debug)]
pub struct ReadLockHints {
    read_ts: u64,
    sets: Arc<std::sync::RwLock<HintSets>>,
}

#[derive(Debug, Default)]
struct HintSets {
    resolved: HashSet<u64>,
    committed: HashSet<u64>,
}

impl ReadLockHints {
    // go: client-go txnsnapshot.NewClientHelper L2
    /// Empty hints for reads at `read_ts`.
    pub fn new(read_ts: u64) -> ReadLockHints {
        ReadLockHints {
            read_ts,
            sets: Arc::default(),
        }
    }

    /// The read timestamp these hints are valid for.
    pub fn read_ts(&self) -> u64 {
        self.read_ts
    }

    // go: client-go util.TSSet.Put L2
    /// Add transactions whose locks the read may ignore (`resolvedLocks.Put`).
    pub fn put_resolved(&self, txns: impl IntoIterator<Item = u64>) {
        let mut sets = self.sets.write().unwrap_or_else(|e| e.into_inner());
        sets.resolved.extend(txns);
    }

    /// Add transactions the read may read through (`committedLocks.Put`).
    pub fn put_committed(&self, txns: impl IntoIterator<Item = u64>) {
        let mut sets = self.sets.write().unwrap_or_else(|e| e.into_inner());
        sets.committed.extend(txns);
    }

    /// Record what [`resolve_locks_for_read`] found at `read_ts` (client-go
    /// `ClientHelper.ResolveLocksWithOpts`). Done before the read retries, so the retry
    /// already carries them; the cleanup itself may still be running in the background.
    pub(crate) fn record(&self, read_ts: u64, locks: &ReadLocks) {
        debug_assert_eq!(
            read_ts, self.read_ts,
            "lock hints recorded by a read at another timestamp"
        );
        if locks.ignorable.is_empty() && locks.accessible.is_empty() {
            return;
        }
        let mut sets = self.sets.write().unwrap_or_else(|e| e.into_inner());
        sets.resolved.extend(locks.ignorable.iter().copied());
        sets.committed.extend(locks.accessible.iter().copied());
    }

    // go: client-go util.TSSet.GetAll L2
    /// Both sets (sorted), or `None` while both are empty (`GetAll()`).
    pub fn get_all(&self) -> Option<(Vec<u64>, Vec<u64>)> {
        let sets = self.sets.read().unwrap_or_else(|e| e.into_inner());
        if sets.resolved.is_empty() && sets.committed.is_empty() {
            return None;
        }
        let mut resolved: Vec<u64> = sets.resolved.iter().copied().collect();
        let mut committed: Vec<u64> = sets.committed.iter().copied().collect();
        resolved.sort_unstable();
        committed.sort_unstable();
        Some((resolved, committed))
    }
}

// go: client-go txnlock.LockResolver.ResolveLocksForRead L2
// go: client-go txnlock.LockResolver.ResolveLocksWithOpts L2
// go: client-go txnsnapshot.ClientHelper.ResolveLocksWithOpts L2
/// [`resolve_locks`] for a read: client-go's `resolveLocks` with `ForRead` (lock_resolver.go:
/// 497, reached through `ClientHelper.ResolveLocksWithOpts`). The transactions of the
/// encountered locks are classified as in lock_resolver.go:624-639, and the read may then
/// ignore or read through their locks instead of waiting (see [`ReadLocks`]). The locks of
/// transactions whose fate is settled are resolved in the background
/// ([`resolve_in_background`], a `tokio::spawn`ed task: call this from within a Tokio
/// runtime), as client-go does for reads; stale pessimistic locks are
/// still rolled back before returning (client-go: "pessimistic locks don't block read so it
/// needn't be async", lock_resolver.go:572).
///
/// TiDB's autocommit point get at `u64::MAX` uses this with `timestamp = u64::MAX`, as
/// client-go does (`KVSnapshot.get` goes through the same `ClientHelper`): `CheckTxnStatus`
/// then answers `MinCommitTsPushed` for a live transaction that is not committed, and every
/// committed one can be read through.
///
/// `lite`: client-go's `ResolveLocksOptions.Lite`, set by a snapshot's point get
/// (`NewClientHelper(.., resolveLite = true)`, txnsnapshot/snapshot.go:786): resolve only the
/// encountered key instead of the whole region (see [`RESOLVE_LOCK_LITE_THRESHOLD`]).
///
/// `region_backoff`: as for [`resolve_locks_with_expiry`].
#[allow(clippy::too_many_arguments)]
pub(crate) async fn resolve_locks_for_read(
    locks: Vec<kvrpcpb::LockInfo>,
    timestamp: Timestamp,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    lite: bool,
    region_backoff: Backoff,
    rpc_target_observer: Option<crate::RpcTargetObserver>,
    rpc_trace_observer: Option<crate::RpcTraceObserver>,
    source_stmt: Option<crate::SourceStmtInfo>,
) -> Result<ReadLocks> {
    resolve_locks_impl(
        locks,
        timestamp,
        pd_client,
        keyspace,
        true,
        lite,
        region_backoff,
        rpc_target_observer,
        rpc_trace_observer,
        source_stmt,
    )
    .await
}

// go: client-go txnlock.LockResolver.resolveLocks L2
#[allow(clippy::too_many_arguments)]
pub(crate) async fn resolve_locks_impl(
    locks: Vec<kvrpcpb::LockInfo>,
    timestamp: Timestamp,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    for_read: bool,
    lite: bool,
    region_backoff: Backoff,
    rpc_target_observer: Option<crate::RpcTargetObserver>,
    rpc_trace_observer: Option<crate::RpcTraceObserver>,
    source_stmt: Option<crate::SourceStmtInfo>,
) -> Result<ReadLocks> {
    debug!("resolving locks");
    reject_shared_locks(&locks)?;
    if !locks.is_empty() {
        metrics::lock_resolver(LockMetric::Resolve);
    }
    // client-go `getTxnStatusFromLock`: `GetLowResolutionTimestamp` (lock_resolver.go:723).
    let ts = low_resolution_timestamp(pd_client.clone()).await?;
    let caller_start_ts = timestamp.version();
    let current_ts = ts.version();

    let mut out = ReadLocks::default();
    // Final transaction statuses are cached in the resolver's context, so a transaction met
    // through several locks is queried (or recovered) only once.
    let mut lock_resolver = LockResolver::new(ResolveLocksContext::default())
        .with_region_backoff(region_backoff.clone())
        .with_rpc_target_observer(rpc_target_observer.clone())
        .with_rpc_trace_observer(rpc_trace_observer.clone())
        .with_source_stmt(source_stmt.clone());
    // Regions already swept by ResolveLock, per transaction.
    let mut clean_regions: HashMap<u64, HashSet<RegionVerId>> = HashMap::new();
    // We must check txn status for *all* locks, not only TTL-expired ones.
    //
    // TTL only indicates whether a lock is *possibly* orphaned; it does not mean the transaction
    // is still running. A transaction may already be committed/rolled back while its locks are
    // still visible (e.g. cleanup/resolve hasn't finished, retries after region errors, etc.).
    // If we only resolve TTL-expired locks, we can unnecessarily sleep/backoff until TTL even
    // though `CheckTxnStatus` would already report `Committed`/`RolledBack`.
    //
    // This matches the client-go `LockResolver.ResolveLocksWithOpts` flow: query txn status for
    // each encountered lock, then resolve immediately when the status is final.
    for lock in locks {
        let (commit_version, keys) = match lock_resolver
            .action_for_lock(
                &lock,
                caller_start_ts,
                current_ts,
                pd_client.clone(),
                keyspace,
            )
            .await?
        {
            LockAction::Resolve {
                commit_version,
                keys,
                read,
            } => {
                metrics::lock_resolver(LockMetric::Expired);
                if for_read {
                    if read == ReadVerdict::Neither {
                        metrics::lock_resolver(LockMetric::NotExpired);
                    }
                    out.classify(lock.lock_version, read);
                }
                (commit_version, keys)
            }
            LockAction::Live {
                primary_lock,
                ttl,
                min_commit_ts_pushed,
            } => {
                // lock_resolver.go:616-624: a live transaction is waited for, unless the read
                // may ignore it because its min_commit_ts was pushed past the read.
                if for_read && min_commit_ts_pushed {
                    out.ignorable.push(lock.lock_version);
                } else {
                    metrics::lock_resolver(LockMetric::NotExpired);
                    // lock_resolver.go:619 / :637: `UntilExpired(l.TxnID, status.ttl)`.
                    out.update_expire(lock_until_expired_ms(lock.lock_version, ttl, ts.clone()));
                    out.live.push(primary_lock);
                }
                continue;
            }
            LockAction::Done { read } => {
                metrics::lock_resolver(LockMetric::Expired);
                if for_read {
                    if read == ReadVerdict::Neither {
                        metrics::lock_resolver(LockMetric::NotExpired);
                    }
                    out.classify(lock.lock_version, read);
                }
                continue;
            }
        };
        if for_read {
            // A read does not wait for the cleanup: it already knows how to treat the
            // transaction's locks (client-go lock_resolver.go:584-596, and :1092 for an
            // async-commit transaction, `asyncResolveAll = forRead`).
            resolve_in_background(
                &lock,
                keys,
                commit_version,
                lite,
                pd_client.clone(),
                keyspace,
            );
            continue;
        }
        // go: client-go txnlock.LockResolver.resolveAsyncResolveData L2
        let is_async_commit = !keys.is_empty();
        let regions = clean_regions.entry(lock.lock_version).or_default();
        let plan = ResolvePlan::new(&lock, keys, lite);
        for (key, lite) in plan.requests() {
            resolve_lock_with_retry(
                key.into(),
                &lock,
                commit_version,
                lite,
                is_async_commit,
                pd_client.clone(),
                keyspace,
                region_backoff.clone(),
                regions,
                rpc_target_observer.clone(),
                rpc_trace_observer.clone(),
                source_stmt.clone(),
            )
            .await?;
        }
    }
    if out.ms_before_expired > 0 {
        metrics::lock_resolver(LockMetric::WaitExpired);
    }
    Ok(out)
}

impl ReadLocks {
    // glue: lock_resolver.go:624-639 (the canIgnore / canAccess lists)
    fn classify(&mut self, txn: u64, verdict: ReadVerdict) {
        match verdict {
            ReadVerdict::Ignore => self.ignorable.push(txn),
            ReadVerdict::Access => self.accessible.push(txn),
            ReadVerdict::Neither => {}
        }
    }
}

/// How a read may treat the locks of a transaction whose lock was dealt with on its own
/// (lock_resolver.go:624-639).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReadVerdict {
    /// `canIgnore`.
    Ignore,
    /// `canAccess`.
    Access,
    /// Neither: the read retries and meets the lock again (lock_resolver.go:635, with no
    /// time to wait).
    Neither,
}

impl ReadVerdict {
    /// The classification of a settled status for a read at `caller_start_ts`.
    // glue: lock_resolver.go:624-639
    fn of(status: &TransactionStatus, caller_start_ts: u64) -> ReadVerdict {
        match &status.kind {
            TransactionStatusKind::Committed(ts) if ts.version() > caller_start_ts => {
                ReadVerdict::Ignore
            }
            TransactionStatusKind::Committed(_) => ReadVerdict::Access,
            // `IsRolledBack` (lock_resolver.go:127) is `is_determined` for this kind.
            TransactionStatusKind::RolledBack if status.is_determined() => ReadVerdict::Ignore,
            _ if status.action == kvrpcpb::Action::MinCommitTsPushed => ReadVerdict::Ignore,
            _ => ReadVerdict::Neither,
        }
    }
}

/// What `resolve_locks` has to do about one encountered lock.
enum LockAction {
    /// The transaction's fate is known: resolve its locks with `commit_version` (zero rolls
    /// back) in the regions of `keys` and of the encountered lock itself. `read` records how
    /// a read at `caller_start_ts` classifies the underlying [`TransactionStatus`]
    /// (`lock_resolver.go:624-639`).
    Resolve {
        commit_version: u64,
        keys: Vec<Vec<u8>>,
        read: ReadVerdict,
    },
    /// The transaction is still alive; its primary lock is reported back to the caller.
    /// `min_commit_ts_pushed`: `CheckTxnStatus` answered `MinCommitTsPushed`.
    Live {
        primary_lock: kvrpcpb::LockInfo,
        /// The TTL `CheckTxnStatus` answered (client-go `status.ttl`).
        ttl: u64,
        min_commit_ts_pushed: bool,
    },
    /// The lock has been dealt with on its own (a stale pessimistic lock rolled back by
    /// itself) and nothing else needs resolving. `read`: how a read may treat the
    /// transaction's locks.
    Done { read: ReadVerdict },
}

impl LockAction {
    /// The action for a transaction whose `CheckTxnStatus` answer is taken as is.
    fn from_status(status: &TransactionStatus, caller_start_ts: u64) -> Self {
        let read = ReadVerdict::of(status, caller_start_ts);
        match &status.kind {
            TransactionStatusKind::Committed(ts) => LockAction::Resolve {
                commit_version: ts.version(),
                keys: Vec::new(),
                read,
            },
            TransactionStatusKind::RolledBack => LockAction::Resolve {
                commit_version: 0,
                keys: Vec::new(),
                read,
            },
            TransactionStatusKind::Locked(ttl, primary_lock) => LockAction::Live {
                primary_lock: primary_lock.clone(),
                ttl: *ttl,
                min_commit_ts_pushed: status.action == kvrpcpb::Action::MinCommitTsPushed,
            },
        }
    }
}

/// client-go `TiKVClient.ResolveLockLiteThreshold` (config/client.go:193, default 16): a lock
/// of a transaction with fewer keys is resolved "lite", for its own key only
/// (lock_resolver.go:1208). TiDB's `tikv-client.resolve-lock-lite-threshold`; not
/// configurable here yet.
pub(crate) const RESOLVE_LOCK_LITE_THRESHOLD: u64 = 16;

/// `client-go` `client.MaxWriteExecutionTime` (`20s`, `internal/client/client.go`), applied to
/// `ResolveLock` (single and batch) and `PessimisticRollback` RPCs (`lock_resolver.go:370, 1241, 1311`).
const MAX_WRITE_EXECUTION_TIME_MS: u64 = 20_000;

/// Backoff of a background lock cleanup: client-go gives it its own backoffer of
/// `asyncResolveLockMaxBackoff` = 40 s (lock_resolver.go:48, :586, :1093). Here an attempt
/// budget with about the same total sleep: 2, 4, ..., 256 ms, then 80 × 500 ms ≈ 40.5 s.
pub(crate) const ASYNC_RESOLVE_LOCK_BACKOFF: Backoff = Backoff::no_jitter_backoff(2, 500, 88);

/// Which `ResolveLock` requests settle a transaction met through `lock`: client-go
/// `resolveLock` (lock_resolver.go:1204-1271) for a 2PC transaction, or every key of an
/// async-commit one (`keys`, from its primary; region-wide, see R8 in tidb-rs's
/// specs/D07.1-store/lock-resolver.md).
struct ResolvePlan {
    keys: Vec<Vec<u8>>,
    /// The encountered key, unless it needs no request.
    key: Option<Vec<u8>>,
    /// Resolve `key` alone (`Keys = [l.Key]`) instead of its whole region.
    lite: bool,
}

impl ResolvePlan {
    // glue: client-go resolveLock's lite decision
    // go: client-go txnlock.LockResolver.resolveLock L2
    fn new(lock: &kvrpcpb::LockInfo, keys: Vec<Vec<u8>>, lite: bool) -> ResolvePlan {
        // lock_resolver.go:1208: `resolveLite := lite || l.TxnSize < resolveLockLiteThreshold`
        // (only for a 2PC transaction: async commit resolves every key it recovered).
        let lite = keys.is_empty() && (lite || lock.txn_size < RESOLVE_LOCK_LITE_THRESHOLD);
        // :1210: "The lock has been resolved by getTxnStatusFromLock": CheckTxnStatus on the
        // primary already committed or rolled it back.
        let key = (!(lite && lock.key == lock.primary_lock)).then(|| lock.key.clone());
        ResolvePlan { keys, key, lite }
    }

    /// (key, lite) of each request, in order.
    // glue: client-go resolveLock / resolveAsyncResolveData
    fn requests(&self) -> impl Iterator<Item = (&Vec<u8>, bool)> {
        self.keys
            .iter()
            .map(|k| (k, false))
            .chain(self.key.iter().map(move |k| (k, self.lite)))
    }
}

/// Resolve the locks of a settled transaction in a background task, for a read
/// (client-go: the goroutines of lock_resolver.go:587 and :1094). `keys` are the other keys of
/// an async-commit transaction (empty otherwise); the encountered lock's key is always
/// resolved. The task does not share the read's cleaned regions (client-go passes an empty
/// map, lock_resolver.go:588) and only logs its failure: the read has already moved on, and
/// a later reader resolves again.
///
/// The task is started with `tokio::spawn`, so this must be called from within a Tokio
/// runtime (every client-rust request path is). Unlike client-go there is no
/// `LockResolver.Close` to cancel these tasks; each ends when its backoff runs out (about
/// 40 s at most) or with the runtime.
// glue: client-go `go func() { lr.resolveLock(asyncBo, ...) }()`
fn resolve_in_background(
    lock: &kvrpcpb::LockInfo,
    keys: Vec<Vec<u8>>,
    commit_version: u64,
    lite: bool,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
) {
    let lock_for_log = lock.clone();
    let is_async_commit = !keys.is_empty();
    let plan = ResolvePlan::new(lock, keys, lite);
    tokio::spawn(async move {
        let mut regions = HashSet::new();
        for (k, lite) in plan.requests() {
            // client-go uses a separate unintercepted `asyncBo` for background lock cleanup
            // (`lock_resolver.go:586`, `:1093`) — pass `None` so background cleanup never marks
            // the caller statement's observer.
            if let Err(e) = resolve_lock_with_retry(
                k.into(),
                &lock_for_log,
                commit_version,
                lite,
                is_async_commit,
                pd_client.clone(),
                keyspace,
                ASYNC_RESOLVE_LOCK_BACKOFF,
                &mut regions,
                None,
                None,
                None,
            )
            .await
            {
                info!(
                    lock:% = GoLockDisplay(&lock_for_log),
                    commitTS = commit_version,
                    error:% = e;
                    "failed to resolve lock asynchronously"
                );
                return;
            }
        }
    });
}

// go: client-go txnlock.LockResolver.resolvePessimisticLock L2
/// Roll back one pessimistic lock, leaving the rest of its transaction alone. This is
/// client-go's `resolvePessimisticLock`.
#[allow(clippy::too_many_arguments)]
async fn pessimistic_rollback_lock(
    lock: &kvrpcpb::LockInfo,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    region_backoff: Backoff,
    rpc_target_observer: Option<crate::RpcTargetObserver>,
    rpc_trace_observer: Option<crate::RpcTraceObserver>,
    source_stmt: Option<crate::SourceStmtInfo>,
) -> Result<()> {
    metrics::lock_resolver(LockMetric::QueryResolveLocks);
    if lock.key == lock.primary_lock {
        // The lock is its transaction's primary: the CheckTxnStatus just sent to this very
        // key, with `resolving_pessimistic_lock` set, has already unlocked it if it had
        // expired. If TiKV reported a different primary instead, the lock at this key has
        // been re-acquired by the transaction and is legitimate.
        return Ok(());
    }
    let for_update_ts = if lock.lock_for_update_ts == 0 {
        u64::MAX
    } else {
        lock.lock_for_update_ts
    };
    let mut req = requests::new_pessimistic_rollback_request(
        vec![lock.key.clone()],
        lock.lock_version,
        for_update_ts,
    );
    req.context
        .get_or_insert_with(Default::default)
        .max_execution_duration_ms = MAX_WRITE_EXECUTION_TIME_MS;
    let plan = crate::request::PlanBuilder::new(pd_client, keyspace, req)
        .rpc_target_observer(rpc_target_observer)
        .rpc_trace_observer(rpc_trace_observer)
        .source_stmt(source_stmt)
        .retry_multi_region(region_backoff)
        .extract_error()
        .plan();
    plan.execute().await?;
    Ok(())
}

// go: client-go txnlock.LockResolver.resolveRegionLocks L2
/// Resolve every lock of transaction `start_version` in the region holding `key`, unless that
/// region is already in `clean_regions`. ResolveLock sweeps the whole region, so one successful
/// request per region is enough no matter how many of the transaction's keys point to it.
///
/// `lite`: resolve `key` alone (`ResolveLockRequest.keys = [key]`, client-go
/// lock_resolver.go:1230-1235); the region is then not recorded as clean (:1267).
///
/// `swallow_key_error`: when resolving an async-commit transaction's locks (`resolveRegionLocks`,
/// `lock_resolver.go:1196-1201`), log and ignore `KeyError` responses so remaining regions still
/// resolve cleanly; 2PC `resolveLock` (`:1262-1266`) returns the `KeyError`.
#[allow(clippy::too_many_arguments)]
async fn resolve_lock_with_retry(
    key: &Key,
    lock: &kvrpcpb::LockInfo,
    commit_version: u64,
    lite: bool,
    swallow_key_error: bool,
    pd_client: Arc<impl PdClient>,
    keyspace: Keyspace,
    mut backoff: Backoff,
    clean_regions: &mut HashSet<RegionVerId>,
    rpc_target_observer: Option<crate::RpcTargetObserver>,
    rpc_trace_observer: Option<crate::RpcTraceObserver>,
    source_stmt: Option<crate::SourceStmtInfo>,
) -> Result<()> {
    let start_version = lock.lock_version;
    let is_txn_file = lock.is_txn_file;
    debug!("resolving locks with retry");
    let mut attempt = 0;
    loop {
        attempt += 1;
        debug!(attempt = attempt; "resolving locks attempt");
        let store = pd_client.clone().store_for_key(key).await?;
        let ver_id = store.region_with_leader.ver_id();
        if clean_regions.contains(&ver_id) {
            return Ok(());
        }
        let mut request =
            requests::new_resolve_lock_request(start_version, commit_version, is_txn_file);
        request
            .context
            .get_or_insert_with(Default::default)
            .max_execution_duration_ms = MAX_WRITE_EXECUTION_TIME_MS;
        if lite {
            metrics::lock_resolver(LockMetric::ResolveLockLite);
            request.keys = vec![key.to_vec()];
        }
        metrics::lock_resolver(LockMetric::QueryResolveLocks);
        let plan_builder =
            match crate::request::PlanBuilder::new(pd_client.clone(), keyspace, request)
                .rpc_target_observer(rpc_target_observer.clone())
                .rpc_trace_observer(rpc_trace_observer.clone())
                .source_stmt(source_stmt.clone())
                .single_region_with_store(store.clone())
                .await
            {
                Ok(plan_builder) => plan_builder,
                Err(Error::LeaderNotFound { region }) => {
                    pd_client.invalidate_region_cache(region.clone()).await;
                    backoff
                        .backoff(
                            BackoffType::RegionScheduling,
                            Error::LeaderNotFound { region },
                        )
                        .await?;
                    continue;
                }
                Err(err) => return Err(err),
            };
        let plan = plan_builder.extract_error().plan();
        let sent = async { plan.execute().await.map(|_| ()) };
        // R12: concurrent region-wide resolves of one transaction in one region are sent once
        // (client-go `reqCollapse`; lite requests carry keys and are never collapsed).
        // go: client-go client.reqCollapse.tryCollapseRequest L3
        let result = match pd_client.lock_resolver_state() {
            Some(state) if !lite => state.collapse_resolve(ver_id.id, start_version, sent).await,
            _ => sent.await,
        };
        match result {
            Ok(()) => {
                if !lite {
                    clean_regions.insert(ver_id);
                }
                return Ok(());
            }
            // Retry on region error. `ResolveLockResponse` can have at most 1 error, and
            // the variant now says which kind it is rather than requiring a type test on
            // a popped element.
            Err(Error::MultipleRegionErrors(mut errors)) => match errors.pop() {
                Some(Error::RegionError(e)) => {
                    crate::request::plan::retry_on_region_error(
                        pd_client.clone(),
                        &mut backoff,
                        *e,
                        store.clone(),
                        false,
                        || {},
                    )
                    .await?;
                    continue;
                }
                Some(e) => return Err(e),
                None => unreachable!(),
            },
            Err(Error::MultipleKeyErrors(mut errors)) => match errors.pop() {
                Some(Error::KeyError(key_err)) => {
                    error!(
                        error:% = ResolveLockErrorDisplay {
                            key_err: &key_err,
                            lock,
                        };
                        "resolveLock error"
                    );
                    if swallow_key_error {
                        return Ok(());
                    }
                    return Err(Error::KeyError(key_err));
                }
                Some(e) => return Err(e),
                None => unreachable!(),
            },
            Err(e) if is_grpc_error(&e) => match backoff.next_step(BackoffType::TikvRpc, None) {
                Some(step) => {
                    pd_client.invalidate_region_cache(ver_id.clone()).await;
                    if let Ok(store_id) = store.region_with_leader.get_store_id() {
                        pd_client.invalidate_store_cache(store_id).await;
                    }
                    backoff.finish_step(BackoffType::TikvRpc, step, &e).await;
                    continue;
                }
                None => return Err(backoff.exhausted_for(Some(BackoffType::TikvRpc), e)),
            },
            Err(e) => return Err(e),
        }
    }
}

/// client-go `ResolvedCacheSize` (txnlock/lock_resolver.go:44).
pub const RESOLVED_CACHE_SIZE: usize = 2048;

/// An in-flight lock currently being resolved by a snapshot read (`client-go`
/// `txnlock.ResolvingLock`, `txnkv/txnlock/lock_resolver.go:88-93`).
// go: client-go txnlock.ResolvingLock L1
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvingLock {
    pub txn_id: u64,
    pub lock_txn_id: u64,
    pub key: Vec<u8>,
    pub primary: Vec<u8>,
}

/// The lock-resolution state that client-go keeps per `KVStore`, shared by every request of
/// one cluster client (reached through [`PdClient::lock_resolver_state`]):
///
/// - the settled transaction statuses, `LockResolver.mu.resolved` with its FIFO of
///   [`RESOLVED_CACHE_SIZE`] (txnlock/lock_resolver.go:61-76, `saveResolved` :236,
///   `getResolved` :265) — R6;
/// - the region-wide `ResolveLock` requests in flight, client-go's `resolveRegionSf`
///   singleflight (internal/client/client_collapse.go:82, keyed by region and start_ts),
///   so that concurrent readers of one locked region send one request — R12;
/// - the in-flight snapshot-read lock resolutions, `LockResolver.mu.resolving` /
///   `resolvingConcurrency` (`lock_resolver.go:460-495, 652-669`) for `DATA_LOCK_WAITS`.
#[derive(Default)]
pub struct LockResolverState {
    resolved: std::sync::Mutex<ResolvedCache>,
    in_flight: std::sync::Mutex<HashMap<(u64, u64), InFlight>>,
    resolving: std::sync::Mutex<ResolvingLocksMap>,
}

#[derive(Clone, Debug)]
struct ResolvingLockEntry {
    lock_txn_id: u64,
    key: Vec<u8>,
    primary: Vec<u8>,
}

#[derive(Default)]
struct ResolvingLocksMap {
    resolving: HashMap<u64, Vec<Option<Vec<ResolvingLockEntry>>>>,
    resolving_concurrency: HashMap<u64, usize>,
}

/// The low-resolution timestamp (client-go `GetLowResolutionTimestamp`, pd.go:577): the
/// latest TSO this cluster client has fetched, refreshed by every TSO fetch (`setLastTS` in
/// `GetTimestamp`, pd.go:220). Lock resolution uses it as CheckTxnStatus's `current_ts` and
/// for lock expiry (`IsExpired` / `UntilExpired`, pd.go:206, :514), so resolving a lock costs
/// no PD round trip. A read that fetched no TSO (a max-ts point get) may therefore see a
/// timestamp up to [`LowResolutionTs::MAX_AGE`] old and treat a just-expired lock as live, as
/// client-go does. When none is fresh (or the client keeps none: test doubles), a TSO is
/// fetched, which refreshes it.
pub(crate) async fn low_resolution_timestamp(pd_client: Arc<impl PdClient>) -> Result<Timestamp> {
    if let Some(ts) = pd_client
        .low_resolution_ts()
        .and_then(LowResolutionTs::low_resolution_ts)
    {
        return Ok(ts);
    }
    pd_client.get_timestamp().await
}

type InFlight = futures::future::Shared<futures::future::BoxFuture<'static, bool>>;

#[derive(Default)]
struct ResolvedCache {
    map: HashMap<u64, Arc<TransactionStatus>>,
    order: std::collections::VecDeque<u64>,
}

impl LockResolverState {
    // go: client-go txnlock.LockResolver.getResolved L1
    /// client-go `getResolved`.
    pub fn get_resolved(&self, txn_id: u64) -> Option<Arc<TransactionStatus>> {
        let cache = self.resolved.lock().unwrap_or_else(|e| e.into_inner());
        cache.map.get(&txn_id).cloned()
    }

    // go: client-go txnlock.LockResolver.saveResolved L2
    /// client-go `saveResolved` (lock_resolver.go:236-263): only settled statuses; a second
    /// save of a transaction must agree with the first (`HasSameDeterminedStatus`). As in
    /// client-go v8.5.8 (c3b5079), a violation panics in every build: the cache would
    /// otherwise make reads resolve the transaction's locks both ways.
    ///
    /// What the panic does differs from client-go: there, one in a session goroutine is
    /// recovered by the connection loop (the statement fails), and one in a background
    /// cleanup goroutine kills the process. Here a panic ends only the task it happens in (a
    /// statement's task, or a background cleanup task), so in practice it is "fail loudly";
    /// a build with `panic = "abort"` would turn every one into a process exit.
    ///
    /// The key is the start_ts alone, as in client-go. With API v2 one client may serve
    /// several keyspaces (`api_v2_no_prefix`); if they belong to different TSO keyspace
    /// groups, two transactions can share a start_ts and a legitimate pair of statuses would
    /// trip the conflict panic. tidb-rs uses one keyspace per client.
    pub fn save_resolved(&self, txn_id: u64, status: Arc<TransactionStatus>) {
        if !status.is_determined() {
            error!(
                txnID = txn_id,
                status:% = GoTxnStatusDisplay(&status);
                "unexpected undetermined status saved to cache"
            );
            panic!("unexpected undetermined status saved to cache");
        }
        let mut cache = self.resolved.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(saved) = cache.map.get(&txn_id) {
            if !saved.has_same_determined_status(&status) {
                error!(
                    txnID = txn_id,
                    "existing status":% = GoTxnStatusDisplay(saved),
                    "new status":% = GoTxnStatusDisplay(&status);
                    "unexpected txn status saving to the cache, the existing status is not equal to the new one"
                );
                panic!("unexpected txn status saved to cache with existing different entry");
            }
            return;
        }
        cache.map.insert(txn_id, status);
        cache.order.push_back(txn_id);
        if cache.map.len() > RESOLVED_CACHE_SIZE {
            if let Some(front) = cache.order.pop_front() {
                cache.map.remove(&front);
            }
        }
    }

    // go: client-go client.reqCollapse.collapse L3
    /// Run `send` (a region-wide `ResolveLock` of transaction `start_version` in region
    /// `region_id`) unless the same request is already in flight; then wait for that one
    /// instead (client-go `resolveRegionSf.DoChan`). Only success is shared: if the request
    /// in flight fails, a waiting caller sends its own, so it sees its own error (client-rust
    /// errors are not `Clone`; client-go shares the error).
    pub(crate) async fn collapse_resolve<F>(
        &self,
        region_id: u64,
        start_version: u64,
        send: F,
    ) -> Result<()>
    where
        F: Future<Output = Result<()>>,
    {
        let key = (region_id, start_version);
        // Look up or register in one critical section: two callers must never both become
        // the sender for one key (#6 review).
        let registered = {
            let mut in_flight = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
            match in_flight.get(&key) {
                Some(waiting) => Err(waiting.clone()),
                None => {
                    let (tx, rx) = futures::channel::oneshot::channel::<bool>();
                    let entry: InFlight = rx.map(|r| r.unwrap_or(false)).boxed().shared();
                    in_flight.insert(key, entry.clone());
                    Ok((tx, entry))
                }
            }
        };
        let (tx, entry) = match registered {
            Ok(registered) => registered,
            Err(waiting) => {
                if waiting.await {
                    return Ok(());
                }
                return send.await;
            }
        };
        // Removes this caller's entry even if the future is dropped mid-request; waiters then
        // see a dropped sender (false) and send their own.
        let _guard = InFlightGuard {
            state: self,
            key,
            entry,
        };
        let result = send.await;
        let _ = tx.send(result.is_ok());
        result
    }

    fn entries_from_locks(
        locks: &[kvrpcpb::LockInfo],
        keyspace: Keyspace,
    ) -> Vec<ResolvingLockEntry> {
        locks
            .iter()
            .map(|lock| {
                let key = if matches!(keyspace, Keyspace::Enable { .. }) && lock.key.len() >= 4 {
                    Key::from(lock.key.clone())
                        .truncate_keyspace(keyspace)
                        .into()
                } else {
                    lock.key.clone()
                };
                let primary = if matches!(keyspace, Keyspace::Enable { .. })
                    && lock.primary_lock.len() >= 4
                {
                    Key::from(lock.primary_lock.clone())
                        .truncate_keyspace(keyspace)
                        .into()
                } else {
                    lock.primary_lock.clone()
                };
                ResolvingLockEntry {
                    lock_txn_id: lock.lock_version,
                    key,
                    primary,
                }
            })
            .collect()
    }

    // go: client-go txnlock.LockResolver.RecordResolvingLocks L1
    /// Record locks being resolved by a snapshot read with `caller_start_ts` and return a token
    /// for subsequent [`Self::update_resolving_locks`] / [`Self::resolve_locks_done`] calls.
    pub fn record_resolving_locks(
        &self,
        locks: &[kvrpcpb::LockInfo],
        caller_start_ts: u64,
    ) -> usize {
        self.record_resolving_locks_in_keyspace(locks, caller_start_ts, Keyspace::Disable)
    }

    pub(crate) fn record_resolving_locks_in_keyspace(
        &self,
        locks: &[kvrpcpb::LockInfo],
        caller_start_ts: u64,
        keyspace: Keyspace,
    ) -> usize {
        let entries = Self::entries_from_locks(locks, keyspace);
        let mut guard = self.resolving.lock().unwrap_or_else(|e| e.into_inner());
        let slots = guard.resolving.entry(caller_start_ts).or_default();
        let token = slots.len();
        slots.push(Some(entries));
        *guard
            .resolving_concurrency
            .entry(caller_start_ts)
            .or_insert(0) += 1;
        token
    }

    // go: client-go txnlock.LockResolver.UpdateResolvingLocks L1
    /// Update the locks recorded for `(caller_start_ts, token)` on a subsequent retry iteration.
    pub fn update_resolving_locks(
        &self,
        locks: &[kvrpcpb::LockInfo],
        caller_start_ts: u64,
        token: usize,
    ) {
        self.update_resolving_locks_in_keyspace(locks, caller_start_ts, token, Keyspace::Disable);
    }

    pub(crate) fn update_resolving_locks_in_keyspace(
        &self,
        locks: &[kvrpcpb::LockInfo],
        caller_start_ts: u64,
        token: usize,
        keyspace: Keyspace,
    ) {
        let entries = Self::entries_from_locks(locks, keyspace);
        let mut guard = self.resolving.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slots) = guard.resolving.get_mut(&caller_start_ts) {
            if let Some(slot) = slots.get_mut(token) {
                *slot = Some(entries);
            }
        }
    }

    // go: client-go txnlock.LockResolver.ResolveLocksDone L1
    /// Clear the locks recorded for `(caller_start_ts, token)` once the read finishes or aborts.
    pub fn resolve_locks_done(&self, caller_start_ts: u64, token: usize) {
        let mut guard = self.resolving.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slots) = guard.resolving.get_mut(&caller_start_ts) {
            if let Some(slot) = slots.get_mut(token) {
                *slot = None;
            }
        }
        if let Some(count) = guard.resolving_concurrency.get_mut(&caller_start_ts) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                guard.resolving.remove(&caller_start_ts);
                guard.resolving_concurrency.remove(&caller_start_ts);
            }
        }
    }

    // go: client-go txnlock.LockResolver.Resolving L1
    /// Return a snapshot of all locks currently being resolved by snapshot reads on this client.
    pub fn resolving(&self) -> Vec<ResolvingLock> {
        let guard = self.resolving.lock().unwrap_or_else(|e| e.into_inner());
        let mut result = Vec::new();
        for (&txn_id, slots) in &guard.resolving {
            for slot in slots.iter().flatten() {
                for entry in slot {
                    result.push(ResolvingLock {
                        txn_id,
                        lock_txn_id: entry.lock_txn_id,
                        key: entry.key.clone(),
                        primary: entry.primary.clone(),
                    });
                }
            }
        }
        result
    }
}

/// RAII guard mirroring `client-go`'s `RecordResolvingLocks` / `UpdateResolvingLocks` /
/// `defer ResolveLocksDone` across an entire snapshot read retry loop (including backoff sleeps),
/// ensuring future cancellation or panic never leaks entries in [`LockResolverState`].
pub(crate) struct ResolvingLocksGuard<PdC: PdClient> {
    pd_client: Arc<PdC>,
    recorded: Option<(u64, usize)>,
}

impl<PdC: PdClient> ResolvingLocksGuard<PdC> {
    pub(crate) fn new(pd_client: Arc<PdC>) -> Self {
        Self {
            pd_client,
            recorded: None,
        }
    }

    pub(crate) fn record_or_update(
        &mut self,
        caller_start_ts: u64,
        locks: &[kvrpcpb::LockInfo],
        keyspace: Keyspace,
    ) {
        let Some(state) = self.pd_client.lock_resolver_state() else {
            return;
        };
        match self.recorded {
            None => {
                let token =
                    state.record_resolving_locks_in_keyspace(locks, caller_start_ts, keyspace);
                self.recorded = Some((caller_start_ts, token));
            }
            Some((recorded_ts, token)) => {
                state.update_resolving_locks_in_keyspace(locks, recorded_ts, token, keyspace);
            }
        }
    }
}

impl<PdC: PdClient> Drop for ResolvingLocksGuard<PdC> {
    fn drop(&mut self) {
        if let Some((caller_start_ts, token)) = self.recorded.take() {
            if let Some(state) = self.pd_client.lock_resolver_state() {
                state.resolve_locks_done(caller_start_ts, token);
            }
        }
    }
}

struct InFlightGuard<'a> {
    state: &'a LockResolverState,
    key: (u64, u64),
    /// This caller's entry: removed only if it is still the one in the map.
    entry: InFlight,
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        let mut in_flight = self
            .state
            .in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if in_flight
            .get(&self.key)
            .is_some_and(|e| e.ptr_eq(&self.entry))
        {
            in_flight.remove(&self.key);
        }
    }
}

#[derive(Default, Clone)]
pub struct ResolveLocksContext {
    // Record the status of each transaction.
    pub(crate) resolved: Arc<RwLock<HashMap<u64, Arc<TransactionStatus>>>>,
    pub(crate) clean_regions: Arc<RwLock<HashMap<u64, HashSet<RegionVerId>>>>,
}

#[derive(Clone, Copy, Debug)]
pub struct ResolveLocksOptions {
    pub async_commit_only: bool,
    pub batch_size: u32,
}

impl Default for ResolveLocksOptions {
    fn default() -> Self {
        Self {
            async_commit_only: false,
            batch_size: 1024,
        }
    }
}

impl ResolveLocksContext {
    pub async fn get_resolved(&self, txn_id: u64) -> Option<Arc<TransactionStatus>> {
        self.resolved.read().await.get(&txn_id).cloned()
    }

    pub async fn save_resolved(&mut self, txn_id: u64, txn_status: Arc<TransactionStatus>) {
        self.resolved.write().await.insert(txn_id, txn_status);
    }

    pub async fn is_region_cleaned(&self, txn_id: u64, region: &RegionVerId) -> bool {
        self.clean_regions
            .read()
            .await
            .get(&txn_id)
            .map(|regions| regions.contains(region))
            .unwrap_or(false)
    }

    pub async fn save_cleaned_region(&mut self, txn_id: u64, region: RegionVerId) {
        self.clean_regions
            .write()
            .await
            .entry(txn_id)
            .or_insert_with(HashSet::new)
            .insert(region);
    }
}

pub struct LockResolver {
    ctx: ResolveLocksContext,
    /// Region-error retries of the resolver's requests (default [`DEFAULT_REGION_BACKOFF`]).
    region_backoff: Backoff,
    /// Optional per-attempt RPC target observer inherited from synchronous caller paths.
    rpc_target_observer: Option<crate::RpcTargetObserver>,
    /// Optional per-attempt RPC trace observer inherited from synchronous caller paths.
    rpc_trace_observer: Option<crate::RpcTraceObserver>,
    /// Optional `Context.source_stmt` metadata inherited from synchronous caller paths.
    source_stmt: Option<crate::SourceStmtInfo>,
}

impl LockResolver {
    // go: client-go txnlock.NewLockResolver L3
    pub fn new(ctx: ResolveLocksContext) -> Self {
        Self {
            ctx,
            region_backoff: DEFAULT_REGION_BACKOFF,
            rpc_target_observer: None,
            rpc_trace_observer: None,
            source_stmt: None,
        }
    }

    /// Retry the resolver's requests (CheckTxnStatus, CheckSecondaryLocks,
    /// PessimisticRollback) on region errors with `backoff`: a reader passes its own
    /// `RetryOptions::region_backoff`, as client-go resolves with the read's `Backoffer`.
    #[must_use]
    pub fn with_region_backoff(mut self, backoff: Backoff) -> Self {
        self.region_backoff = backoff;
        self
    }

    /// Attach an opt-in per-attempt [`RpcTargetObserver`](crate::RpcTargetObserver) for
    /// synchronous lock-resolution RPCs (`CheckTxnStatus`, `CheckSecondaryLocks`,
    /// `PessimisticRollback`, `BatchResolveLock`).
    #[must_use]
    pub fn with_rpc_target_observer(mut self, observer: Option<crate::RpcTargetObserver>) -> Self {
        self.rpc_target_observer = observer;
        self
    }

    /// Attach an opt-in per-attempt [`RpcTraceObserver`](crate::RpcTraceObserver) for
    /// synchronous lock-resolution RPCs (`CheckTxnStatus`, `CheckSecondaryLocks`,
    /// `PessimisticRollback`, `BatchResolveLock`).
    #[must_use]
    pub fn with_rpc_trace_observer(mut self, observer: Option<crate::RpcTraceObserver>) -> Self {
        self.rpc_trace_observer = observer;
        self
    }

    /// Attach optional [`SourceStmtInfo`](crate::SourceStmtInfo) for synchronous
    /// lock-resolution RPCs (`CheckTxnStatus`, `CheckSecondaryLocks`, `PessimisticRollback`,
    /// `BatchResolveLock`).
    #[must_use]
    pub fn with_source_stmt(mut self, info: Option<crate::SourceStmtInfo>) -> Self {
        self.source_stmt = info;
        self
    }

    /// Decide what `resolve_locks` has to do about `lock`: query its transaction's status and,
    /// for an expired async-commit transaction, recover that status from the secondary locks.
    /// This is the per-lock decision of client-go's `LockResolver.resolveLocks`.
    async fn action_for_lock(
        &mut self,
        lock: &kvrpcpb::LockInfo,
        caller_start_ts: u64,
        current_ts: u64,
        pd_client: Arc<impl PdClient>,
        keyspace: Keyspace,
    ) -> Result<LockAction> {
        let status = match self
            .get_txn_status_from_lock(
                // client-go: the reader's `bo` with `BoTxnNotFound` (lock_resolver.go
                // getTxnStatusFromLock). With the default `region_backoff` this is
                // `DEFAULT_REGION_BACKOFF`, the same 2/500 ms × 10 as `OPTIMISTIC_BACKOFF`.
                self.region_backoff.clone(),
                lock,
                caller_start_ts,
                current_ts,
                false,
                pd_client.clone(),
                keyspace,
            )
            .await
        {
            Ok(status) => status,
            Err(Error::KeyError(key_err))
                if key_err.primary_mismatch.is_some() && is_pessimistic(lock) =>
            {
                // The encountered pessimistic lock points at a stale primary: the transaction
                // changed its primary after writing this lock (pingcap/tidb#42937). Roll back
                // only this stale lock — the transaction itself may still be alive, and a
                // region-wide ResolveLock could roll back its other, legitimate locks.
                pessimistic_rollback_lock(
                    lock,
                    pd_client,
                    keyspace,
                    self.region_backoff.clone(),
                    self.rpc_target_observer.clone(),
                    self.rpc_trace_observer.clone(),
                    self.source_stmt.clone(),
                )
                .await?;
                // client-go goes on with the zero `TxnStatus{}` (lock_resolver.go:533), which
                // `IsRolledBack`: a read ignores the transaction (lock_resolver.go:624).
                return Ok(LockAction::Done {
                    read: ReadVerdict::Ignore,
                });
            }
            Err(err) => return Err(err),
        };

        // go: client-go txnlock.LockResolver.resolveAsyncCommitLock L2
        let primary_lock = match &status.kind {
            TransactionStatusKind::Locked(_, primary_lock)
                if status.is_expired && primary_lock.use_async_commit =>
            {
                primary_lock
            }
            TransactionStatusKind::Locked(..) => {
                return Ok(LockAction::from_status(&status, caller_start_ts))
            }
            _ if is_pessimistic(lock) => {
                // The primary named by this pessimistic lock is gone, but that does not settle
                // the transaction's fate: when resolving a pessimistic lock TiKV deliberately
                // writes no rollback record (`LockNotExistDoNothing`,
                // `TtlExpirePessimisticRollback`), because a pessimistic transaction may have
                // moved its primary and still be alive. Whatever the answer, only the
                // encountered lock itself may be removed — a region-wide ResolveLock could roll
                // back the transaction's legitimate locks, prewrite locks included. Pessimistic
                // locks never block reads, so nothing else is waiting on this region either.
                pessimistic_rollback_lock(
                    lock,
                    pd_client,
                    keyspace,
                    self.region_backoff.clone(),
                    self.rpc_target_observer.clone(),
                    self.rpc_trace_observer.clone(),
                    self.source_stmt.clone(),
                )
                .await?;
                // lock_resolver.go:571 then :624 with the status as answered.
                return Ok(LockAction::Done {
                    read: ReadVerdict::of(&status, caller_start_ts),
                });
            }
            _ => return Ok(LockAction::from_status(&status, caller_start_ts)),
        };

        // TiKV will not roll back an expired async-commit primary: the transaction's decision
        // has to be recovered from its secondaries instead.
        metrics::lock_resolver(LockMetric::ResolveAsyncCommit);
        let secondary_status = self
            .check_all_secondaries(
                pd_client.clone(),
                keyspace,
                primary_lock.secondaries.clone(),
                lock.lock_version,
            )
            .await?;
        if secondary_status.fallback_2pc {
            // A secondary fell back to plain 2PC, so the primary decides after all. Ask again,
            // this time letting TiKV roll back the expired primary.
            let status = self
                .get_txn_status_from_lock(
                    self.region_backoff.clone(),
                    lock,
                    caller_start_ts,
                    current_ts,
                    true,
                    pd_client,
                    keyspace,
                )
                .await?;
            return Ok(LockAction::from_status(&status, caller_start_ts));
        }

        let commit_version =
            secondary_status.resolved_commit_version(primary_lock.min_commit_ts)?;
        // The recovered status is final: cache it so further locks of this transaction skip
        // the recovery, as client-go's `resolveAsyncCommitLock` does with `saveResolved`.
        let recovered = Arc::new(TransactionStatus::from_commit_version(commit_version));
        let read = ReadVerdict::of(&recovered, caller_start_ts);
        self.ctx
            .save_resolved(lock.lock_version, recovered.clone())
            .await;
        if let Some(state) = pd_client.lock_resolver_state() {
            state.save_resolved(lock.lock_version, recovered);
        }
        // Every lock of the transaction is resolved, not only the encountered one.
        let mut keys = primary_lock.secondaries.clone();
        keys.push(primary_lock.key.clone());
        Ok(LockAction::Resolve {
            commit_version,
            keys,
            read,
        })
    }

    // go: client-go txnlock.LockResolver.BatchResolveLocks L2
    /// _Cleanup_ the given locks. Returns whether all the given locks are resolved.
    ///
    /// Note: Will rollback RUNNING transactions. ONLY use in GC.
    pub async fn cleanup_locks(
        &mut self,
        store: RegionStore,
        locks: Vec<kvrpcpb::LockInfo>,
        pd_client: Arc<impl PdClient>, // TODO: make pd_client a member of LockResolver
        keyspace: Keyspace,
    ) -> Result<()> {
        // Defense in depth: CleanupLocks::execute refuses these before its filters,
        // but this entry point is public within the crate.
        reject_shared_locks(&locks)?;
        if locks.is_empty() {
            return Ok(());
        }

        fail_point!("before-cleanup-locks", |_| { Ok(()) });

        let region = store.region_with_leader.ver_id();

        let mut txn_infos = HashMap::new();
        for l in locks {
            let txn_id = l.lock_version;
            if txn_infos.contains_key(&txn_id) || self.ctx.is_region_cleaned(txn_id, &region).await
            {
                continue;
            }
            metrics::lock_resolver(LockMetric::Expired);

            let l_is_pessimistic = is_pessimistic(&l);
            // Use currentTS = math.MaxUint64 means rollback the txn, no matter the lock is expired or not!
            let mut status = match self
                .check_txn_status(
                    pd_client.clone(),
                    keyspace,
                    txn_id,
                    l.primary_lock.clone(),
                    0,
                    u64::MAX,
                    true,
                    false,
                    l_is_pessimistic,
                    l.is_txn_file,
                )
                .await
            {
                Ok(status) => status,
                Err(Error::KeyError(key_err))
                    if key_err.primary_mismatch.is_some() && l_is_pessimistic =>
                {
                    pessimistic_rollback_lock(
                        &l,
                        pd_client.clone(),
                        keyspace,
                        self.region_backoff.clone(),
                        self.rpc_target_observer.clone(),
                        self.rpc_trace_observer.clone(),
                        self.source_stmt.clone(),
                    )
                    .await?;
                    continue;
                }
                Err(err) => return Err(err),
            };

            if l_is_pessimistic {
                // Pessimistic locks may point at a stale primary (pingcap/tidb#42937), so their
                // state cannot be placed in batch `txn_infos`; roll back only this lock after
                // checking txn status (`pingcap/tidb#45134`, `lock_resolver.go:307-322`).
                pessimistic_rollback_lock(
                    &l,
                    pd_client.clone(),
                    keyspace,
                    self.region_backoff.clone(),
                    self.rpc_target_observer.clone(),
                    self.rpc_trace_observer.clone(),
                    self.source_stmt.clone(),
                )
                .await?;
                continue;
            }

            // If the transaction uses async commit, check_txn_status will reject rolling back the primary lock.
            // Then we need to check the secondary locks to determine the final status of the transaction.
            if let TransactionStatusKind::Locked(_, lock_info) = &status.kind {
                if lock_info.use_async_commit {
                    metrics::lock_resolver(LockMetric::ResolveAsyncCommit);
                    let secondary_status = self
                        .check_all_secondaries(
                            pd_client.clone(),
                            keyspace,
                            lock_info.secondaries.clone(),
                            txn_id,
                        )
                        .await?;
                    debug!(
                        txn_id = txn_id,
                        commit_ts:? = secondary_status.commit_ts,
                        min_commit_version = secondary_status.min_commit_ts,
                        fallback_2pc = secondary_status.fallback_2pc;
                        "secondary status"
                    );

                    if secondary_status.fallback_2pc {
                        debug!(txn_id = txn_id; "fallback to 2pc, check_txn_status again");
                        status = self
                            .check_txn_status(
                                pd_client.clone(),
                                keyspace,
                                txn_id,
                                l.primary_lock,
                                0,
                                u64::MAX,
                                true,
                                true,
                                l_is_pessimistic,
                                l.is_txn_file,
                            )
                            .await?;
                    } else {
                        let commit_ts =
                            secondary_status.resolved_commit_version(lock_info.min_commit_ts)?;
                        txn_infos.insert(txn_id, (commit_ts, l.is_txn_file));
                        continue;
                    }
                }
            }

            match &status.kind {
                TransactionStatusKind::Locked(_, lock_info) => {
                    error!(
                        txn_id = txn_id;
                        "cleanup_locks fail to clean locks, this result is not expected"
                    );
                    return Err(Error::ResolveLockError(vec![lock_info.clone()]));
                }
                TransactionStatusKind::Committed(ts) => {
                    txn_infos.insert(txn_id, (ts.version(), l.is_txn_file))
                }
                TransactionStatusKind::RolledBack => txn_infos.insert(txn_id, (0, l.is_txn_file)),
            };
        }

        if txn_infos.is_empty() {
            return Ok(());
        }

        debug!(
            region:? = store.region_with_leader.ver_id(),
            txn:? = txn_infos;
            "batch resolve locks"
        );
        let mut txn_ids = Vec::with_capacity(txn_infos.len());
        let mut txn_info_vec = Vec::with_capacity(txn_infos.len());
        for (txn_id, (commit_ts, is_txn_file)) in txn_infos.into_iter() {
            txn_ids.push(txn_id);
            let mut txn_info = TxnInfo::default();
            txn_info.txn = txn_id;
            txn_info.status = commit_ts;
            txn_info.is_txn_file = is_txn_file;
            txn_info_vec.push(txn_info);
        }
        let cleaned_region = self
            .batch_resolve_locks(pd_client.clone(), keyspace, store.clone(), txn_info_vec)
            .await?;
        for txn_id in txn_ids {
            self.ctx
                .save_cleaned_region(txn_id, cleaned_region.clone())
                .await;
        }

        Ok(())
    }

    // go: client-go txnlock.LockResolver.getTxnStatus L2
    #[allow(clippy::too_many_arguments)]
    pub async fn check_txn_status(
        &mut self,
        pd_client: Arc<impl PdClient>,
        keyspace: Keyspace,
        txn_id: u64,
        primary: Vec<u8>,
        caller_start_ts: u64,
        current_ts: u64,
        rollback_if_not_exist: bool,
        force_sync_commit: bool,
        resolving_pessimistic_lock: bool,
        is_txn_file: bool,
    ) -> Result<Arc<TransactionStatus>> {
        if let Some(txn_status) = self.ctx.get_resolved(txn_id).await {
            return Ok(txn_status);
        }
        // R6: the cluster client's cache, shared across requests (client-go `getResolved`).
        if let Some(txn_status) = pd_client
            .lock_resolver_state()
            .and_then(|state| state.get_resolved(txn_id))
        {
            return Ok(txn_status);
        }

        // CheckTxnStatus may meet the following cases:
        // 1. LOCK
        // 1.1 Lock expired -- orphan lock, fail to update TTL, crash recovery etc.
        // 1.2 Lock TTL -- active transaction holding the lock.
        // 2. NO LOCK
        // 2.1 Txn Committed
        // 2.2 Txn Rollbacked -- rollback itself, rollback by others, GC tomb etc.
        // 2.3 No lock -- pessimistic lock rollback, concurrence prewrite.
        metrics::lock_resolver(LockMetric::QueryTxnStatus);
        let req = new_check_txn_status_request(
            primary,
            txn_id,
            caller_start_ts,
            current_ts,
            rollback_if_not_exist,
            force_sync_commit,
            resolving_pessimistic_lock,
            is_txn_file,
        );
        let plan = crate::request::PlanBuilder::new(pd_client.clone(), keyspace, req)
            .rpc_target_observer(self.rpc_target_observer.clone())
            .rpc_trace_observer(self.rpc_trace_observer.clone())
            .source_stmt(self.source_stmt.clone())
            .retry_multi_region(self.region_backoff.clone())
            .merge(CollectSingle)
            .extract_error()
            .post_process_default()
            .plan();
        let mut status: TransactionStatus = match plan.execute().await {
            Ok(status) => status,
            // Response key errors now reach us under exactly one variant, whichever
            // shape the plan has: `single_shard_handler` and `ExtractError` both produce
            // `MultipleKeyErrors`. Before the variants were split this arm had to accept
            // two, because a collapsing merge decided which one surfaced — and matching
            // only one left the lock-resolution heal path (`rollback_if_not_exist` after
            // TTL expiry in `get_txn_status_from_lock`) unreachable, so an orphaned
            // secondary lock poisoned its key forever.
            Err(Error::MultipleKeyErrors(mut errors)) => {
                match errors.pop() {
                    Some(Error::KeyError(key_err)) => {
                        if let Some(txn_not_found) = key_err.txn_not_found {
                            return Err(Error::TxnNotFound(txn_not_found));
                        }
                        // A PrimaryMismatch error propagates to `resolve_locks`, which rolls
                        // back the stale pessimistic lock it was reported for.
                        return Err(Error::KeyError(key_err));
                    }
                    Some(err) => return Err(err),
                    None => unreachable!(),
                }
            }
            Err(err) => return Err(err),
        };

        // client-go `IsExpired` on the low-resolution timestamp (lock_resolver.go:537).
        let current = low_resolution_timestamp(pd_client.clone()).await?;
        status.check_ttl(current);
        match status.kind {
            TransactionStatusKind::Committed(_) => {
                metrics::lock_resolver(LockMetric::QueryTxnStatusCommitted)
            }
            TransactionStatusKind::RolledBack => {
                metrics::lock_resolver(LockMetric::QueryTxnStatusRolledBack)
            }
            TransactionStatusKind::Locked(..) => {}
        }
        let res = Arc::new(status);
        if res.is_cacheable() {
            self.ctx.save_resolved(txn_id, res.clone()).await;
            if let Some(state) = pd_client.lock_resolver_state() {
                state.save_resolved(txn_id, res.clone());
            }
        }
        Ok(res)
    }

    // go: client-go txnlock.LockResolver.checkAllSecondaries L2
    // go: client-go txnlock.LockResolver.checkSecondaries L2
    async fn check_all_secondaries(
        &mut self,
        pd_client: Arc<impl PdClient>,
        keyspace: Keyspace,
        keys: Vec<Vec<u8>>,
        txn_id: u64,
    ) -> Result<SecondaryLocksStatus> {
        metrics::lock_resolver(LockMetric::QueryCheckSecondaryLocks);
        let req = new_check_secondary_locks_request(keys, txn_id);
        let plan = crate::request::PlanBuilder::new(pd_client.clone(), keyspace, req)
            .rpc_target_observer(self.rpc_target_observer.clone())
            .rpc_trace_observer(self.rpc_trace_observer.clone())
            .source_stmt(self.source_stmt.clone())
            .preserve_shard()
            .retry_multi_region(self.region_backoff.clone())
            .extract_error()
            .merge(CollectSecondaryLocks {
                start_version: txn_id,
            })
            .plan();
        plan.execute().await
    }

    async fn batch_resolve_locks(
        &mut self,
        pd_client: Arc<impl PdClient>,
        keyspace: Keyspace,
        store: RegionStore,
        txn_infos: Vec<TxnInfo>,
    ) -> Result<RegionVerId> {
        let ver_id = store.region_with_leader.ver_id();
        metrics::lock_resolver(LockMetric::BatchResolve);
        let mut request = requests::new_batch_resolve_lock_request(txn_infos.clone());
        request
            .context
            .get_or_insert_with(Default::default)
            .max_execution_duration_ms = MAX_WRITE_EXECUTION_TIME_MS;
        let plan = crate::request::PlanBuilder::new(pd_client.clone(), keyspace, request)
            .rpc_target_observer(self.rpc_target_observer.clone())
            .rpc_trace_observer(self.rpc_trace_observer.clone())
            .source_stmt(self.source_stmt.clone())
            .single_region_with_store(store.clone())
            .await?
            .extract_error()
            .plan();
        let _ = plan.execute().await?;
        Ok(ver_id)
    }

    // go: client-go txnlock.LockResolver.getTxnStatusFromLock L2
    #[allow(clippy::too_many_arguments)]
    async fn get_txn_status_from_lock(
        &mut self,
        mut backoff: Backoff,
        lock: &kvrpcpb::LockInfo,
        caller_start_ts: u64,
        current_ts: u64,
        force_sync_commit: bool,
        pd_client: Arc<impl PdClient>,
        keyspace: Keyspace,
    ) -> Result<Arc<TransactionStatus>> {
        let current_ts = if lock.lock_ttl == 0 {
            // NOTE: lock_ttl = 0 is a special protocol!!!
            // When the pessimistic txn prewrite meets locks of a txn, it should resolve the lock **unconditionally**.
            // In this case, TiKV use lock TTL = 0 to notify client, and client should resolve the lock!
            // Set current_ts to max uint64 to make the lock expired.
            u64::MAX
        } else {
            current_ts
        };

        let mut rollback_if_not_exist = false;
        loop {
            match self
                .check_txn_status(
                    pd_client.clone(),
                    keyspace,
                    lock.lock_version,
                    lock.primary_lock.clone(),
                    caller_start_ts,
                    current_ts,
                    rollback_if_not_exist,
                    force_sync_commit,
                    is_pessimistic(lock),
                    lock.is_txn_file,
                )
                .await
            {
                Ok(status) => return Ok(status),
                Err(Error::TxnNotFound(txn_not_found)) => {
                    // client-go `UntilExpired` on the low-resolution timestamp (:748).
                    let current = low_resolution_timestamp(pd_client.clone()).await?;
                    if lock_until_expired_ms(lock.lock_version, lock.lock_ttl, current) <= 0 {
                        warn!(
                            CallerStartTs = caller_start_ts,
                            "lock str":% = GoLockDisplay(lock),
                            status = "ttl:0 commit_ts:0 action: NoAction";
                            "lock txn not found, lock has expired"
                        );
                        rollback_if_not_exist = true;
                        continue;
                    } else if is_pessimistic(lock) {
                        let status = TransactionStatus {
                            kind: TransactionStatusKind::Locked(lock.lock_ttl, lock.clone()),
                            action: kvrpcpb::Action::NoAction,
                            is_expired: false,
                            unknown_action: None,
                        };
                        return Ok(Arc::new(status));
                    }

                    backoff
                        .backoff(BackoffType::TxnNotFound, Error::TxnNotFound(txn_not_found))
                        .await?;
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
    }
}

/// Unlocked pairs collected from a partial `BatchGetResponse` together with the locked keys that
/// still need to be retried after lock resolution.
pub struct PartialBatchGet {
    pub kept_pairs: Vec<kvrpcpb::KvPair>,
    pub locked_keys: Vec<Vec<u8>>,
}

// go: client-go txnlock.ExtractLockFromKeyErr L3
pub trait HasLocks {
    fn take_locks(&mut self) -> Vec<kvrpcpb::LockInfo> {
        Vec::new()
    }

    /// Extract locks and, for `BatchGetResponse` without a response-level `error`, also
    /// partition out already-unlocked pairs and the subset of locked keys to retry.
    fn take_locks_with_batch_get_partial(
        &mut self,
    ) -> (Vec<kvrpcpb::LockInfo>, Option<PartialBatchGet>) {
        (self.take_locks(), None)
    }

    /// Prepend previously collected unlocked pairs onto a final `BatchGetResponse`.
    fn prepend_batch_get_pairs(&mut self, _pairs: Vec<kvrpcpb::KvPair>) {}
}

// Return duration in milliseconds until lock expired.
// If the lock has expired, return a negative value.
// go: client-go oracles.pdOracle.UntilExpired L2
pub fn lock_until_expired_ms(lock_version: u64, ttl: u64, current: Timestamp) -> i64 {
    Timestamp::from_version(lock_version).physical + ttl as i64 - current.physical
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use fail::FailScenario;
    use serial_test::serial;

    use super::*;
    use crate::mock::MockKvClient;
    use crate::mock::MockPdClient;
    use crate::proto::errorpb;
    use crate::proto::metapb;
    use crate::region::RegionWithLeader;
    use crate::request::EncodeKeyspace;
    use crate::request::KeyMode;
    use crate::Key;

    /// A transaction ID whose lock is always expired under the mock PD clock:
    /// `Timestamp::from_version` casts the version to `i64` before shifting, so
    /// `u64::MAX` yields a physical time of -1 (production timestamp arithmetic, not
    /// mock behavior), while `MockPdClient::get_timestamp` stands at physical 0 —
    /// any positive TTL has therefore already lapsed.
    const EXPIRED_TXN_VERSION: u64 = u64::MAX;

    /// The async-commit recovery tests place these on both sides of the mock region
    /// boundary (`MockPdClient::region1` ends at `[10]`), so a full recovery must
    /// resolve two regions.
    const PRIMARY_KEY: &[u8] = &[1]; // mock region 1
    const SECONDARY_KEY: &[u8] = &[11]; // mock region 2

    fn encoded(key: &[u8], keyspace: Keyspace) -> Vec<u8> {
        Key::from(key.to_vec())
            .encode_keyspace(keyspace, KeyMode::Txn)
            .into()
    }

    /// The primary lock of an expired async-commit transaction — the shape returned
    /// by `CheckTxnStatus` and encountered by readers.
    fn async_commit_primary_lock(
        primary_key: &[u8],
        min_commit_ts: u64,
        secondaries: Vec<Vec<u8>>,
    ) -> kvrpcpb::LockInfo {
        kvrpcpb::LockInfo {
            key: primary_key.to_vec(),
            primary_lock: primary_key.to_vec(),
            lock_version: EXPIRED_TXN_VERSION,
            lock_ttl: 1,
            min_commit_ts,
            use_async_commit: true,
            secondaries,
            // Not lite: these tests count region-wide ResolveLock requests (R5 tests the
            // lite mode separately).
            txn_size: 100,
            ..Default::default()
        }
    }

    /// A `CheckTxnStatusResponse` reporting the transaction still locked by `primary`.
    fn still_locked_response(primary: kvrpcpb::LockInfo) -> kvrpcpb::CheckTxnStatusResponse {
        kvrpcpb::CheckTxnStatusResponse {
            lock_ttl: 1,
            lock_info: Some(primary),
            action: kvrpcpb::Action::NoAction as i32,
            ..Default::default()
        }
    }

    /// A still-live async-commit secondary lock.
    fn async_commit_secondary_lock(key: &[u8], min_commit_ts: u64) -> kvrpcpb::LockInfo {
        kvrpcpb::LockInfo {
            key: key.to_vec(),
            lock_version: EXPIRED_TXN_VERSION,
            min_commit_ts,
            use_async_commit: true,
            ..Default::default()
        }
    }

    /// A secondary lock that fell back from async commit to plain 2PC.
    fn fallback_2pc_secondary_lock(key: &[u8]) -> kvrpcpb::LockInfo {
        kvrpcpb::LockInfo {
            key: key.to_vec(),
            lock_version: EXPIRED_TXN_VERSION,
            use_async_commit: false,
            ..Default::default()
        }
    }

    #[test]
    fn shared_lock_wrappers_are_refused_members_are_not() {
        let plain = kvrpcpb::LockInfo {
            key: b"k1".to_vec(),
            lock_version: 7,
            ..Default::default()
        };
        assert!(reject_shared_locks(std::slice::from_ref(&plain)).is_ok());

        // A wrapper: key/lock_version deliberately unset per the contract — resolving
        // it would check transaction 0. Must be refused, not resolved or filtered.
        let wrapper = kvrpcpb::LockInfo {
            shared_lock_infos: vec![kvrpcpb::LockInfo {
                key: b"k2".to_vec(),
                lock_version: 8,
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(reject_shared_locks(&[plain.clone(), wrapper]).is_err());

        // Also refused when only the op marks it a wrapper (empty member list).
        let by_op = kvrpcpb::LockInfo {
            lock_type: kvrpcpb::Op::SharedLock as i32,
            ..Default::default()
        };
        assert!(reject_shared_locks(&[by_op]).is_err());

        // A member: the pessimistic lock of one holder, resolved like any pessimistic lock
        // (client-go `IsShared` is only `Op_SharedLock`; `IsPessimistic` covers this one).
        let member = kvrpcpb::LockInfo {
            key: b"k2".to_vec(),
            lock_version: 8,
            lock_type: kvrpcpb::Op::SharedPessimisticLock as i32,
            ..Default::default()
        };
        assert!(reject_shared_locks(std::slice::from_ref(&member)).is_ok());
        assert!(is_pessimistic(&member));

        // The coprocessor expands a wrapper into its members.
        let wrapper = kvrpcpb::LockInfo {
            lock_type: kvrpcpb::Op::SharedLock as i32,
            shared_lock_infos: vec![member.clone(), plain.clone()],
            ..Default::default()
        };
        assert_eq!(expand_shared_lock(wrapper), vec![member, plain.clone()]);
        assert_eq!(expand_shared_lock(plain.clone()), vec![plain]);
    }

    // go: client-go txnlock.LockResolver.resolveLocks L2
    //
    // Verifies `resolve_locks_impl` refuses a `SharedLock` wrapper before dispatching any
    // TiKV RPC, while resolving an extracted `SharedPessimisticLock` member normally.
    #[tokio::test]
    #[serial]
    async fn resolve_locks_impl_refuses_shared_lock_wrapper_and_resolves_member() {
        let member = kvrpcpb::LockInfo {
            key: vec![2],
            primary_lock: vec![1],
            lock_version: 8,
            lock_ttl: 100,
            lock_type: kvrpcpb::Op::SharedPessimisticLock as i32,
            ..Default::default()
        };
        let wrapper = kvrpcpb::LockInfo {
            key: vec![2],
            lock_type: kvrpcpb::Op::SharedLock as i32,
            shared_lock_infos: vec![member.clone()],
            ..Default::default()
        };

        let dispatched = Arc::new(AtomicUsize::new(0));
        let dispatched_hook = dispatched.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                dispatched_hook.fetch_add(1, Ordering::SeqCst);
                if let Some(req) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    assert_eq!(req.lock_ts, 8);
                    assert_eq!(req.primary_key, vec![1]);
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 0,
                        lock_ttl: 0,
                        action: kvrpcpb::Action::TtlExpireRollback as i32,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::PessimisticRollbackRequest>() {
                    assert_eq!(req.start_version, 8);
                    assert_eq!(req.keys, vec![vec![2]]);
                    return Ok(
                        Box::<kvrpcpb::PessimisticRollbackResponse>::default() as Box<dyn Any>
                    );
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));

        // Direct wrapper resolution must fail immediately with zero RPCs dispatched.
        let err = resolve_locks_impl(
            vec![wrapper],
            Timestamp::from_version(20),
            client.clone(),
            Keyspace::Disable,
            false,
            false,
            DEFAULT_REGION_BACKOFF,
            None,
            None,
            None,
        )
        .await
        .expect_err("shared lock wrapper must be rejected by resolve_locks_impl");
        assert!(
            err.to_string().contains("shared lock"),
            "unexpected error message: {err}"
        );
        assert_eq!(dispatched.load(Ordering::SeqCst), 0);

        // Resolving the extracted `SharedPessimisticLock` member succeeds normally.
        let res = resolve_locks_impl(
            vec![member],
            Timestamp::from_version(20),
            client,
            Keyspace::Disable,
            false,
            false,
            DEFAULT_REGION_BACKOFF,
            None,
            None,
            None,
        )
        .await
        .expect("extracted SharedPessimisticLock member must resolve cleanly");
        assert!(res.live.is_empty());
        assert!(dispatched.load(Ordering::SeqCst) >= 2);
    }

    /// The read's view of `CheckTxnStatus` (lock_resolver.go:624-639), for a read at 10 meeting
    /// a lock of transaction 1 (TTL not expired under the mock PD clock):
    /// (commit_version, lock_ttl, action) → (live, ignorable, accessible, ResolveLock sent).
    #[rstest::rstest]
    // Committed at or before the read: read through it.
    #[case(5, 0, kvrpcpb::Action::NoAction, (0, vec![], vec![1], true))]
    #[case(10, 0, kvrpcpb::Action::NoAction, (0, vec![], vec![1], true))]
    // Committed after the read: ignore it.
    #[case(20, 0, kvrpcpb::Action::NoAction, (0, vec![1], vec![], true))]
    // Rolled back: ignore it.
    #[case(0, 0, kvrpcpb::Action::TtlExpireRollback, (0, vec![1], vec![], true))]
    // Alive, min_commit_ts pushed past the read: ignore it, nothing to resolve.
    #[case(0, 100, kvrpcpb::Action::MinCommitTsPushed, (0, vec![1], vec![], false))]
    // Alive otherwise: wait.
    #[case(0, 100, kvrpcpb::Action::NoAction, (1, vec![], vec![], false))]
    #[tokio::test]
    #[serial]
    async fn test_resolve_locks_for_read_classifies(
        #[case] commit_version: u64,
        #[case] lock_ttl: u64,
        #[case] action: kvrpcpb::Action,
        #[case] expected: (usize, Vec<u64>, Vec<u64>, bool),
    ) {
        let lock = kvrpcpb::LockInfo {
            key: vec![1],
            primary_lock: vec![1],
            lock_version: 1,
            lock_ttl: 100,
            txn_size: 100, // not lite
            ..Default::default()
        };
        let lock_captured = lock.clone();
        let resolve_count = Arc::new(AtomicUsize::new(0));
        let resolve_count_captured = resolve_count.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    assert_eq!(req.caller_start_ts, 10);
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version,
                        lock_ttl,
                        lock_info: (lock_ttl != 0).then(|| lock_captured.clone()),
                        action: action as i32,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::ResolveLockRequest>() {
                    resolve_count_captured.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));
        let read = resolve_locks_for_read(
            vec![lock],
            Timestamp::from_version(10),
            client,
            Keyspace::Disable,
            false,
            DEFAULT_REGION_BACKOFF,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        let (live, ignorable, accessible, resolves) = expected;
        assert_eq!(read.live.len(), live);
        assert_eq!(read.ignorable, ignorable);
        assert_eq!(read.accessible, accessible);
        // A settled transaction's locks are resolved in the background (R2).
        for _ in 0..200 {
            if resolve_count.load(Ordering::SeqCst) > 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(resolve_count.load(Ordering::SeqCst) > 0, resolves);
    }

    /// R2: for a read, the settled transaction's locks are resolved in a background task;
    /// `resolve_locks_for_read` returns before that cleanup finishes (client-go
    /// lock_resolver.go:584-596).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn test_resolve_locks_for_read_does_not_wait_for_cleanup() {
        let gate = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        let gate_captured = gate.clone();
        let resolve_count = Arc::new(AtomicUsize::new(0));
        let resolve_count_captured = resolve_count.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 5,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::ResolveLockRequest>() {
                    // Held until the test opens the gate.
                    let (open, cv) = &*gate_captured;
                    let mut open = open.lock().unwrap();
                    while !*open {
                        open = cv.wait(open).unwrap();
                    }
                    resolve_count_captured.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));
        let lock = kvrpcpb::LockInfo {
            key: vec![1],
            primary_lock: vec![1],
            lock_version: 1,
            lock_ttl: 100,
            txn_size: 100, // not lite
            ..Default::default()
        };
        let read = resolve_locks_for_read(
            vec![lock],
            Timestamp::from_version(10),
            client,
            Keyspace::Disable,
            false,
            DEFAULT_REGION_BACKOFF,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(read.accessible, vec![1]);
        assert_eq!(resolve_count.load(Ordering::SeqCst), 0);
        {
            let (open, cv) = &*gate;
            *open.lock().unwrap() = true;
            cv.notify_all();
        }
        for _ in 0..200 {
            if resolve_count.load(Ordering::SeqCst) > 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(resolve_count.load(Ordering::SeqCst), 1);
    }

    /// R2: an expired async-commit transaction met by a read: its status is recovered from the
    /// secondaries before returning (the read needs it), and all of its locks are then
    /// resolved in the background (client-go `resolveAsyncCommitLock(.., asyncResolveAll =
    /// forRead)`, lock_resolver.go:1092).
    #[tokio::test]
    #[serial]
    async fn test_resolve_locks_for_read_async_commit_in_background() {
        let resolved = Arc::new(std::sync::Mutex::new(Vec::<u64>::new()));
        let resolved_captured = resolved.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(still_locked_response(async_commit_primary_lock(
                        PRIMARY_KEY,
                        44,
                        vec![SECONDARY_KEY.to_vec()],
                    ))) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::CheckSecondaryLocksRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckSecondaryLocksResponse {
                        locks: vec![async_commit_secondary_lock(SECONDARY_KEY, 43)],
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::ResolveLockRequest>() {
                    resolved_captured.lock().unwrap().push(req.commit_version);
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));
        let lock = async_commit_primary_lock(PRIMARY_KEY, 44, vec![SECONDARY_KEY.to_vec()]);
        let read = resolve_locks_for_read(
            vec![lock],
            Timestamp::from_version(100),
            client,
            Keyspace::Disable,
            false,
            DEFAULT_REGION_BACKOFF,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        // Committed at 44, before the read at 100: read through.
        assert!(read.live.is_empty());
        assert_eq!(read.accessible, vec![EXPIRED_TXN_VERSION]);
        for _ in 0..200 {
            if resolved.lock().unwrap().len() == 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        // Both regions (secondary and primary), with the recovered commit version.
        assert_eq!(*resolved.lock().unwrap(), vec![44, 44]);
    }

    /// R3: the time until the first live lock expires is the minimum over the live locks,
    /// from the TTL `CheckTxnStatus` answered (client-go `txnExpireTime`,
    /// lock_resolver.go:617, :671). Under the mock PD clock (physical 0) and lock versions
    /// with physical 0, it is the TTL itself.
    #[tokio::test]
    #[serial]
    async fn test_resolve_locks_reports_time_to_first_expiry() {
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    // Transaction 1 has 3000 ms left, transaction 2 has 1000 ms.
                    let ttl = if req.lock_ts == 1 { 3000 } else { 1000 };
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        lock_ttl: ttl,
                        lock_info: Some(kvrpcpb::LockInfo {
                            key: vec![req.lock_ts as u8],
                            primary_lock: vec![req.lock_ts as u8],
                            lock_version: req.lock_ts,
                            lock_ttl: ttl,
                            ..Default::default()
                        }),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));
        let lock = |txn: u64| kvrpcpb::LockInfo {
            key: vec![txn as u8],
            primary_lock: vec![txn as u8],
            lock_version: txn,
            lock_ttl: 5000,
            ..Default::default()
        };
        let found = resolve_locks_with_expiry(
            vec![lock(1), lock(2)],
            Timestamp::from_version(10),
            client.clone(),
            Keyspace::Disable,
            DEFAULT_REGION_BACKOFF,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(found.live.len(), 2);
        assert_eq!(found.ms_before_expired, 1000);
        // Reads report the same.
        let read = resolve_locks_for_read(
            vec![lock(1)],
            Timestamp::from_version(10),
            client,
            Keyspace::Disable,
            false,
            DEFAULT_REGION_BACKOFF,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(read.ms_before_expired, 3000);
    }

    /// R3: `BackoffWithMaxSleepTxnLockFast(msBeforeExpired)`: the delay is capped at the time
    /// left; with no time left the retry is immediate and spends no attempt.
    #[test]
    fn lock_backoff_charges_sleep_time() {
        let wait = |sleep_ms: u64, refresh_ts: bool| {
            Some(LockWait {
                sleep: std::time::Duration::from_millis(sleep_ms),
                refresh_ts,
            })
        };
        // Steps of 100, 200, 400 ms.
        let mut lb = LockBackoff::new(Backoff::no_jitter_backoff(100, 1000, 3));
        // No time left: immediate; the second in a row refreshes the TSO and sleeps 1 ms,
        // charged to the first (100 ms) step.
        assert_eq!(lb.next_wait(0), wait(0, false));
        assert_eq!(lb.next_wait(0), wait(1, true));
        assert_eq!(lb.next_wait(0), wait(0, false));
        assert_eq!(lb.backoff.current_attempts(), 1);
        // The rest of the 100 ms step (99 ms) in capped sleeps of 30 ms, then the 200 ms step.
        for _ in 0..3 {
            assert_eq!(lb.next_wait(30), wait(30, false));
        }
        assert_eq!(lb.next_wait(30), wait(9, false));
        assert_eq!(lb.backoff.current_attempts(), 1);
        assert_eq!(lb.next_wait(30), wait(30, false));
        assert_eq!(lb.backoff.current_attempts(), 2);
        // Uncapped: the rest of the 200 ms step, then the whole 400 ms one, then spent.
        assert_eq!(lb.next_wait(10_000), wait(170, false));
        assert_eq!(lb.next_wait(10_000), wait(400, false));
        assert_eq!(lb.next_wait(10_000), None);
    }

    /// R5: lite resolution (client-go `resolveLock`, lock_resolver.go:1204-1271). A
    /// committed 2PC transaction is met through three locks in one region: its primary (key
    /// [1]) and two secondaries ([2], [3]). Each case gives the `ResolveLock` requests sent,
    /// as their `keys` (empty = the whole region):
    /// - small transaction (`txn_size < 16`), or `lite` asked for: the primary needs no request
    ///   (CheckTxnStatus resolved it), each secondary is resolved alone, and nothing is
    ///   recorded as clean, so the second secondary gets its own request;
    /// - big transaction, not lite: one region-wide request, the region is then clean.
    #[rstest::rstest]
    #[case::small_txn(3, false, vec![vec![vec![2u8]], vec![vec![3u8]]])]
    #[case::lite_asked(100, true, vec![vec![vec![2u8]], vec![vec![3u8]]])]
    #[case::big_txn(100, false, vec![vec![]])]
    #[tokio::test]
    #[serial]
    async fn test_resolve_lock_lite(
        #[case] txn_size: u64,
        #[case] lite: bool,
        #[case] expected: Vec<Vec<Vec<u8>>>,
    ) {
        let requests = Arc::new(std::sync::Mutex::new(Vec::<Vec<Vec<u8>>>::new()));
        let requests_captured = requests.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 5,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::ResolveLockRequest>() {
                    requests_captured.lock().unwrap().push(req.keys.clone());
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));
        let lock = |key: u8| kvrpcpb::LockInfo {
            key: vec![key],
            primary_lock: vec![1],
            lock_version: 1,
            lock_ttl: 100,
            txn_size,
            ..Default::default()
        };
        let locks = vec![lock(1), lock(2), lock(3)];
        if lite {
            // Only reads ask for lite (a snapshot's point get); the cleanup then runs in the
            // background.
            resolve_locks_for_read(
                locks,
                Timestamp::from_version(10),
                client,
                Keyspace::Disable,
                true,
                DEFAULT_REGION_BACKOFF,
                None,
                None,
                None,
            )
            .await
            .unwrap();
            for _ in 0..200 {
                if requests.lock().unwrap().len() >= expected.len() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            let mut got = requests.lock().unwrap().clone();
            got.sort();
            assert_eq!(got, expected);
        } else {
            resolve_locks(
                locks,
                Timestamp::from_version(10),
                client,
                Keyspace::Disable,
            )
            .await
            .unwrap();
            assert_eq!(*requests.lock().unwrap(), expected);
        }
    }

    /// R6: settled statuses are shared across requests of one cluster client: a second,
    /// separate `resolve_locks` call for the same transaction sends no `CheckTxnStatus`
    /// (client-go `getResolved` on the store's `LockResolver`).
    #[tokio::test]
    #[serial]
    async fn test_resolved_status_shared_across_calls() {
        let checks = Arc::new(AtomicUsize::new(0));
        let checks_captured = checks.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    checks_captured.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 5,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::ResolveLockRequest>() {
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));
        let lock = |key: u8| kvrpcpb::LockInfo {
            key: vec![key],
            primary_lock: vec![1],
            lock_version: 1,
            lock_ttl: 100,
            txn_size: 100,
            ..Default::default()
        };
        for key in [2, 3] {
            resolve_locks(
                vec![lock(key)],
                Timestamp::from_version(10),
                client.clone(),
                Keyspace::Disable,
            )
            .await
            .unwrap();
        }
        assert_eq!(checks.load(Ordering::SeqCst), 1);
        assert!(client
            .lock_resolver_state()
            .unwrap()
            .get_resolved(1)
            .is_some());
    }

    fn committed(ts: u64) -> Arc<TransactionStatus> {
        Arc::new(TransactionStatus::from_commit_version(ts))
    }

    /// R6: the cache keeps the last `RESOLVED_CACHE_SIZE` transactions (FIFO), and a
    /// consistent second save is a no-op.
    #[test]
    fn resolved_cache_is_fifo_bounded() {
        let state = LockResolverState::default();
        for txn in 1..=(RESOLVED_CACHE_SIZE as u64 + 1) {
            state.save_resolved(txn, committed(txn + 1_000_000));
        }
        assert!(state.get_resolved(1).is_none());
        assert!(state.get_resolved(2).is_some());
        assert!(state.get_resolved(RESOLVED_CACHE_SIZE as u64 + 1).is_some());
        // Same status again: kept, no panic.
        state.save_resolved(2, committed(2 + 1_000_000));
    }

    /// R6: as client-go v8.5.8 (`saveResolved`, lock_resolver.go:247-253), a different
    /// settled status for a cached transaction panics.
    #[test]
    #[should_panic(expected = "existing different entry")]
    fn resolved_cache_panics_on_conflicting_status() {
        let state = LockResolverState::default();
        state.save_resolved(7, committed(10));
        state.save_resolved(7, Arc::new(TransactionStatus::from_commit_version(0)));
    }

    /// R6: only settled statuses may be cached (lock_resolver.go:237-241).
    #[test]
    #[should_panic(expected = "undetermined status")]
    fn resolved_cache_panics_on_undetermined_status() {
        let state = LockResolverState::default();
        state.save_resolved(
            7,
            Arc::new(TransactionStatus {
                kind: TransactionStatusKind::RolledBack,
                action: kvrpcpb::Action::LockNotExistDoNothing,
                is_expired: false,
                unknown_action: None,
            }),
        );
    }

    /// R12: a region-wide resolve already in flight for the same (region, start_ts) is not
    /// sent again: the second caller waits for it (client-go `resolveRegionSf`). If the one
    /// in flight fails, the waiter sends its own; another key is never collapsed.
    #[rstest::rstest]
    #[case::collapsed(true, 1, 1)]
    #[case::leader_failed(false, 1, 2)]
    #[case::other_txn(true, 2, 2)]
    #[tokio::test]
    async fn test_collapse_resolve(
        #[case] leader_ok: bool,
        #[case] follower_txn: u64,
        #[case] expected_sends: usize,
    ) {
        let state = Arc::new(LockResolverState::default());
        let sends = Arc::new(AtomicUsize::new(0));
        let (release, released) = futures::channel::oneshot::channel::<()>();
        let leader = {
            let (state, sends) = (state.clone(), sends.clone());
            tokio::spawn(async move {
                state
                    .collapse_resolve(9, 1, async move {
                        sends.fetch_add(1, Ordering::SeqCst);
                        let _ = released.await;
                        if leader_ok {
                            Ok(())
                        } else {
                            Err(Error::StringError("injected".to_owned()))
                        }
                    })
                    .await
            })
        };
        // Let the leader register its request.
        while sends.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let follower = {
            let (state, sends) = (state.clone(), sends.clone());
            tokio::spawn(async move {
                state
                    .collapse_resolve(9, follower_txn, async move {
                        sends.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    })
                    .await
            })
        };
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        release.send(()).unwrap();
        assert_eq!(leader.await.unwrap().is_ok(), leader_ok);
        assert!(follower.await.unwrap().is_ok());
        assert_eq!(sends.load(Ordering::SeqCst), expected_sends);
        // Nothing left in flight.
        assert!(state.in_flight.lock().unwrap().is_empty());
    }

    /// R12 (#6 review): the lookup and the registration are one critical section, so of many
    /// callers starting at once exactly one sends; the others wait and share its success.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_collapse_resolve_concurrent_leaders() {
        const CALLERS: usize = 16;
        let state = Arc::new(LockResolverState::default());
        let sends = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(tokio::sync::Barrier::new(CALLERS));
        let gate = Arc::new(tokio::sync::Notify::new());
        let tasks: Vec<_> = (0..CALLERS)
            .map(|_| {
                let (state, sends, barrier, gate) =
                    (state.clone(), sends.clone(), barrier.clone(), gate.clone());
                tokio::spawn(async move {
                    barrier.wait().await;
                    state
                        .collapse_resolve(9, 1, async move {
                            sends.fetch_add(1, Ordering::SeqCst);
                            gate.notified().await;
                            Ok(())
                        })
                        .await
                })
            })
            .collect();
        while sends.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        // Give every caller time to reach the in-flight map.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        gate.notify_waiters();
        for t in tasks {
            assert!(t.await.unwrap().is_ok());
        }
        assert_eq!(sends.load(Ordering::SeqCst), 1);
        assert!(state.in_flight.lock().unwrap().is_empty());
    }

    /// R12: a sender dropped mid-request (its task cancelled) removes its own entry; a waiter
    /// then sends its own request, and a later caller registers afresh.
    #[tokio::test]
    async fn test_collapse_resolve_cancelled_leader() {
        let state = Arc::new(LockResolverState::default());
        let sends = Arc::new(AtomicUsize::new(0));
        let leader = {
            let (state, sends) = (state.clone(), sends.clone());
            tokio::spawn(async move {
                state
                    .collapse_resolve(9, 1, async move {
                        sends.fetch_add(1, Ordering::SeqCst);
                        futures::future::pending::<Result<()>>().await
                    })
                    .await
            })
        };
        while sends.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let waiter = {
            let (state, sends) = (state.clone(), sends.clone());
            tokio::spawn(async move {
                state
                    .collapse_resolve(9, 1, async move {
                        sends.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    })
                    .await
            })
        };
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        leader.abort();
        assert!(waiter.await.unwrap().is_ok());
        assert_eq!(sends.load(Ordering::SeqCst), 2);
        assert!(state.in_flight.lock().unwrap().is_empty());
    }

    /// R7: lock resolution reads the time from the low-resolution timestamp (the latest TSO
    /// this client fetched) instead of fetching a TSO, as client-go (`getTxnStatusFromLock`,
    /// lock_resolver.go:723; `IsExpired`, :537). A max-ts point get fetches no TSO, so the
    /// timestamp can be stale: here the last TSO is at physical 1000 ms, the PD clock has
    /// moved to 2000 ms, and a lock that expires at 1100 ms is still treated as live, with
    /// 100 ms left (client-go behaves the same; see tidb-rs specs/D07.1-store/
    /// mixed-cluster-locks.md). Once the timestamp is older than `LowResolutionTs::MAX_AGE`, a
    /// TSO is fetched and the lock is seen as expired.
    #[tokio::test(start_paused = true)]
    #[serial]
    async fn test_lock_resolution_uses_low_resolution_ts() {
        let physical = Arc::new(AtomicU64::new(1000));
        let tso_fetches = Arc::new(AtomicUsize::new(0));
        let current_ts_seen = Arc::new(std::sync::Mutex::new(Vec::<i64>::new()));
        let (physical_c, fetches_c, seen_c) = (
            physical.clone(),
            tso_fetches.clone(),
            current_ts_seen.clone(),
        );
        let lock = kvrpcpb::LockInfo {
            key: vec![1],
            primary_lock: vec![1],
            lock_version: Timestamp {
                physical: 900,
                ..Default::default()
            }
            .version(),
            lock_ttl: 200,
            txn_size: 100,
            ..Default::default()
        };
        let lock_c = lock.clone();
        let client = Arc::new(
            MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    seen_c
                        .lock()
                        .unwrap()
                        .push(Timestamp::from_version(req.current_ts).physical);
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        lock_ttl: 200,
                        lock_info: Some(lock_c.clone()),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                panic!("unexpected request type: {:?}", req.type_id());
            }))
            .with_timestamp_hook(move || {
                fetches_c.fetch_add(1, Ordering::SeqCst);
                Timestamp {
                    physical: physical_c.load(Ordering::SeqCst) as i64,
                    ..Default::default()
                }
            }),
        );
        // Some earlier read fetched a TSO at 1000 ms.
        client.clone().get_timestamp().await.unwrap();
        physical.store(2000, Ordering::SeqCst);
        tokio::time::advance(std::time::Duration::from_secs(1)).await;

        let read = resolve_locks_for_read(
            vec![lock.clone()],
            Timestamp::from_version(u64::MAX),
            client.clone(),
            Keyspace::Disable,
            true,
            DEFAULT_REGION_BACKOFF,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        // No new TSO: the lock looks live with 100 ms left.
        assert_eq!(tso_fetches.load(Ordering::SeqCst), 1);
        assert_eq!(*current_ts_seen.lock().unwrap(), vec![1000]);
        assert_eq!(read.live.len(), 1);
        assert_eq!(read.ms_before_expired, 100);

        // Past MAX_AGE the next resolution fetches a TSO (at 3000 ms).
        physical.store(3000, Ordering::SeqCst);
        tokio::time::advance(crate::pd::LowResolutionTs::MAX_AGE).await;
        let read = resolve_locks_for_read(
            vec![lock],
            Timestamp::from_version(u64::MAX),
            client,
            Keyspace::Disable,
            true,
            DEFAULT_REGION_BACKOFF,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(tso_fetches.load(Ordering::SeqCst), 2);
        assert_eq!(*current_ts_seen.lock().unwrap(), vec![1000, 3000]);
        assert_eq!(read.ms_before_expired, 0);
    }

    /// `ReadLockHints` (client-go `util.TSSet` pair): `get_all` is `None` while empty, the
    /// sets deduplicate, and clones share them.
    #[test]
    fn read_lock_hints_are_shared_sets() {
        let hints = ReadLockHints::new(10);
        assert_eq!(hints.get_all(), None);
        let clone = hints.clone();
        clone.record(
            10,
            &ReadLocks {
                live: vec![],
                ignorable: vec![7, 3],
                accessible: vec![5],
                ms_before_expired: 0,
            },
        );
        hints.put_resolved([3]);
        hints.put_committed([9]);
        assert_eq!(hints.get_all(), Some((vec![3, 7], vec![5, 9])));
    }

    #[rstest::rstest]
    #[case(Keyspace::Disable)]
    #[case(Keyspace::Enable { keyspace_id: 0 })]
    #[tokio::test]
    #[serial]
    async fn test_resolve_lock_with_retry(#[case] keyspace: Keyspace) {
        let _scenario = FailScenario::setup();

        const MAX_REGION_ERROR_RETRIES: u32 = 10;
        let backoff = Backoff::no_jitter_backoff(0, 0, MAX_REGION_ERROR_RETRIES);

        // Test resolve lock within retry limit
        fail::cfg(
            "region-error",
            &format!("{}*return", MAX_REGION_ERROR_RETRIES),
        )
        .unwrap();

        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |_: &dyn Any| {
                fail::fail_point!("region-error", |_| {
                    let resp = kvrpcpb::ResolveLockResponse {
                        region_error: Some(Box::new(errorpb::Error::default())),
                        ..Default::default()
                    };
                    Ok(Box::new(resp) as Box<dyn Any>)
                });
                Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>)
            },
        )));

        let key = vec![1];
        let region1 = MockPdClient::region1();
        let mut clean_regions = HashSet::new();
        let lock1 = kvrpcpb::LockInfo {
            key: key.clone(),
            lock_version: 1,
            ..Default::default()
        };
        resolve_lock_with_retry(
            (&key).into(),
            &lock1,
            2,
            false,
            false,
            client.clone(),
            keyspace,
            backoff.clone(),
            &mut clean_regions,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(clean_regions, HashSet::from([region1.ver_id()]));

        // Test resolve lock over retry limit
        fail::cfg(
            "region-error",
            &format!("{}*return", MAX_REGION_ERROR_RETRIES + 1),
        )
        .unwrap();
        let key = vec![100];
        let lock2 = kvrpcpb::LockInfo {
            key: key.clone(),
            lock_version: 3,
            ..Default::default()
        };
        resolve_lock_with_retry(
            (&key).into(),
            &lock2,
            4,
            false,
            false,
            client,
            keyspace,
            backoff,
            &mut clean_regions,
            None,
            None,
            None,
        )
        .await
        .expect_err("should return error");
    }

    #[tokio::test]
    #[serial]
    async fn test_resolve_locks_resolves_committed_even_if_ttl_not_expired() {
        let check_txn_status_count = Arc::new(AtomicUsize::new(0));
        let resolve_lock_count = Arc::new(AtomicUsize::new(0));

        let check_txn_status_count_captured = check_txn_status_count.clone();
        let resolve_lock_count_captured = resolve_lock_count.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    check_txn_status_count_captured.fetch_add(1, Ordering::SeqCst);
                    let resp = kvrpcpb::CheckTxnStatusResponse {
                        commit_version: 2,
                        action: kvrpcpb::Action::NoAction as i32,
                        ..Default::default()
                    };
                    return Ok(Box::new(resp) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::ResolveLockRequest>() {
                    resolve_lock_count_captured.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));

        let mut lock = kvrpcpb::LockInfo::default();
        lock.key = vec![1];
        lock.primary_lock = vec![1];
        lock.lock_version = 1;
        lock.lock_ttl = 100; // not expired under MockPdClient's Timestamp::default()
        lock.txn_size = 100; // not lite: the resolve is counted

        let live_locks = resolve_locks(vec![lock], Timestamp::default(), client, Keyspace::Disable)
            .await
            .unwrap();

        assert!(live_locks.is_empty());
        assert_eq!(check_txn_status_count.load(Ordering::SeqCst), 1);
        assert_eq!(resolve_lock_count.load(Ordering::SeqCst), 1);
    }

    #[rstest::rstest]
    // With `Keyspace::Enable` every key gains the keyspace prefix, which places them
    // all in mock region 2 — the recovery then resolves one region instead of two.
    #[case(Keyspace::Disable, 2, &[PRIMARY_KEY])]
    #[case(Keyspace::Enable { keyspace_id: 0 }, 1, &[PRIMARY_KEY])]
    #[case(Keyspace::Disable, 2, &[SECONDARY_KEY, PRIMARY_KEY])]
    #[case(Keyspace::Enable { keyspace_id: 0 }, 1, &[SECONDARY_KEY, PRIMARY_KEY])]
    #[tokio::test]
    #[serial]
    async fn test_resolve_locks_recovers_expired_async_commit(
        #[case] keyspace: Keyspace,
        #[case] expected_resolved_regions: usize,
        #[case] encountered_keys: &[&[u8]],
    ) {
        let primary_key = encoded(PRIMARY_KEY, keyspace);
        let secondary_key = encoded(SECONDARY_KEY, keyspace);

        let check_secondary_count = Arc::new(AtomicUsize::new(0));
        let resolve_lock_count = Arc::new(AtomicUsize::new(0));
        let resolved_commit_version = Arc::new(AtomicU64::new(0));

        let check_secondary_count_captured = check_secondary_count.clone();
        let resolve_lock_count_captured = resolve_lock_count.clone();
        let resolved_commit_version_captured = resolved_commit_version.clone();
        let primary_key_captured = primary_key.clone();
        let secondary_key_captured = secondary_key.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    assert_eq!(req.primary_key, primary_key_captured);
                    return Ok(Box::new(still_locked_response(async_commit_primary_lock(
                        &primary_key_captured,
                        44,
                        vec![secondary_key_captured.clone()],
                    ))) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::CheckSecondaryLocksRequest>() {
                    check_secondary_count_captured.fetch_add(1, Ordering::SeqCst);
                    // The secondaries listed in the primary lock are already encoded and
                    // must be sent verbatim — re-encoding them would corrupt the keys.
                    assert_eq!(req.keys, vec![secondary_key_captured.clone()]);
                    let resp = kvrpcpb::CheckSecondaryLocksResponse {
                        locks: vec![async_commit_secondary_lock(&secondary_key_captured, 43)],
                        ..Default::default()
                    };
                    return Ok(Box::new(resp) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::ResolveLockRequest>() {
                    resolve_lock_count_captured.fetch_add(1, Ordering::SeqCst);
                    resolved_commit_version_captured.store(req.commit_version, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));

        let locks = encountered_keys
            .iter()
            .map(|key| kvrpcpb::LockInfo {
                key: encoded(key, keyspace),
                primary_lock: primary_key.clone(),
                lock_version: EXPIRED_TXN_VERSION,
                lock_ttl: 1,
                use_async_commit: true,
                ..Default::default()
            })
            .collect();

        let live_locks = resolve_locks(locks, Timestamp::default(), client, keyspace)
            .await
            .unwrap();

        assert!(live_locks.is_empty());
        assert_eq!(check_secondary_count.load(Ordering::SeqCst), 1);
        // Every region the transaction wrote to must be resolved, exactly once each.
        assert_eq!(
            resolve_lock_count.load(Ordering::SeqCst),
            expected_resolved_regions
        );
        // The secondary's min_commit_ts (43) is below the primary's (44): the recovered
        // commit version must be the maximum across ALL locks, i.e. the primary's.
        assert_eq!(resolved_commit_version.load(Ordering::SeqCst), 44);
    }

    #[tokio::test]
    #[serial]
    async fn test_resolve_locks_recovers_missing_async_secondary_as_rollback() {
        let check_secondary_count = Arc::new(AtomicUsize::new(0));
        let resolve_lock_count = Arc::new(AtomicUsize::new(0));
        let resolved_commit_version = Arc::new(AtomicU64::new(u64::MAX));

        let check_secondary_count_captured = check_secondary_count.clone();
        let resolve_lock_count_captured = resolve_lock_count.clone();
        let resolved_commit_version_captured = resolved_commit_version.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(still_locked_response(async_commit_primary_lock(
                        PRIMARY_KEY,
                        42,
                        vec![SECONDARY_KEY.to_vec()],
                    ))) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::CheckSecondaryLocksRequest>() {
                    check_secondary_count_captured.fetch_add(1, Ordering::SeqCst);
                    // The requested secondary is absent and commit_ts is zero: TiKV has
                    // established a rollback tombstone, so the transaction must roll back.
                    return Ok(
                        Box::<kvrpcpb::CheckSecondaryLocksResponse>::default() as Box<dyn Any>
                    );
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::ResolveLockRequest>() {
                    resolve_lock_count_captured.fetch_add(1, Ordering::SeqCst);
                    resolved_commit_version_captured.store(req.commit_version, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));

        let lock = async_commit_primary_lock(PRIMARY_KEY, 42, vec![SECONDARY_KEY.to_vec()]);

        let live_locks = resolve_locks(vec![lock], Timestamp::default(), client, Keyspace::Disable)
            .await
            .unwrap();

        assert!(live_locks.is_empty());
        assert_eq!(check_secondary_count.load(Ordering::SeqCst), 1);
        // The rollback must reach every region the transaction wrote to: the
        // secondary's region and the primary's.
        assert_eq!(resolve_lock_count.load(Ordering::SeqCst), 2);
        assert_eq!(resolved_commit_version.load(Ordering::SeqCst), 0);
    }

    #[rstest::rstest]
    #[case(55, 0)]
    #[case(0, 0)]
    #[case(0, 1000)]
    #[tokio::test]
    #[serial]
    async fn test_resolve_locks_falls_back_to_2pc_with_real_current_ts(
        #[case] commit_version: u64,
        #[case] lock_ttl: u64,
    ) {
        let check_txn_status_count = Arc::new(AtomicUsize::new(0));
        let force_sync_count = Arc::new(AtomicUsize::new(0));
        let resolve_lock_count = Arc::new(AtomicUsize::new(0));
        let resolved_commit_version = Arc::new(AtomicU64::new(0));

        let check_txn_status_count_captured = check_txn_status_count.clone();
        let force_sync_count_captured = force_sync_count.clone();
        let resolve_lock_count_captured = resolve_lock_count.clone();
        let resolved_commit_version_captured = resolved_commit_version.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    check_txn_status_count_captured.fetch_add(1, Ordering::SeqCst);
                    if req.force_sync_commit {
                        force_sync_count_captured.fetch_add(1, Ordering::SeqCst);
                        assert_ne!(req.current_ts, u64::MAX);
                        return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                            commit_version,
                            lock_ttl,
                            lock_info: (lock_ttl != 0).then(|| kvrpcpb::LockInfo {
                                key: PRIMARY_KEY.to_vec(),
                                primary_lock: PRIMARY_KEY.to_vec(),
                                lock_version: EXPIRED_TXN_VERSION,
                                lock_ttl,
                                ..Default::default()
                            }),
                            action: kvrpcpb::Action::NoAction as i32,
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    return Ok(Box::new(still_locked_response(async_commit_primary_lock(
                        PRIMARY_KEY,
                        42,
                        vec![SECONDARY_KEY.to_vec()],
                    ))) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::CheckSecondaryLocksRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckSecondaryLocksResponse {
                        locks: vec![fallback_2pc_secondary_lock(SECONDARY_KEY)],
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::ResolveLockRequest>() {
                    resolve_lock_count_captured.fetch_add(1, Ordering::SeqCst);
                    resolved_commit_version_captured.store(req.commit_version, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));

        let lock = async_commit_primary_lock(PRIMARY_KEY, 42, vec![SECONDARY_KEY.to_vec()]);

        let live_locks = resolve_locks(vec![lock], Timestamp::default(), client, Keyspace::Disable)
            .await
            .unwrap();

        assert_eq!(check_txn_status_count.load(Ordering::SeqCst), 2);
        assert_eq!(force_sync_count.load(Ordering::SeqCst), 1);
        if lock_ttl == 0 {
            assert!(live_locks.is_empty());
            // After the fallback the transaction is plain 2PC: only the encountered lock's
            // region is resolved, as client-go does.
            assert_eq!(resolve_lock_count.load(Ordering::SeqCst), 1);
            assert_eq!(
                resolved_commit_version.load(Ordering::SeqCst),
                commit_version
            );
        } else {
            assert_eq!(resolve_lock_count.load(Ordering::SeqCst), 0);
            assert_eq!(live_locks.len(), 1);
            assert_eq!(live_locks[0].lock_ttl, lock_ttl);
            assert!(!live_locks[0].use_async_commit);
        }
    }

    /// A region error on `CheckSecondaryLocks` makes the plan re-shard against fresh
    /// region boundaries. Every retried sub-request must be paired with its OWN keys
    /// (`preserve_shard` + `Collect::merge` contract): pairing a stale shard would make
    /// the shorter per-region lock lists below look like missing locks and roll back a
    /// committable transaction.
    #[tokio::test]
    #[serial]
    async fn test_check_secondary_locks_reshards_on_region_error() {
        // The transaction spans primary [1] and secondaries [2] and [3]. Every key
        // starts out in one region; after the simulated split, [2] and [3] live in two.
        fn mock_region(id: u64, start_key: Vec<u8>, end_key: Vec<u8>) -> RegionWithLeader {
            RegionWithLeader::new(
                metapb::Region {
                    id,
                    start_key,
                    end_key,
                    region_epoch: Some(metapb::RegionEpoch {
                        conf_ver: 0,
                        version: 1,
                    }),
                    ..Default::default()
                },
                Some(metapb::Peer {
                    store_id: 41,
                    ..Default::default()
                }),
            )
        }

        let split = Arc::new(AtomicBool::new(false));
        let check_secondary_count = Arc::new(AtomicUsize::new(0));
        let resolve_lock_count = Arc::new(AtomicUsize::new(0));
        let resolved_commit_version = Arc::new(AtomicU64::new(u64::MAX));

        let split_in_dispatch = split.clone();
        let check_secondary_count_captured = check_secondary_count.clone();
        let resolve_lock_count_captured = resolve_lock_count.clone();
        let resolved_commit_version_captured = resolved_commit_version.clone();
        let split_in_region_hook = split.clone();
        let client = Arc::new(
            MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(still_locked_response(async_commit_primary_lock(
                        &[1],
                        40,
                        vec![vec![2], vec![3]],
                    ))) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::CheckSecondaryLocksRequest>() {
                    check_secondary_count_captured.fetch_add(1, Ordering::SeqCst);
                    if req.keys == vec![vec![2], vec![3]] {
                        // First attempt, before the split: fail the whole shard.
                        split_in_dispatch.store(true, Ordering::SeqCst);
                        let resp = kvrpcpb::CheckSecondaryLocksResponse {
                            region_error: Some(Box::new(errorpb::Error::default())),
                            ..Default::default()
                        };
                        return Ok(Box::new(resp) as Box<dyn Any>);
                    }
                    let min_commit_ts = match req.keys.as_slice() {
                        [key] if key.as_slice() == [2] => 41,
                        [key] if key.as_slice() == [3] => 42,
                        keys => panic!("unexpected CheckSecondaryLocks shard: {:?}", keys),
                    };
                    let resp = kvrpcpb::CheckSecondaryLocksResponse {
                        locks: vec![async_commit_secondary_lock(&req.keys[0], min_commit_ts)],
                        ..Default::default()
                    };
                    return Ok(Box::new(resp) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::ResolveLockRequest>() {
                    resolve_lock_count_captured.fetch_add(1, Ordering::SeqCst);
                    resolved_commit_version_captured.store(req.commit_version, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected request type: {:?}", req.type_id());
            }))
            .with_region_for_key_hook(move |key: &Key| {
                let key: &[u8] = key.into();
                if !split_in_region_hook.load(Ordering::SeqCst) {
                    Ok(mock_region(1, vec![], vec![10]))
                } else if key < &[3][..] {
                    Ok(mock_region(1, vec![], vec![3]))
                } else {
                    Ok(mock_region(4, vec![3], vec![10]))
                }
            }),
        );

        let lock = async_commit_primary_lock(&[1], 40, vec![vec![2], vec![3]]);

        let live_locks = resolve_locks(vec![lock], Timestamp::default(), client, Keyspace::Disable)
            .await
            .unwrap();

        assert!(live_locks.is_empty());
        // One failed pre-split request plus one per post-split region.
        assert_eq!(check_secondary_count.load(Ordering::SeqCst), 3);
        // Both locks survived, so the transaction must COMMIT at the maximum
        // min_commit_ts (42) — a stale shard pairing would have inferred a missing
        // lock instead and rolled the transaction back (commit version 0).
        assert_eq!(resolved_commit_version.load(Ordering::SeqCst), 42);
        assert_eq!(resolve_lock_count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    #[serial]
    async fn test_resolve_locks_retries_expired_missing_primary_with_rollback() {
        let check_txn_status_count = Arc::new(AtomicUsize::new(0));
        let resolve_lock_count = Arc::new(AtomicUsize::new(0));

        let check_txn_status_count_captured = check_txn_status_count.clone();
        let resolve_lock_count_captured = resolve_lock_count.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    check_txn_status_count_captured.fetch_add(1, Ordering::SeqCst);
                    if !req.rollback_if_not_exist {
                        return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                            error: Some(kvrpcpb::KeyError {
                                txn_not_found: Some(kvrpcpb::TxnNotFound {
                                    start_ts: req.lock_ts,
                                    primary_key: req.primary_key.clone(),
                                }),
                                ..Default::default()
                            }),
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    return Ok(Box::<kvrpcpb::CheckTxnStatusResponse>::default() as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::ResolveLockRequest>() {
                    resolve_lock_count_captured.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::<kvrpcpb::ResolveLockResponse>::default() as Box<dyn Any>);
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));

        let lock = kvrpcpb::LockInfo {
            key: vec![1],
            primary_lock: vec![2],
            lock_version: EXPIRED_TXN_VERSION,
            lock_ttl: 1,
            ..Default::default()
        };

        let live_locks = resolve_locks(vec![lock], Timestamp::default(), client, Keyspace::Disable)
            .await
            .unwrap();

        assert!(live_locks.is_empty());
        assert_eq!(check_txn_status_count.load(Ordering::SeqCst), 2);
        assert_eq!(resolve_lock_count.load(Ordering::SeqCst), 1);
    }

    /// A pessimistic lock whose recorded primary is stale (the transaction changed its
    /// primary, pingcap/tidb#42937) makes TiKV answer CheckTxnStatus with PrimaryMismatch.
    /// Only that stale lock may be rolled back — the transaction itself may still be alive,
    /// so a region-wide ResolveLock is out of the question: each stale lock gets its own
    /// single-key PessimisticRollback, and a second stale lock of the same transaction in
    /// the same region must NOT be skipped or swept along.
    #[tokio::test]
    #[serial]
    async fn test_resolve_locks_rolls_back_stale_pessimistic_lock_on_primary_mismatch() {
        let rolled_back_keys = Arc::new(std::sync::Mutex::new(Vec::new()));

        let rolled_back_keys_captured = rolled_back_keys.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        error: Some(kvrpcpb::KeyError {
                            primary_mismatch: Some(kvrpcpb::PrimaryMismatch {
                                lock_info: Some(kvrpcpb::LockInfo::default()),
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::PessimisticRollbackRequest>() {
                    assert_eq!(req.start_version, EXPIRED_TXN_VERSION);
                    assert_eq!(req.for_update_ts, u64::MAX);
                    assert_eq!(req.keys.len(), 1, "rollback must target a single key");
                    rolled_back_keys_captured
                        .lock()
                        .unwrap()
                        .push(req.keys[0].clone());
                    return Ok(
                        Box::<kvrpcpb::PessimisticRollbackResponse>::default() as Box<dyn Any>
                    );
                }
                if req.is::<kvrpcpb::ResolveLockRequest>() {
                    panic!("must not sweep a region for a stale pessimistic lock");
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));

        let make_lock = |key: u8| kvrpcpb::LockInfo {
            key: vec![key],
            primary_lock: vec![9],
            lock_version: EXPIRED_TXN_VERSION,
            lock_ttl: 1,
            lock_type: kvrpcpb::Op::PessimisticLock as i32,
            ..Default::default()
        };
        // Two stale pessimistic locks of the same transaction in the same mock region.
        let locks = vec![make_lock(1), make_lock(2)];

        let live_locks = resolve_locks(locks, Timestamp::default(), client, Keyspace::Disable)
            .await
            .unwrap();

        assert!(live_locks.is_empty());
        assert_eq!(
            *rolled_back_keys.lock().unwrap(),
            vec![vec![1], vec![2]],
            "each stale lock must be rolled back individually"
        );
    }

    /// Whatever CheckTxnStatus says about a pessimistic lock's transaction once it no longer
    /// holds the primary the lock names, only that lock may be removed, and only with a
    /// single-key PessimisticRollback (client-go's `resolvePessimisticLock`). In particular,
    /// `LockNotExistDoNothing` and `TtlExpirePessimisticRollback` are not rollbacks at all:
    /// TiKV wrote no rollback record because the pessimistic transaction may have moved its
    /// primary (pingcap/tidb#42937) and still be alive, so a region-wide ResolveLock could
    /// roll back its legitimate locks — prewrite locks included — behind its back.
    #[rstest::rstest]
    #[case::lock_not_exist_do_nothing(kvrpcpb::CheckTxnStatusResponse {
        action: kvrpcpb::Action::LockNotExistDoNothing as i32,
        ..Default::default()
    })]
    #[case::ttl_expire_pessimistic_rollback(kvrpcpb::CheckTxnStatusResponse {
        action: kvrpcpb::Action::TtlExpirePessimisticRollback as i32,
        ..Default::default()
    })]
    #[case::rolled_back(kvrpcpb::CheckTxnStatusResponse::default())]
    #[case::committed(kvrpcpb::CheckTxnStatusResponse {
        commit_version: 7,
        ..Default::default()
    })]
    #[tokio::test]
    #[serial]
    async fn test_resolve_locks_rolls_back_pessimistic_lock_by_itself(
        #[case] final_response: kvrpcpb::CheckTxnStatusResponse,
    ) {
        let rolled_back_keys = Arc::new(std::sync::Mutex::new(Vec::new()));

        let rolled_back_keys_captured = rolled_back_keys.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    assert!(req.resolving_pessimistic_lock);
                    // TiKV first reports the missing primary as TxnNotFound; the client
                    // retries with `rollback_if_not_exist` once the lock has expired.
                    if !req.rollback_if_not_exist {
                        return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                            error: Some(kvrpcpb::KeyError {
                                txn_not_found: Some(kvrpcpb::TxnNotFound {
                                    start_ts: req.lock_ts,
                                    primary_key: req.primary_key.clone(),
                                }),
                                ..Default::default()
                            }),
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    return Ok(Box::new(final_response.clone()) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::PessimisticRollbackRequest>() {
                    assert_eq!(req.start_version, EXPIRED_TXN_VERSION);
                    assert_eq!(req.for_update_ts, u64::MAX);
                    assert_eq!(req.keys.len(), 1, "rollback must target a single key");
                    rolled_back_keys_captured
                        .lock()
                        .unwrap()
                        .push(req.keys[0].clone());
                    return Ok(
                        Box::<kvrpcpb::PessimisticRollbackResponse>::default() as Box<dyn Any>
                    );
                }
                if req.is::<kvrpcpb::ResolveLockRequest>() {
                    panic!("must not sweep a region for a pessimistic lock");
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));

        let lock = kvrpcpb::LockInfo {
            key: vec![1],
            primary_lock: vec![9],
            lock_version: EXPIRED_TXN_VERSION,
            lock_ttl: 1,
            lock_type: kvrpcpb::Op::PessimisticLock as i32,
            ..Default::default()
        };

        let live_locks = resolve_locks(vec![lock], Timestamp::default(), client, Keyspace::Disable)
            .await
            .unwrap();

        assert!(live_locks.is_empty());
        assert_eq!(*rolled_back_keys.lock().unwrap(), vec![vec![1]]);
    }

    /// A pessimistic lock that is its own primary has already been unlocked by the
    /// CheckTxnStatus sent to it (`TtlExpirePessimisticRollback`); no further request is
    /// needed, and certainly not a region-wide ResolveLock.
    #[tokio::test]
    #[serial]
    async fn test_resolve_locks_skips_rollback_rpc_for_pessimistic_primary() {
        let check_txn_status_count = Arc::new(AtomicUsize::new(0));

        let check_txn_status_count_captured = check_txn_status_count.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    assert!(req.resolving_pessimistic_lock);
                    check_txn_status_count_captured.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        action: kvrpcpb::Action::TtlExpirePessimisticRollback as i32,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                panic!(
                    "the primary was unlocked by CheckTxnStatus, unexpected request: {:?}",
                    req.type_id()
                );
            },
        )));

        let lock = kvrpcpb::LockInfo {
            key: PRIMARY_KEY.to_vec(),
            primary_lock: PRIMARY_KEY.to_vec(),
            lock_version: EXPIRED_TXN_VERSION,
            lock_ttl: 1,
            lock_type: kvrpcpb::Op::PessimisticLock as i32,
            ..Default::default()
        };

        let live_locks = resolve_locks(vec![lock], Timestamp::default(), client, Keyspace::Disable)
            .await
            .unwrap();

        assert!(live_locks.is_empty());
        assert_eq!(check_txn_status_count.load(Ordering::SeqCst), 1);
    }

    /// `LockNotExistDoNothing` for a stale pessimistic lock says nothing about the
    /// transaction's fate, so it must not be cached as "rolled back": a prewrite lock of the
    /// same transaction met right after has to be checked afresh — here the transaction turns
    /// out to be alive — instead of being swept by a region-wide rollback.
    #[tokio::test]
    #[serial]
    async fn test_resolve_locks_does_not_cache_undetermined_pessimistic_status() {
        let primary = vec![9];
        let live_primary_lock = kvrpcpb::LockInfo {
            key: primary.clone(),
            primary_lock: primary.clone(),
            lock_version: EXPIRED_TXN_VERSION,
            lock_ttl: 1,
            ..Default::default()
        };
        let rolled_back_keys = Arc::new(std::sync::Mutex::new(Vec::new()));
        let prewrite_status_checks = Arc::new(AtomicUsize::new(0));

        let rolled_back_keys_captured = rolled_back_keys.clone();
        let prewrite_status_checks_captured = prewrite_status_checks.clone();
        let live_primary_lock_captured = live_primary_lock.clone();
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    if !req.resolving_pessimistic_lock {
                        // Asked on behalf of the prewrite lock: the transaction is alive.
                        prewrite_status_checks_captured.fetch_add(1, Ordering::SeqCst);
                        return Ok(Box::new(still_locked_response(
                            live_primary_lock_captured.clone(),
                        )) as Box<dyn Any>);
                    }
                    if !req.rollback_if_not_exist {
                        return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                            error: Some(kvrpcpb::KeyError {
                                txn_not_found: Some(kvrpcpb::TxnNotFound {
                                    start_ts: req.lock_ts,
                                    primary_key: req.primary_key.clone(),
                                }),
                                ..Default::default()
                            }),
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        action: kvrpcpb::Action::LockNotExistDoNothing as i32,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::PessimisticRollbackRequest>() {
                    rolled_back_keys_captured
                        .lock()
                        .unwrap()
                        .extend(req.keys.iter().cloned());
                    return Ok(
                        Box::<kvrpcpb::PessimisticRollbackResponse>::default() as Box<dyn Any>
                    );
                }
                if req.is::<kvrpcpb::ResolveLockRequest>() {
                    panic!("must not roll back a live transaction on a stale pessimistic lock");
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));

        let stale_pessimistic_lock = kvrpcpb::LockInfo {
            key: vec![1],
            primary_lock: primary.clone(),
            lock_version: EXPIRED_TXN_VERSION,
            lock_ttl: 1,
            lock_type: kvrpcpb::Op::PessimisticLock as i32,
            ..Default::default()
        };
        let prewrite_lock = kvrpcpb::LockInfo {
            key: vec![2],
            primary_lock: primary,
            lock_version: EXPIRED_TXN_VERSION,
            lock_ttl: 1,
            lock_type: kvrpcpb::Op::Put as i32,
            ..Default::default()
        };

        let live_locks = resolve_locks(
            vec![stale_pessimistic_lock, prewrite_lock],
            Timestamp::default(),
            client,
            Keyspace::Disable,
        )
        .await
        .unwrap();

        assert_eq!(*rolled_back_keys.lock().unwrap(), vec![vec![1]]);
        assert_eq!(
            prewrite_status_checks.load(Ordering::SeqCst),
            1,
            "the prewrite lock's status must be queried, not served from the cache"
        );
        assert_eq!(live_locks.len(), 1);
        assert_eq!(live_locks[0].key, live_primary_lock.key);
    }

    /// A PrimaryMismatch for a non-pessimistic lock is unexpected (client-go treats it as an
    /// error too) and must propagate instead of rolling anything back.
    #[tokio::test]
    #[serial]
    async fn test_resolve_locks_propagates_primary_mismatch_for_non_pessimistic_lock() {
        let client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        error: Some(kvrpcpb::KeyError {
                            primary_mismatch: Some(kvrpcpb::PrimaryMismatch {
                                lock_info: Some(kvrpcpb::LockInfo::default()),
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::ResolveLockRequest>() {
                    panic!("must not resolve a lock on unexpected primary mismatch");
                }
                panic!("unexpected request type: {:?}", req.type_id());
            },
        )));

        let lock = kvrpcpb::LockInfo {
            key: PRIMARY_KEY.to_vec(),
            primary_lock: vec![2],
            lock_version: EXPIRED_TXN_VERSION,
            lock_ttl: 1,
            ..Default::default()
        };

        let result =
            resolve_locks(vec![lock], Timestamp::default(), client, Keyspace::Disable).await;
        assert!(matches!(result, Err(Error::KeyError(_))));
    }

    #[test]
    fn go_lock_and_status_display_match_client_go() {
        let lock = kvrpcpb::LockInfo {
            key: b"k1".to_vec(),
            primary_lock: b"pk".to_vec(),
            lock_version: 100,
            lock_ttl: 3000,
            txn_size: 4,
            lock_type: kvrpcpb::Op::Put as i32,
            use_async_commit: true,
            lock_for_update_ts: 200,
            min_commit_ts: 300,
            ..Default::default()
        };
        assert_eq!(
            GoLockDisplay(&lock).to_string(),
            "key: 6B31, primary: 706B, txnStartTS: 100, lockForUpdateTS:200, minCommitTs:300, ttl: 3000, type: Put, UseAsyncCommit: true, txnSize: 4"
        );
        let status = TransactionStatus {
            kind: TransactionStatusKind::Committed(Timestamp::from_version(55)),
            action: kvrpcpb::Action::MinCommitTsPushed,
            is_expired: false,
            unknown_action: None,
        };
        assert_eq!(
            GoTxnStatusDisplay(&status).to_string(),
            "ttl:0 commit_ts:55 action: MinCommitTSPushed"
        );
    }

    #[tokio::test]
    async fn test_lock_resolver_emits_aligned_go_logs() {
        // 1. ResolveLock key error -> "resolveLock error"
        let start = crate::util::log::test_logger::checkpoint();
        let err_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::ResolveLockRequest>() {
                    return Ok(Box::new(kvrpcpb::ResolveLockResponse {
                        error: Some(kvrpcpb::KeyError {
                            abort: "resolve-key-err-99".to_owned(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                panic!("unexpected request");
            },
        )));
        let mut clean_regions = HashSet::new();
        let err_lock = kvrpcpb::LockInfo {
            key: b"k1".to_vec(),
            primary_lock: b"pk1".to_vec(),
            lock_version: 10,
            lock_ttl: 100,
            lock_type: kvrpcpb::Op::Put as i32,
            ..Default::default()
        };
        let res = resolve_lock_with_retry(
            &Key::from(b"k1".to_vec()),
            &err_lock,
            20,
            true,
            false,
            err_client,
            Keyspace::Disable,
            Backoff::no_backoff(),
            &mut clean_regions,
            None,
            None,
            None,
        )
        .await;
        assert!(matches!(res, Err(Error::KeyError(_))));
        let records = crate::util::log::test_logger::since(start);
        assert!(records.iter().any(|r| {
            r.level == log::Level::Error
                && r.message == "resolveLock error"
                && r.kv("error").is_some_and(|e| {
                    e.contains("unexpected resolve err: abort:\"resolve-key-err-99\", lock: key: 6B31, primary: 706B31, txnStartTS: 10")
                })
        }));

        // 2. Expired TxnNotFound -> "lock txn not found, lock has expired" with Go keys
        let start = crate::util::log::test_logger::checkpoint();
        let expired_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                let req = req
                    .downcast_ref::<kvrpcpb::CheckTxnStatusRequest>()
                    .unwrap();
                if !req.rollback_if_not_exist {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        error: Some(kvrpcpb::KeyError {
                            txn_not_found: Some(kvrpcpb::TxnNotFound::default()),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                Ok(Box::<kvrpcpb::CheckTxnStatusResponse>::default() as Box<dyn Any>)
            },
        )));
        let expired_lock = kvrpcpb::LockInfo {
            key: b"k2".to_vec(),
            primary_lock: b"pk2".to_vec(),
            lock_version: EXPIRED_TXN_VERSION,
            lock_ttl: 1,
            lock_type: kvrpcpb::Op::Put as i32,
            ..Default::default()
        };
        let mut resolver = LockResolver::new(ResolveLocksContext::default());
        resolver
            .get_txn_status_from_lock(
                Backoff::no_backoff(),
                &expired_lock,
                777,
                1000,
                false,
                expired_client,
                Keyspace::Disable,
            )
            .await
            .unwrap();
        let records = crate::util::log::test_logger::since(start);
        assert!(records.iter().any(|r| {
            r.level == log::Level::Warn
                && r.message == "lock txn not found, lock has expired"
                && r.kv("CallerStartTs") == Some("777")
                && r.kv("lock str").is_some_and(|s| s.contains("key: 6B32"))
                && r.kv("status") == Some("ttl:0 commit_ts:0 action: NoAction")
        }));

        // 3. Unexpired TxnNotFound backoff -> "retry later" with txnStartTS + maxSleep WARN
        let start = crate::util::log::test_logger::checkpoint();
        let live_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        error: Some(kvrpcpb::KeyError {
                            txn_not_found: Some(kvrpcpb::TxnNotFound {
                                start_ts: 42,
                                primary_key: b"pk3".to_vec(),
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                panic!("unexpected request");
            },
        )));
        let unexpired_lock = kvrpcpb::LockInfo {
            key: b"k3".to_vec(),
            primary_lock: b"pk3".to_vec(),
            lock_version: u64::MAX - (1 << 18),
            lock_ttl: 60_000,
            lock_type: kvrpcpb::Op::Put as i32,
            ..Default::default()
        };
        let mut resolver = LockResolver::new(ResolveLocksContext::default());
        let err = resolver
            .get_txn_status_from_lock(
                Backoff::time_budget(6).start().with_txn_start_ts(5555),
                &unexpired_lock,
                5555,
                6000,
                false,
                live_client.clone(),
                Keyspace::Disable,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, Error::BackoffExhausted { .. }));
        let records = crate::util::log::test_logger::since(start);
        assert!(records.iter().any(|r| {
            r.level == log::Level::Debug
                && r.message == "retry later"
                && r.kv("type") == Some("txnNotFound")
                && r.kv("txnStartTS") == Some("5555")
        }));
        assert!(records.iter().any(|r| {
            r.level == log::Level::Warn
                && r.message
                    .starts_with("txnNotFound backoffer.maxSleep 6ms is exceeded, errors:")
                && r.kvs.is_empty()
        }));

        // 4. LockBackoff::wait_or_exhausted -> "retry later" for txnLockFast with txnStartTS
        let start = crate::util::log::test_logger::checkpoint();
        let mut lock_bo =
            LockBackoff::new(Backoff::time_budget(50).start().with_txn_start_ts(6666));
        lock_bo
            .wait_or_exhausted(5, live_client, vec![unexpired_lock])
            .await
            .unwrap();
        let records = crate::util::log::test_logger::since(start);
        assert!(records.iter().any(|r| {
            r.level == log::Level::Debug
                && r.message == "retry later"
                && r.kv("type") == Some("txnLockFast")
                && r.kv("txnStartTS") == Some("6666")
        }));
    }

    // go: client-go txnlock.LockResolver.resolveLocks L2
    #[tokio::test]
    async fn govec_replay_lock_resolver_vectors() {
        let raw = include_str!("../../tests/vectors/client_go_v2/lock_resolver.jsonl");
        let mut count = 0usize;

        fn parse_op(s: &str) -> i32 {
            match s {
                "Put" => kvrpcpb::Op::Put as i32,
                "Lock" => kvrpcpb::Op::Lock as i32,
                "PessimisticLock" => kvrpcpb::Op::PessimisticLock as i32,
                "SharedLock" => kvrpcpb::Op::SharedLock as i32,
                "SharedPessimisticLock" => kvrpcpb::Op::SharedPessimisticLock as i32,
                other => panic!("unknown lock_type: {other}"),
            }
        }
        fn parse_action(s: &str) -> i32 {
            match s {
                "" | "NoAction" => kvrpcpb::Action::NoAction as i32,
                "TTLExpireRollback" => kvrpcpb::Action::TtlExpireRollback as i32,
                "LockNotExistRollback" => kvrpcpb::Action::LockNotExistRollback as i32,
                "MinCommitTSPushed" => kvrpcpb::Action::MinCommitTsPushed as i32,
                "TTLExpirePessimisticRollback" => {
                    kvrpcpb::Action::TtlExpirePessimisticRollback as i32
                }
                "LockNotExistDoNothing" => kvrpcpb::Action::LockNotExistDoNothing as i32,
                other => panic!("unknown action: {other}"),
            }
        }
        fn decode_hex(s: &str) -> Vec<u8> {
            assert_eq!(s.len() % 2, 0);
            (0..s.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
                .collect()
        }
        fn parse_lock(l: &serde_json::Value) -> kvrpcpb::LockInfo {
            kvrpcpb::LockInfo {
                key: decode_hex(l["key_hex"].as_str().unwrap()),
                primary_lock: decode_hex(l["primary_hex"].as_str().unwrap()),
                lock_version: l["txn_id"].as_u64().unwrap(),
                lock_ttl: l["ttl"].as_u64().unwrap(),
                txn_size: l["txn_size"].as_u64().unwrap(),
                lock_type: parse_op(l["lock_type"].as_str().unwrap()),
                use_async_commit: l["use_async_commit"].as_bool().unwrap(),
                min_commit_ts: l.get("min_commit_ts").and_then(|x| x.as_u64()).unwrap_or(0),
                ..Default::default()
            }
        }

        for line in raw.lines().filter(|l| !l.trim().is_empty()) {
            let v: serde_json::Value = serde_json::from_str(line).unwrap();
            assert_eq!(v["kind"].as_str().unwrap(), "lock_resolver");
            count += 1;
            let id = v["id"].as_str().unwrap().to_owned();
            let for_read = v["for_read"].as_bool().unwrap();
            let now_physical_ms = v["now_physical_ms"].as_i64().unwrap();
            let caller_start_ts = v["caller_start_ts"].as_u64().unwrap();
            let locks: Vec<kvrpcpb::LockInfo> = v["locks"]
                .as_array()
                .unwrap()
                .iter()
                .map(parse_lock)
                .collect();

            let cts_resps: Vec<serde_json::Value> = v
                .get("check_txn_status_resps")
                .and_then(|x| x.as_array())
                .cloned()
                .unwrap_or_default();
            let sec_resp = v.get("check_secondary_resp").cloned();

            let cts_calls = Arc::new(AtomicUsize::new(0));
            let cts_max_curr = Arc::new(AtomicBool::new(false));
            let cts_force_sync = Arc::new(AtomicBool::new(false));
            let cts_rollback_ne = Arc::new(AtomicBool::new(false));
            let sec_calls = Arc::new(AtomicUsize::new(0));
            let pess_rb_calls = Arc::new(AtomicUsize::new(0));
            let resolve_calls = Arc::new(AtomicUsize::new(0));
            let resolve_commit_v = Arc::new(AtomicU64::new(0));

            let (
                cts_calls_c,
                cts_max_curr_c,
                cts_force_sync_c,
                cts_rollback_ne_c,
                sec_calls_c,
                pess_rb_calls_c,
                resolve_calls_c,
                resolve_commit_v_c,
            ) = (
                cts_calls.clone(),
                cts_max_curr.clone(),
                cts_force_sync.clone(),
                cts_rollback_ne.clone(),
                sec_calls.clone(),
                pess_rb_calls.clone(),
                resolve_calls.clone(),
                resolve_commit_v.clone(),
            );
            let id_c = id.clone();

            let pd_client = Arc::new(
                MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                    if let Some(cr) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                        let idx = cts_calls_c.fetch_add(1, Ordering::SeqCst);
                        if cr.current_ts == u64::MAX {
                            cts_max_curr_c.store(true, Ordering::SeqCst);
                        }
                        if cr.force_sync_commit {
                            cts_force_sync_c.store(true, Ordering::SeqCst);
                        }
                        if cr.rollback_if_not_exist {
                            cts_rollback_ne_c.store(true, Ordering::SeqCst);
                        }
                        let spec = cts_resps
                            .get(idx)
                            .or_else(|| cts_resps.last())
                            .unwrap_or_else(|| panic!("{id_c}: missing CheckTxnStatus mock resp"));
                        let lock_ttl = spec.get("lock_ttl").and_then(|x| x.as_u64()).unwrap_or(0);
                        let commit_version = spec
                            .get("commit_version")
                            .and_then(|x| x.as_u64())
                            .unwrap_or(0);
                        let action =
                            parse_action(spec.get("action").and_then(|x| x.as_str()).unwrap_or(""));
                        let key_err = match spec.get("key_err_kind").and_then(|x| x.as_str()) {
                            Some("txn_not_found") => Some(kvrpcpb::KeyError {
                                txn_not_found: Some(kvrpcpb::TxnNotFound {
                                    start_ts: cr.lock_ts,
                                    primary_key: cr.primary_key.clone(),
                                }),
                                ..Default::default()
                            }),
                            Some("primary_mismatch") => Some(kvrpcpb::KeyError {
                                primary_mismatch: Some(kvrpcpb::PrimaryMismatch {
                                    lock_info: Some(kvrpcpb::LockInfo {
                                        key: cr.primary_key.clone(),
                                        lock_version: cr.lock_ts,
                                        ..Default::default()
                                    }),
                                }),
                                ..Default::default()
                            }),
                            Some(other) => panic!("{id_c}: unknown key_err_kind {other}"),
                            None => None,
                        };
                        let primary_async = spec
                            .get("primary_async")
                            .and_then(|x| x.as_bool())
                            .unwrap_or(false);
                        let secondaries: Vec<Vec<u8>> = spec
                            .get("secondaries_hex")
                            .and_then(|x| x.as_array())
                            .map(|arr| {
                                arr.iter()
                                    .map(|h| decode_hex(h.as_str().unwrap()))
                                    .collect()
                            })
                            .unwrap_or_default();
                        let lock_info = if primary_async || !secondaries.is_empty() {
                            Some(kvrpcpb::LockInfo {
                                key: cr.primary_key.clone(),
                                primary_lock: cr.primary_key.clone(),
                                lock_version: cr.lock_ts,
                                lock_ttl,
                                use_async_commit: primary_async,
                                min_commit_ts: spec
                                    .get("primary_min_commit_ts")
                                    .and_then(|x| x.as_u64())
                                    .unwrap_or(0),
                                secondaries,
                                ..Default::default()
                            })
                        } else {
                            None
                        };
                        return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                            lock_ttl,
                            commit_version,
                            action,
                            lock_info,
                            error: key_err,
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    if req.is::<kvrpcpb::CheckSecondaryLocksRequest>() {
                        sec_calls_c.fetch_add(1, Ordering::SeqCst);
                        let mut resp = kvrpcpb::CheckSecondaryLocksResponse::default();
                        if let Some(ref s) = sec_resp {
                            resp.commit_ts =
                                s.get("commit_ts").and_then(|x| x.as_u64()).unwrap_or(0);
                            if let Some(arr) = s.get("locks").and_then(|x| x.as_array()) {
                                resp.locks = arr.iter().map(parse_lock).collect();
                            }
                        }
                        return Ok(Box::new(resp) as Box<dyn Any>);
                    }
                    if req.is::<kvrpcpb::PessimisticRollbackRequest>() {
                        pess_rb_calls_c.fetch_add(1, Ordering::SeqCst);
                        return Ok(Box::new(kvrpcpb::PessimisticRollbackResponse::default())
                            as Box<dyn Any>);
                    }
                    if let Some(rr) = req.downcast_ref::<kvrpcpb::ResolveLockRequest>() {
                        resolve_calls_c.fetch_add(1, Ordering::SeqCst);
                        resolve_commit_v_c.store(rr.commit_version, Ordering::SeqCst);
                        return Ok(
                            Box::new(kvrpcpb::ResolveLockResponse::default()) as Box<dyn Any>
                        );
                    }
                    panic!("{id_c}: unexpected request {:?}", req.type_id());
                }))
                .with_timestamp_hook(move || Timestamp {
                    physical: now_physical_ms,
                    ..Default::default()
                }),
            );

            let res = resolve_locks_impl(
                locks,
                Timestamp::from_version(caller_start_ts),
                pd_client,
                Keyspace::Disable,
                for_read,
                false,
                Backoff::no_backoff(),
                None,
                None,
                None,
            )
            .await;

            let expect_err = v["expect_err"].as_bool().unwrap();
            assert_eq!(
                res.is_err(),
                expect_err,
                "{id}: expect_err mismatch: {res:?}"
            );
            assert_eq!(
                cts_calls.load(Ordering::SeqCst),
                v["check_txn_status_calls"].as_u64().unwrap() as usize,
                "{id}: check_txn_status_calls mismatch"
            );
            assert_eq!(
                sec_calls.load(Ordering::SeqCst),
                v["check_secondary_calls"].as_u64().unwrap() as usize,
                "{id}: check_secondary_calls mismatch"
            );
            assert_eq!(
                pess_rb_calls.load(Ordering::SeqCst),
                v["pessimistic_rollback_calls"].as_u64().unwrap() as usize,
                "{id}: pessimistic_rollback_calls mismatch"
            );
            if v.get("check_txn_status_max_current_ts")
                .and_then(|x| x.as_bool())
                .unwrap_or(false)
            {
                assert!(
                    cts_max_curr.load(Ordering::SeqCst),
                    "{id}: expected CheckTxnStatus.current_ts == u64::MAX"
                );
            }
            if v.get("check_txn_status_force_sync")
                .and_then(|x| x.as_bool())
                .unwrap_or(false)
            {
                assert!(
                    cts_force_sync.load(Ordering::SeqCst),
                    "{id}: expected CheckTxnStatus.force_sync_commit == true"
                );
            }
            if v.get("check_txn_status_rollback_if_not_exist")
                .and_then(|x| x.as_bool())
                .unwrap_or(false)
            {
                assert!(
                    cts_rollback_ne.load(Ordering::SeqCst),
                    "{id}: expected CheckTxnStatus.rollback_if_not_exist == true"
                );
            }

            if let Ok(read_locks) = res {
                assert_eq!(
                    read_locks.ms_before_expired,
                    v["result_ttl"].as_i64().unwrap(),
                    "{id}: result_ttl mismatch"
                );
                if for_read {
                    let exp_ignore: Vec<u64> = v["ignore_locks"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|x| x.as_u64().unwrap())
                        .collect();
                    let exp_access: Vec<u64> = v["access_locks"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|x| x.as_u64().unwrap())
                        .collect();
                    // Documented improvement (specs/txnlock/spec.md): on expired async-commit
                    // rollback, client-go leaves `status.ttl` non-zero so `IsRolledBack()` is
                    // false and `ignore_locks` stays empty; client-rust classifies the proven
                    // rollback into `ignorable` immediately.
                    if id == "read_async_commit_expired_missing_secondary_rolled_back" {
                        assert_eq!(read_locks.ignorable, vec![1310720001]);
                        assert!(read_locks.accessible.is_empty());
                    } else {
                        assert_eq!(
                            read_locks.ignorable, exp_ignore,
                            "{id}: ignore_locks mismatch"
                        );
                        assert_eq!(
                            read_locks.accessible, exp_access,
                            "{id}: access_locks mismatch"
                        );
                    }
                } else {
                    let exp_resolve_calls = v
                        .get("resolve_lock_calls")
                        .and_then(|x| x.as_u64())
                        .unwrap_or(0) as usize;
                    let exp_resolve_commit = v
                        .get("resolve_lock_commit_version")
                        .and_then(|x| x.as_u64())
                        .unwrap_or(0);
                    assert_eq!(
                        resolve_calls.load(Ordering::SeqCst),
                        exp_resolve_calls,
                        "{id}: resolve_lock_calls mismatch"
                    );
                    if exp_resolve_calls > 0 {
                        assert_eq!(
                            resolve_commit_v.load(Ordering::SeqCst),
                            exp_resolve_commit,
                            "{id}: resolve_lock_commit_version mismatch"
                        );
                    }
                }
            }
        }
        assert_eq!(count, 25, "expected 25 lock_resolver vectors");
    }

    #[tokio::test]
    async fn cleanup_locks_routes_pessimistic_to_pessimistic_rollback_and_gates_async_commit() {
        let pess_rollback_keys = Arc::new(std::sync::Mutex::new(Vec::<Vec<u8>>::new()));
        let pess_rollback_deadlines = Arc::new(std::sync::Mutex::new(Vec::<u64>::new()));
        let batch_resolve_calls = Arc::new(AtomicUsize::new(0));
        let check_secondary_calls = Arc::new(AtomicUsize::new(0));

        let pr_keys = pess_rollback_keys.clone();
        let pr_deadlines = pess_rollback_deadlines.clone();
        let br_calls = batch_resolve_calls.clone();
        let cs_calls = check_secondary_calls.clone();

        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::CheckTxnStatusRequest>() {
                    if req.lock_ts == 100 {
                        // PrimaryMismatch on a pessimistic lock with a stale primary.
                        return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                            error: Some(kvrpcpb::KeyError {
                                primary_mismatch: Some(kvrpcpb::PrimaryMismatch::default()),
                                ..Default::default()
                            }),
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    if req.lock_ts == 200 {
                        // Pessimistic lock whose primary returned LockNotExistDoNothing.
                        return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                            action: kvrpcpb::Action::LockNotExistDoNothing as i32,
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    if req.lock_ts == 300 {
                        // Non-async-commit lock still reporting Locked (must NOT call CheckSecondaryLocks).
                        return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                            lock_ttl: 5_000,
                            lock_info: Some(kvrpcpb::LockInfo {
                                key: vec![3],
                                primary_lock: vec![3],
                                lock_version: 300,
                                lock_ttl: 5_000,
                                use_async_commit: false,
                                ..Default::default()
                            }),
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::PessimisticRollbackRequest>() {
                    pr_keys.lock().unwrap().extend(req.keys.iter().cloned());
                    pr_deadlines.lock().unwrap().push(
                        req.context
                            .as_ref()
                            .map_or(0, |c| c.max_execution_duration_ms),
                    );
                    return Ok(
                        Box::new(kvrpcpb::PessimisticRollbackResponse::default()) as Box<dyn Any>
                    );
                }
                if req.is::<kvrpcpb::ResolveLockRequest>() {
                    br_calls.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::new(kvrpcpb::ResolveLockResponse::default()) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::CheckSecondaryLocksRequest>() {
                    cs_calls.fetch_add(1, Ordering::SeqCst);
                    return Ok(
                        Box::new(kvrpcpb::CheckSecondaryLocksResponse::default()) as Box<dyn Any>
                    );
                }
                panic!("unexpected RPC in cleanup_locks test");
            },
        )));

        let store = pd.clone().store_for_key(&Key::from(vec![1])).await.unwrap();
        let mut resolver = LockResolver::new(ResolveLocksContext::default());

        // 1. Pessimistic locks (including SharedPessimisticLock and PrimaryMismatch) route to
        //    PessimisticRollback and NEVER invoke batch ResolveLock.
        let pess_locks = vec![
            kvrpcpb::LockInfo {
                key: vec![2],
                primary_lock: vec![1],
                lock_version: 100,
                lock_for_update_ts: 105,
                lock_type: kvrpcpb::Op::PessimisticLock as i32,
                ..Default::default()
            },
            kvrpcpb::LockInfo {
                key: vec![4],
                primary_lock: vec![1],
                lock_version: 200,
                lock_for_update_ts: 205,
                lock_type: kvrpcpb::Op::SharedPessimisticLock as i32,
                ..Default::default()
            },
        ];
        resolver
            .cleanup_locks(store.clone(), pess_locks, pd.clone(), Keyspace::Disable)
            .await
            .unwrap();
        assert_eq!(*pess_rollback_keys.lock().unwrap(), vec![vec![2], vec![4]]);
        assert_eq!(
            *pess_rollback_deadlines.lock().unwrap(),
            vec![MAX_WRITE_EXECUTION_TIME_MS, MAX_WRITE_EXECUTION_TIME_MS]
        );
        assert_eq!(
            batch_resolve_calls.load(Ordering::SeqCst),
            0,
            "pessimistic-only batch must not issue batch ResolveLock"
        );

        // 2. Non-async-commit Locked status must NOT call CheckSecondaryLocks and returns ResolveLockError.
        let non_async_lock = kvrpcpb::LockInfo {
            key: vec![3],
            primary_lock: vec![3],
            lock_version: 300,
            lock_type: kvrpcpb::Op::Put as i32,
            ..Default::default()
        };
        let err = resolver
            .cleanup_locks(store, vec![non_async_lock], pd, Keyspace::Disable)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::ResolveLockError(_)));
        assert_eq!(
            check_secondary_calls.load(Ordering::SeqCst),
            0,
            "non-async-commit Locked must not call CheckSecondaryLocks"
        );
    }

    #[tokio::test]
    async fn sync_async_commit_resolve_swallows_key_error_and_sets_write_timeout() {
        let resolve_calls = Arc::new(AtomicUsize::new(0));
        let seen_deadlines = Arc::new(std::sync::Mutex::new(Vec::<u64>::new()));

        let rc = resolve_calls.clone();
        let deadlines = seen_deadlines.clone();
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        lock_ttl: 1,
                        lock_info: Some(kvrpcpb::LockInfo {
                            key: PRIMARY_KEY.to_vec(),
                            primary_lock: PRIMARY_KEY.to_vec(),
                            lock_version: EXPIRED_TXN_VERSION,
                            lock_ttl: 1,
                            min_commit_ts: 500,
                            use_async_commit: true,
                            secondaries: vec![SECONDARY_KEY.to_vec()],
                            ..Default::default()
                        }),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::CheckSecondaryLocksRequest>() {
                    return Ok(Box::new(kvrpcpb::CheckSecondaryLocksResponse {
                        locks: vec![kvrpcpb::LockInfo {
                            key: SECONDARY_KEY.to_vec(),
                            primary_lock: PRIMARY_KEY.to_vec(),
                            lock_version: EXPIRED_TXN_VERSION,
                            min_commit_ts: 600,
                            use_async_commit: true,
                            ..Default::default()
                        }],
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if let Some(req) = req.downcast_ref::<kvrpcpb::ResolveLockRequest>() {
                    deadlines.lock().unwrap().push(
                        req.context
                            .as_ref()
                            .map_or(0, |c| c.max_execution_duration_ms),
                    );
                    let idx = rc.fetch_add(1, Ordering::SeqCst);
                    if idx == 0 {
                        // First region returns a KeyError; async-commit sync resolve must log &
                        // swallow it and continue resolving the remaining region.
                        return Ok(Box::new(kvrpcpb::ResolveLockResponse {
                            error: Some(kvrpcpb::KeyError {
                                abort: "concurrently resolved".to_owned(),
                                ..Default::default()
                            }),
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    return Ok(Box::new(kvrpcpb::ResolveLockResponse::default()) as Box<dyn Any>);
                }
                panic!("unexpected RPC");
            },
        )));

        let lock = kvrpcpb::LockInfo {
            key: PRIMARY_KEY.to_vec(),
            primary_lock: PRIMARY_KEY.to_vec(),
            lock_version: EXPIRED_TXN_VERSION,
            lock_ttl: 1,
            use_async_commit: true,
            ..Default::default()
        };
        let live = resolve_locks(
            vec![lock],
            Timestamp::from_version(1000),
            pd,
            Keyspace::Disable,
        )
        .await
        .expect("async-commit sync resolve must swallow KeyError and finish all regions");
        assert!(live.is_empty());
        assert_eq!(
            resolve_calls.load(Ordering::SeqCst),
            2,
            "both primary and secondary regions must receive ResolveLock"
        );
        assert_eq!(
            *seen_deadlines.lock().unwrap(),
            vec![MAX_WRITE_EXECUTION_TIME_MS, MAX_WRITE_EXECUTION_TIME_MS]
        );
    }

    #[tokio::test]
    async fn resolve_locks_for_read_does_not_ignore_undetermined_unknown_action_or_do_nothing() {
        for raw_action in [999i32, kvrpcpb::Action::LockNotExistDoNothing as i32] {
            let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
                move |req: &dyn Any| {
                    if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                        return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                            lock_ttl: 0,
                            commit_version: 0,
                            action: raw_action,
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    if req.is::<kvrpcpb::ResolveLockRequest>() {
                        return Ok(
                            Box::new(kvrpcpb::ResolveLockResponse::default()) as Box<dyn Any>
                        );
                    }
                    panic!("unexpected RPC in undetermined action read-verdict test");
                },
            )));

            let lock = kvrpcpb::LockInfo {
                key: vec![1u8],
                primary_lock: vec![1u8],
                lock_version: EXPIRED_TXN_VERSION,
                lock_ttl: 1,
                lock_type: kvrpcpb::Op::Put as i32,
                ..Default::default()
            };
            let outcome = resolve_locks_for_read(
                vec![lock],
                Timestamp::from_version(1000),
                pd,
                Keyspace::Disable,
                true,
                Backoff::no_backoff(),
                None,
                None,
                None,
            )
            .await
            .unwrap();
            assert!(
                outcome.ignorable.is_empty(),
                "undetermined action={raw_action} must not classify lock as ReadVerdict::Ignore"
            );
            assert!(
                outcome.accessible.is_empty(),
                "undetermined action={raw_action} must not classify lock as ReadVerdict::Access"
            );
        }
    }

    #[test]
    fn resolving_locks_state_lifecycle_and_concurrency() {
        let state = LockResolverState::default();
        assert!(state.resolving().is_empty());

        let lock1 = kvrpcpb::LockInfo {
            key: b"k1".to_vec(),
            primary_lock: b"p1".to_vec(),
            lock_version: 100,
            ..Default::default()
        };
        let lock2 = kvrpcpb::LockInfo {
            key: b"k2".to_vec(),
            primary_lock: b"p2".to_vec(),
            lock_version: 200,
            ..Default::default()
        };
        let lock3 = kvrpcpb::LockInfo {
            key: b"k3".to_vec(),
            primary_lock: b"p3".to_vec(),
            lock_version: 300,
            ..Default::default()
        };

        // Two concurrent snapshot reads sharing caller_start_ts = 500.
        let tok_a = state.record_resolving_locks(std::slice::from_ref(&lock1), 500);
        let tok_b = state.record_resolving_locks(std::slice::from_ref(&lock2), 500);
        assert_eq!(tok_a, 0);
        assert_eq!(tok_b, 1);

        let snap = state.resolving();
        assert_eq!(snap.len(), 2);
        assert!(snap.contains(&ResolvingLock {
            txn_id: 500,
            lock_txn_id: 100,
            key: b"k1".to_vec(),
            primary: b"p1".to_vec(),
        }));
        assert!(snap.contains(&ResolvingLock {
            txn_id: 500,
            lock_txn_id: 200,
            key: b"k2".to_vec(),
            primary: b"p2".to_vec(),
        }));

        // Update slot A in place.
        state.update_resolving_locks(std::slice::from_ref(&lock3), 500, tok_a);
        let snap = state.resolving();
        assert_eq!(snap.len(), 2);
        assert!(snap.contains(&ResolvingLock {
            txn_id: 500,
            lock_txn_id: 300,
            key: b"k3".to_vec(),
            primary: b"p3".to_vec(),
        }));
        assert!(snap.contains(&ResolvingLock {
            txn_id: 500,
            lock_txn_id: 200,
            key: b"k2".to_vec(),
            primary: b"p2".to_vec(),
        }));

        // Completing slot A keeps slot B intact.
        state.resolve_locks_done(500, tok_a);
        assert_eq!(
            state.resolving(),
            vec![ResolvingLock {
                txn_id: 500,
                lock_txn_id: 200,
                key: b"k2".to_vec(),
                primary: b"p2".to_vec(),
            }]
        );

        // Completing slot B removes the caller_start_ts bucket completely.
        state.resolve_locks_done(500, tok_b);
        assert!(state.resolving().is_empty());

        // Keyspace truncation strips 4-byte prefix and safely handles short keys.
        let ks = Keyspace::Enable { keyspace_id: 7 };
        let enc_lock = kvrpcpb::LockInfo {
            key: Key::from(b"row1".to_vec())
                .encode_keyspace(ks, KeyMode::Txn)
                .into(),
            primary_lock: Key::from(b"pk1".to_vec())
                .encode_keyspace(ks, KeyMode::Txn)
                .into(),
            lock_version: 400,
            ..Default::default()
        };
        let short_lock = kvrpcpb::LockInfo {
            key: b"xy".to_vec(),
            primary_lock: b"z".to_vec(),
            lock_version: 401,
            ..Default::default()
        };
        let tok_ks = state.record_resolving_locks_in_keyspace(&[enc_lock, short_lock], 600, ks);
        let snap = state.resolving();
        assert_eq!(
            snap,
            vec![
                ResolvingLock {
                    txn_id: 600,
                    lock_txn_id: 400,
                    key: b"row1".to_vec(),
                    primary: b"pk1".to_vec(),
                },
                ResolvingLock {
                    txn_id: 600,
                    lock_txn_id: 401,
                    key: b"xy".to_vec(),
                    primary: b"z".to_vec(),
                },
            ]
        );
        state.resolve_locks_done(600, tok_ks);
        assert!(state.resolving().is_empty());
    }

    #[tokio::test]
    async fn resolving_locks_guard_cleans_up_on_drop_and_snapshot_read_records() {
        use crate::request::Plan;
        use crate::request::PlanBuilder;
        use crate::transaction::requests::new_get_request;

        let pd = Arc::new(MockPdClient::new(MockKvClient::default()));
        {
            let mut guard = ResolvingLocksGuard::new(pd.clone());
            guard.record_or_update(
                777,
                &[kvrpcpb::LockInfo {
                    key: b"gk".to_vec(),
                    primary_lock: b"gp".to_vec(),
                    lock_version: 88,
                    ..Default::default()
                }],
                Keyspace::Disable,
            );
            assert_eq!(pd.lock_resolver_state().unwrap().resolving().len(), 1);
        }
        assert!(
            pd.lock_resolver_state().unwrap().resolving().is_empty(),
            "dropping ResolvingLocksGuard must clear resolving entries"
        );

        // Snapshot Get through ResolveLock::execute with read_hints: Some records during
        // CheckTxnStatus + backoff sleep and clears on completion; write path (read_hints: None)
        // must NOT record.
        for is_read in [true, false] {
            let observed_during_resolve =
                Arc::new(std::sync::Mutex::new(Vec::<ResolvingLock>::new()));
            let observed_c = observed_during_resolve.clone();
            let pd_cell: Arc<std::sync::OnceLock<Arc<MockPdClient>>> =
                Arc::new(std::sync::OnceLock::new());
            let pd_cell_c = pd_cell.clone();
            let get_calls = Arc::new(AtomicUsize::new(0));
            let get_calls_c = get_calls.clone();

            let kv = MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                if req.is::<kvrpcpb::GetRequest>() {
                    if get_calls_c.fetch_add(1, Ordering::SeqCst) == 0 {
                        return Ok(Box::new(kvrpcpb::GetResponse {
                            error: Some(Box::new(kvrpcpb::KeyError {
                                locked: Some(kvrpcpb::LockInfo {
                                    key: b"rk".to_vec(),
                                    primary_lock: b"rp".to_vec(),
                                    lock_version: 555,
                                    lock_ttl: 60_000,
                                    lock_type: kvrpcpb::Op::Put as i32,
                                    ..Default::default()
                                }),
                                ..Default::default()
                            })),
                            ..Default::default()
                        }) as Box<dyn Any>);
                    }
                    return Ok(Box::new(kvrpcpb::GetResponse {
                        value: b"val".to_vec(),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
                    if let Some(pd_ref) = pd_cell_c.get() {
                        *observed_c.lock().unwrap() =
                            pd_ref.lock_resolver_state().unwrap().resolving();
                    }
                    return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                        lock_ttl: 0,
                        commit_version: 0,
                        action: kvrpcpb::Action::LockNotExistRollback as i32,
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                if req.is::<kvrpcpb::ResolveLockRequest>() {
                    return Ok(Box::new(kvrpcpb::ResolveLockResponse::default()) as Box<dyn Any>);
                }
                panic!("unexpected RPC in snapshot resolving test");
            });

            let pd = Arc::new(MockPdClient::new(kv));
            pd_cell.set(pd.clone()).ok().unwrap();

            let ts = Timestamp::from_version(999);
            let req = new_get_request(b"rk".to_vec(), 999);
            let resp = if is_read {
                PlanBuilder::new(pd.clone(), Keyspace::Disable, req)
                    .resolve_lock_for_read(
                        ts,
                        Backoff::no_jitter_backoff(1, 1, 3),
                        Keyspace::Disable,
                        ReadLockHints::new(999),
                        false,
                    )
                    .retry_multi_region(Backoff::no_backoff())
                    .merge(CollectSingle)
                    .plan()
                    .execute()
                    .await
                    .unwrap()
            } else {
                PlanBuilder::new(pd.clone(), Keyspace::Disable, req)
                    .resolve_lock(ts, Backoff::no_jitter_backoff(1, 1, 3), Keyspace::Disable)
                    .retry_multi_region(Backoff::no_backoff())
                    .merge(CollectSingle)
                    .plan()
                    .execute()
                    .await
                    .unwrap()
            };
            assert_eq!(resp.value, b"val");

            let seen = observed_during_resolve.lock().unwrap().clone();
            if is_read {
                assert_eq!(
                    seen,
                    vec![ResolvingLock {
                        txn_id: 999,
                        lock_txn_id: 555,
                        key: b"rk".to_vec(),
                        primary: b"rp".to_vec(),
                    }],
                    "snapshot read path must record resolving lock while resolving"
                );
            } else {
                assert!(
                    seen.is_empty(),
                    "non-read path (read_hints = None) must not record resolving lock"
                );
            }
            assert!(
                pd.lock_resolver_state().unwrap().resolving().is_empty(),
                "resolving locks must be empty after request finishes"
            );
        }
    }
}
