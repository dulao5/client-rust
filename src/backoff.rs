// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

// https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use rand::thread_rng;
use rand::Rng;

use crate::metrics::BackoffType;
use crate::metrics::BACKOFF_COUNT;

pub const DEFAULT_REGION_BACKOFF: Backoff = Backoff::no_jitter_backoff(2, 500, 10);
pub const DEFAULT_STORE_BACKOFF: Backoff = Backoff::no_jitter_backoff(2, 1000, 10);
pub const OPTIMISTIC_BACKOFF: Backoff = Backoff::no_jitter_backoff(2, 500, 10);
pub const PESSIMISTIC_BACKOFF: Backoff = Backoff::no_jitter_backoff(2, 500, 10);

#[derive(Clone, Debug)]
struct SnapshotStatsSink(Arc<crate::SnapshotRuntimeStats>);

impl PartialEq for SnapshotStatsSink {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for SnapshotStatsSink {}

// go: pd/client retry.InitialBackoffer L3
/// When a request is retried, we can backoff for some time to avoid saturating the network.
///
/// `Backoff` is an object which determines how long to wait for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Backoff {
    kind: BackoffKind,
    current_attempts: u32,
    max_attempts: u32,
    base_delay_ms: u64,
    current_delay_ms: u64,
    max_delay_ms: u64,
    txn_start_ts: Option<u64>,
    stats_sink: Option<SnapshotStatsSink>,
}

/// Computed delay and `client-go` `"backoff"` debug log metadata for one backoff step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BackoffStep {
    pub(crate) delay: Duration,
    pub(crate) base: u64,
    pub(crate) sleep: u64,
    pub(crate) attempts: u32,
}

impl Backoff {
    // Returns the delay period for next retry. If the maximum retry count is hit returns None.
    //
    // A [`time_budget`](Backoff::time_budget) backoff has no single curve: this takes the
    // `regionMiss` one. The crate's own retry loops call `next_delay_for` with the error's
    // kind instead.
    pub fn next_delay_duration(&mut self) -> Option<Duration> {
        self.next_delay_duration_with_meta().map(|step| step.delay)
    }

    pub(crate) fn next_delay_duration_with_meta(&mut self) -> Option<BackoffStep> {
        if let BackoffKind::TimeBudget(_) = self.kind {
            return self.next_step(BackoffType::RegionMiss, None);
        }
        if self.current_attempts >= self.max_attempts {
            return None;
        }
        let attempts = self.current_attempts;
        let base = self.base_delay_ms;
        self.current_attempts += 1;

        let delay_ms = match self.kind {
            BackoffKind::None => return None,
            BackoffKind::TimeBudget(_) => unreachable!(),
            BackoffKind::NoJitter => {
                let delay_ms = self.max_delay_ms.min(self.current_delay_ms);
                self.current_delay_ms <<= 1;
                delay_ms
            }
            BackoffKind::FullJitter => {
                let delay_ms = self.max_delay_ms.min(self.current_delay_ms);

                let mut rng = thread_rng();
                let delay_ms: u64 = rng.gen_range(0..delay_ms);
                self.current_delay_ms <<= 1;
                delay_ms
            }
            BackoffKind::EqualJitter => {
                let delay_ms = self.max_delay_ms.min(self.current_delay_ms);
                let half_delay_ms = delay_ms >> 1;

                let mut rng = thread_rng();
                let delay_ms: u64 = rng.gen_range(0..half_delay_ms) + half_delay_ms;
                self.current_delay_ms <<= 1;
                delay_ms
            }
            BackoffKind::DecorrelatedJitter => {
                let mut rng = thread_rng();
                let delay_ms: u64 = rng
                    .gen_range(0..self.current_delay_ms * 3 - self.base_delay_ms)
                    + self.base_delay_ms;

                let delay_ms = delay_ms.min(self.max_delay_ms);
                self.current_delay_ms = delay_ms;
                delay_ms
            }
        };

        Some(BackoffStep {
            delay: Duration::from_millis(delay_ms),
            base,
            sleep: delay_ms,
            attempts,
        })
    }

    /// Attach the transaction's start timestamp (mirroring `client-go`'s `retry.TxnStartKey` on
    /// `context.Context`) so `"retry later"` logs include `txnStartTS`.
    #[must_use]
    pub fn with_txn_start_ts(mut self, txn_start_ts: u64) -> Self {
        self.txn_start_ts = Some(txn_start_ts);
        self
    }

    pub(crate) fn set_txn_start_ts(&mut self, txn_start_ts: u64) {
        self.txn_start_ts = Some(txn_start_ts);
    }

    /// The transaction start timestamp attached to this backoff, if any.
    pub fn txn_start_ts(&self) -> Option<u64> {
        self.txn_start_ts
    }

    /// The delay before retrying after an error of kind `t`. A
    /// [`time_budget`](Backoff::time_budget) backoff uses client-go's curve for `t` and charges
    /// the delay to its budget; every other backoff ignores `t`
    /// ([`next_delay_duration`](Backoff::next_delay_duration)).
    #[cfg(test)]
    pub(crate) fn next_delay_for(&mut self, t: BackoffType) -> Option<Duration> {
        self.next_delay_capped(t, None)
    }

    /// [`next_delay_for`](Backoff::next_delay_for), with the sleep capped at `cap`: client-go's
    /// `BackoffWithMaxSleepTxnLockFast` (backoff.go:127), which charges the capped sleep.
    #[cfg(test)]
    pub(crate) fn next_delay_capped(
        &mut self,
        t: BackoffType,
        cap: Option<Duration>,
    ) -> Option<Duration> {
        self.next_step(t, cap).map(|step| step.delay)
    }

    /// Reserve the next backoff step for `t` (capped at `cap`) without sleeping or emitting
    /// logs yet. Call [`finish_step`](Backoff::finish_step) to sleep and emit `"backoff"` /
    /// `"retry later"`, or [`record_error`](Backoff::record_error) if the retry skips sleeping.
    pub(crate) fn next_step(
        &mut self,
        t: BackoffType,
        cap: Option<Duration>,
    ) -> Option<BackoffStep> {
        let BackoffKind::TimeBudget(budget) = &mut self.kind else {
            let mut step = self.next_delay_duration_with_meta()?;
            if let Some(cap) = cap {
                step.delay = step.delay.min(cap);
            }
            return Some(step);
        };
        let step = budget.next_step(t, cap.map(|c| c.as_millis() as u64))?;
        self.current_attempts += 1;
        Some(step)
    }

    /// Emit client-go `newBackoffFn`'s `"backoff"` debug log (`config/retry/config.go:190`).
    pub(crate) fn log_backoff_step(step: &BackoffStep) {
        log::debug!(
            base = step.base,
            sleep = step.sleep,
            attempts = step.attempts;
            "backoff"
        );
    }

    /// Record `err` with its UTC RFC3339Nano timestamp in the time-budget history
    /// (`config/retry/backoff.go:183`).
    pub(crate) fn record_error(&self, err: &crate::Error) {
        if let BackoffKind::TimeBudget(TimeBudget {
            state: Some(state), ..
        }) = &self.kind
        {
            let entry = format!(
                "{err} at {}",
                crate::util::log::Rfc3339NanoUtc(std::time::SystemTime::now())
            );
            state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .errors
                .push(entry);
        }
    }

    /// Attach an optional [`SnapshotRuntimeStats`](crate::SnapshotRuntimeStats) sink so every
    /// completed backoff step records its count and sleep duration (`client-go`
    /// `KVSnapshot.recordBackoffInfo`). Preserved across [`clone`](Clone::clone),
    /// [`start`](Backoff::start), and [`fork`](Backoff::fork).
    pub(crate) fn with_snapshot_runtime_stats(
        mut self,
        stats: Option<Arc<crate::SnapshotRuntimeStats>>,
    ) -> Self {
        self.stats_sink = stats.map(SnapshotStatsSink);
        self
    }

    pub(crate) fn record_backoff_stat(&self, t: BackoffType, delay: Duration) {
        if let Some(sink) = &self.stats_sink {
            sink.0
                .record_backoff(t.go_config(), delay.as_millis() as u64);
        }
    }

    /// Complete a reserved step: log `"backoff"`, record the error, observe metrics, sleep,
    /// record `ExecDetails` backoff accounting, and log `"retry later"`.
    pub(crate) async fn finish_step(&self, t: BackoffType, step: BackoffStep, err: &crate::Error) {
        Self::log_backoff_step(&step);
        self.record_error(err);
        crate::metrics::backoff(t, step.delay);
        let bo_guard = crate::util::exec_details::BackoffGuard::new(step.delay);
        tokio::time::sleep(step.delay).await;
        bo_guard.complete();
        self.record_backoff_stat(t, step.delay);
        self.log_retry_later(t, err);
    }

    // go: client-go retry.Backoffer.Backoff L2
    /// client-go `Backoffer.Backoff(cfg, err)`: sleeps for the next delay of kind `t`, or
    /// returns `err` wrapped as this budget's exhaustion (`Error::BackoffExhausted`).
    pub async fn backoff(&mut self, t: BackoffType, err: crate::Error) -> crate::Result<()> {
        match self.next_step(t, None) {
            Some(step) => {
                self.finish_step(t, step, &err).await;
                Ok(())
            }
            None => Err(self.exhausted_for(Some(t), err)),
        }
    }

    // go: client-go retry.Backoffer.BackoffWithMaxSleepTxnLockFast L2
    /// client-go `Backoffer.BackoffWithMaxSleepTxnLockFast(maxSleepMs, err)`.
    pub async fn backoff_with_max_sleep_txn_lock_fast(
        &mut self,
        max_sleep_ms: u64,
        err: crate::Error,
    ) -> crate::Result<()> {
        let t = BackoffType::TikvLockFast;
        match self.next_step(t, Some(Duration::from_millis(max_sleep_ms))) {
            Some(step) => {
                self.finish_step(t, step, &err).await;
                Ok(())
            }
            None => Err(self.exhausted_for(Some(t), err)),
        }
    }

    /// Emit client-go `Backoffer.BackoffWithCfgAndMaxSleep`'s `"retry later"` debug log
    /// (`config/retry/backoff.go:229`).
    pub(crate) fn log_retry_later(&self, t: BackoffType, err: &crate::Error) {
        log::debug!(
            error:% = err,
            totalSleep = self.total_sleep_ms(),
            excludedSleep = self.excluded_sleep_ms(),
            maxSleep = self.max_sleep_ms(),
            "type" = t.go_config(),
            txnStartTS:% = TxnStartTsDisplay(self.txn_start_ts);
            "retry later"
        );
    }

    // go: client-go retry.Backoffer.GetTotalSleep L1
    /// client-go `Backoffer.GetTotalSleep()` in ms: what a time budget has slept so far
    /// (0 for other backoffs or before any sleep).
    pub fn total_sleep_ms(&self) -> u64 {
        match &self.kind {
            BackoffKind::TimeBudget(TimeBudget {
                state: Some(state), ..
            }) => {
                state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .total_sleep_ms
            }
            _ => 0,
        }
    }

    /// Excluded sleep (e.g. `serverBusy`) accumulated by a time budget in ms
    /// (0 for other backoffs or before any sleep).
    pub fn excluded_sleep_ms(&self) -> u64 {
        match &self.kind {
            BackoffKind::TimeBudget(TimeBudget {
                state: Some(state), ..
            }) => {
                state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .excluded_sleep_ms
            }
            _ => 0,
        }
    }

    /// Configured max sleep budget in ms (0 for non-budget backoffs).
    pub fn max_sleep_ms(&self) -> u64 {
        match &self.kind {
            BackoffKind::TimeBudget(TimeBudget { max_sleep_ms, .. }) => *max_sleep_ms,
            _ => 0,
        }
    }

    /// Whether this is a [`time_budget`](Backoff::time_budget) backoff.
    pub fn is_time_budget(&self) -> bool {
        matches!(self.kind, BackoffKind::TimeBudget(_))
    }

    /// A [`time_budget`](Backoff::time_budget) not [started](Backoff::start) yet (a template).
    pub(crate) fn is_unstarted_time_budget(&self) -> bool {
        matches!(&self.kind, BackoffKind::TimeBudget(budget) if budget.state.is_none())
    }

    // go: client-go retry.Backoffer.longestSleepCfg L2
    /// The kind of error this budget slept on longest, `serverBusy` aside (client-go
    /// `longestSleepCfg`, backoff.go:368-383); `None` for other backoffs or before any sleep.
    pub(crate) fn longest_sleep(&self) -> Option<BackoffType> {
        let BackoffKind::TimeBudget(TimeBudget {
            state: Some(state), ..
        }) = &self.kind
        else {
            return None;
        };
        let state = state.lock().unwrap_or_else(|e| e.into_inner());
        BackoffType::ALL
            .into_iter()
            .filter(|t| *t != BackoffType::ServerBusy)
            .map(|t| (t, state.slept_ms[t as usize]))
            .filter(|(_, ms)| *ms > 0)
            .max_by_key(|(_, ms)| *ms)
            .map(|(t, _)| t)
    }

    /// Runs `f` on a started time budget's state; `None` for other backoffs or a template.
    fn with_budget_state<R>(&self, f: impl FnOnce(&BudgetState) -> R) -> Option<R> {
        let BackoffKind::TimeBudget(TimeBudget {
            state: Some(state), ..
        }) = &self.kind
        else {
            return None;
        };
        Some(f(&state.lock().unwrap_or_else(|e| e.into_inner())))
    }

    // go: client-go retry.Backoffer.GetBackoffTimes L1
    /// client-go `Backoffer.GetBackoffTimes()` (backoff.go:327): how many times this time
    /// budget backed off, per kind, keyed by client-go's config name (`regionMiss`,
    /// `txnLockFast`, ...). Kinds never used are absent; empty for other backoffs or before
    /// any sleep. A [fork](Backoff::fork) starts with its parent's counts and counts on its own.
    pub fn backoff_times(&self) -> BTreeMap<&'static str, u32> {
        self.with_budget_state(|state| {
            BackoffType::ALL
                .into_iter()
                .filter(|t| state.backoff_times[*t as usize] > 0)
                .map(|t| (t.go_config(), state.backoff_times[t as usize]))
                .collect()
        })
        .unwrap_or_default()
    }

    // go: client-go retry.Backoffer.GetTotalBackoffTimes L1
    /// client-go `Backoffer.GetTotalBackoffTimes()` (backoff.go:332): the sum of
    /// [`backoff_times`](Backoff::backoff_times).
    pub fn total_backoff_times(&self) -> u32 {
        self.with_budget_state(|state| state.backoff_times.iter().sum())
            .unwrap_or(0)
    }

    // go: client-go retry.Backoffer.GetBackoffSleepMS L1
    /// client-go `Backoffer.GetBackoffSleepMS()` (backoff.go:341): sleep in ms per kind,
    /// keyed like [`backoff_times`](Backoff::backoff_times). As in client-go, a kind that
    /// backed off is listed even if it slept 0 ms; kinds that never backed off are absent.
    pub fn backoff_sleep_ms(&self) -> BTreeMap<&'static str, u64> {
        self.with_budget_state(|state| {
            BackoffType::ALL
                .into_iter()
                .filter(|t| state.backoff_times[*t as usize] > 0)
                .map(|t| (t.go_config(), state.slept_ms[t as usize]))
                .collect()
        })
        .unwrap_or_default()
    }

    /// The error to return when this backoff refuses another retry after `error`,
    /// associating the exhaustion with `t` when known. A [`time_budget`](Backoff::time_budget)
    /// reports, as client-go does, the kind of error it slept on longest
    /// ([`Error::BackoffExhausted`]; backoff.go:175-180), with `error` as the last one. Any
    /// other backoff, or an undetermined outcome (which commit paths must recognise as such),
    /// returns `error` unchanged.
    pub(crate) fn exhausted_for(
        &self,
        t: Option<BackoffType>,
        error: crate::Error,
    ) -> crate::Error {
        if let BackoffKind::TimeBudget(TimeBudget {
            max_sleep_ms,
            state: Some(state),
        }) = &self.kind
        {
            if *max_sleep_ms > 0 && log::log_enabled!(log::Level::Warn) {
                let s = state.lock().unwrap_or_else(|e| e.into_inner());
                let longest = BackoffType::ALL
                    .into_iter()
                    .filter(|kind| *kind != BackoffType::ServerBusy)
                    .map(|kind| (kind, s.slept_ms[kind as usize]))
                    .filter(|(_, ms)| *ms > 0)
                    .max_by_key(|(_, ms)| *ms);
                let cfg_type = t
                    .or(s.last_exhausted_type)
                    .or(longest.map(|(kind, _)| kind));
                let msg = format_max_sleep_exceeded_msg(
                    cfg_type,
                    *max_sleep_ms,
                    s.total_sleep_ms,
                    s.excluded_sleep_ms,
                    &s.backoff_times,
                    &s.errors,
                    longest,
                    log::log_enabled!(log::Level::Debug),
                );
                log::warn!("{msg}");
            }
        }
        if crate::request::plan::is_undetermined_region_error(&error) {
            return error;
        }
        match self.longest_sleep() {
            Some(kind) => crate::Error::BackoffExhausted {
                kind,
                last: Box::new(error),
            },
            None => error,
        }
    }

    /// A budget for one new request: for a [`time_budget`](Backoff::time_budget) backoff, a
    /// fresh budget (client-go's `NewBackofferWithVars` at the start of each read) whose
    /// clones all draw from it; any other backoff is just cloned.
    pub fn start(&self) -> Backoff {
        let mut b = self.clone();
        if let BackoffKind::TimeBudget(budget) = &mut b.kind {
            budget.state = Some(Arc::new(Mutex::new(BudgetState::default())));
        }
        b.current_attempts = 0;
        b
    }

    // go: client-go retry.Backoffer.Clone L2
    /// A budget for one of several requests sent in parallel on behalf of this one
    /// (client-go's `Backoffer.Fork`, backoff.go:278): it keeps the sleep spent so far but
    /// counts on its own from now on, and every kind's curve starts again from its base. Any
    /// other backoff is just cloned.
    // go: client-go retry.Backoffer.Fork L1
    pub fn fork(&self) -> Backoff {
        let BackoffKind::TimeBudget(budget) = &self.kind else {
            return self.clone();
        };
        let state = budget.state.as_ref().map(|state| {
            let state = state.lock().unwrap_or_else(|e| e.into_inner());
            Arc::new(Mutex::new(BudgetState {
                total_sleep_ms: state.total_sleep_ms,
                excluded_sleep_ms: state.excluded_sleep_ms,
                attempts: [0; BACKOFF_COUNT],
                // `Fork` copies `backoffSleepMS`, `backoffTimes`, and `errors`
                // (backoff.go:285-288).
                slept_ms: state.slept_ms,
                backoff_times: state.backoff_times,
                errors: state.errors.clone(),
                last_exhausted_type: None,
            }))
        });
        Backoff {
            kind: BackoffKind::TimeBudget(TimeBudget { state, ..*budget }),
            stats_sink: self.stats_sink.clone(),
            ..*self
        }
    }

    // go: client-go tikv.NewBackoffer L2
    // go: client-go tikv.NewBackofferWithVars L2
    // go: client-go retry.NewBackoffer L2
    // go: client-go retry.NewBackofferWithVars L2
    /// client-go's `Backoffer` (config/retry/backoff.go), the budget of TiDB's reads:
    /// - each kind of error has its own exponential curve and attempt count
    ///   (config/retry/config.go:122-140, see [`go_curve`]);
    /// - retries go on while the total **sleep time** stays under `max_sleep_ms`
    ///   (`BackoffWithCfgAndMaxSleep`, backoff.go:146), e.g. 20 000 ms for a point get
    ///   (`getMaxBackoff`, txnsnapshot/snapshot.go:698) and a coprocessor task
    ///   (`CopNextMaxBackoff`);
    /// - `serverBusy` sleeps are not counted, up to 10 minutes of them
    ///   (`isSleepExcluded`, config.go:144; backoff.go:148-150): a busy TiKV is waited for.
    ///
    /// The check comes before each sleep, as in client-go: the sleep that crosses the budget
    /// is still taken, the next one is refused.
    ///
    /// **Sharing.** Like client-go's `bo`, one budget covers a read and everything done on
    /// its behalf (its region retries, its lock resolution's requests and its lock waits):
    /// once [started](Backoff::start), all clones of a budget draw from the same total.
    /// Requests sent in parallel get a [fork](Backoff::fork). A budget not started yet (the
    /// template kept in `RetryOptions`) is independent per clone and starts on first use.
    pub const fn time_budget(max_sleep_ms: u64) -> Backoff {
        Backoff {
            kind: BackoffKind::TimeBudget(TimeBudget {
                max_sleep_ms,
                state: None,
            }),
            current_attempts: 0,
            max_attempts: u32::MAX,
            base_delay_ms: 0,
            current_delay_ms: 0,
            max_delay_ms: 0,
            txn_start_ts: None,
            stats_sink: None,
        }
    }

    /// True if we should not backoff at all (usually indicates that we should not retry a request).
    pub fn is_none(&self) -> bool {
        self.kind == BackoffKind::None
    }

    /// Returns the number of attempts
    pub fn current_attempts(&self) -> u32 {
        self.current_attempts
    }

    // go: client-go retry.NewNoopBackoff L2
    /// Don't wait. Usually indicates that we should not retry a request.
    pub const fn no_backoff() -> Backoff {
        Backoff {
            kind: BackoffKind::None,
            current_attempts: 0,
            max_attempts: 0,
            base_delay_ms: 0,
            current_delay_ms: 0,
            max_delay_ms: 0,
            txn_start_ts: None,
            stats_sink: None,
        }
    }

    // Exponential backoff means that the retry delay should multiply a constant
    // after each attempt, up to a maximum value. After each attempt, the new retry
    // delay should be:
    //
    // new_delay = min(max_delay, base_delay * 2 ** attempts)
    pub const fn no_jitter_backoff(
        base_delay_ms: u64,
        max_delay_ms: u64,
        max_attempts: u32,
    ) -> Backoff {
        Backoff {
            kind: BackoffKind::NoJitter,
            current_attempts: 0,
            max_attempts,
            base_delay_ms,
            current_delay_ms: base_delay_ms,
            max_delay_ms,
            txn_start_ts: None,
            stats_sink: None,
        }
    }

    // Adds Jitter to the basic exponential backoff. Returns a random value between
    // zero and the calculated exponential backoff:
    //
    // temp = min(max_delay, base_delay * 2 ** attempts)
    // new_delay = random_between(0, temp)
    pub fn full_jitter_backoff(
        base_delay_ms: u64,
        max_delay_ms: u64,
        max_attempts: u32,
    ) -> Backoff {
        assert!(
            base_delay_ms > 0 && max_delay_ms > 0,
            "Both base_delay_ms and max_delay_ms must be positive"
        );

        Backoff {
            kind: BackoffKind::FullJitter,
            current_attempts: 0,
            max_attempts,
            base_delay_ms,
            current_delay_ms: base_delay_ms,
            max_delay_ms,
            txn_start_ts: None,
            stats_sink: None,
        }
    }

    // Equal Jitter limits the random value should be equal or greater than half of
    // the calculated exponential backoff:
    //
    // temp = min(max_delay, base_delay * 2 ** attempts)
    // new_delay = random_between(temp / 2, temp)
    pub fn equal_jitter_backoff(
        base_delay_ms: u64,
        max_delay_ms: u64,
        max_attempts: u32,
    ) -> Backoff {
        assert!(
            base_delay_ms > 1 && max_delay_ms > 1,
            "Both base_delay_ms and max_delay_ms must be greater than 1"
        );

        Backoff {
            kind: BackoffKind::EqualJitter,
            current_attempts: 0,
            max_attempts,
            base_delay_ms,
            current_delay_ms: base_delay_ms,
            max_delay_ms,
            txn_start_ts: None,
            stats_sink: None,
        }
    }

    // Decorrelated Jitter is always calculated with the previous backoff
    // (the initial value is base_delay):
    //
    // temp = random_between(base_delay, previous_delay * 3)
    // new_delay = min(max_delay, temp)
    pub fn decorrelated_jitter_backoff(
        base_delay_ms: u64,
        max_delay_ms: u64,
        max_attempts: u32,
    ) -> Backoff {
        assert!(base_delay_ms > 0, "base_delay_ms must be positive");

        Backoff {
            kind: BackoffKind::DecorrelatedJitter,
            current_attempts: 0,
            max_attempts,
            base_delay_ms,
            current_delay_ms: base_delay_ms,
            max_delay_ms,
            txn_start_ts: None,
            stats_sink: None,
        }
    }
}

struct TxnStartTsDisplay(Option<u64>);

impl std::fmt::Display for TxnStartTsDisplay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            Some(ts) => write!(f, "{ts}"),
            None => f.write_str("null"),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn format_max_sleep_exceeded_msg(
    cfg_type: Option<BackoffType>,
    max_sleep_ms: u64,
    total_sleep_ms: u64,
    excluded_sleep_ms: u64,
    backoff_times: &[u32; BACKOFF_COUNT],
    errors: &[String],
    longest: Option<(BackoffType, u64)>,
    include_all_errors: bool,
) -> String {
    use std::fmt::Write as _;

    let cfg = cfg_type.map(BackoffType::go_config).unwrap_or("unknown");
    let max_backoff_time_exceeded =
        total_sleep_ms.saturating_sub(excluded_sleep_ms) >= max_sleep_ms;
    let max_excluded_time_exceeded = cfg_type == Some(BackoffType::ServerBusy)
        && excluded_sleep_ms >= SERVER_BUSY_EXCLUDED_MS
        && excluded_sleep_ms >= max_sleep_ms;

    let mut msg = format!("{cfg} backoffer.maxSleep {max_sleep_ms}ms is exceeded, errors:");
    let start_idx = if include_all_errors {
        0
    } else {
        errors.len().saturating_sub(3)
    };
    for err in &errors[start_idx..] {
        msg.push('\n');
        msg.push_str(err);
    }

    let mut backoff_detail = String::new();
    let mut total_times: u32 = 0;
    for kind in BackoffType::ALL {
        let times = backoff_times[kind as usize];
        if times > 0 {
            total_times += times;
            if !backoff_detail.is_empty() {
                backoff_detail.push_str(", ");
            }
            let _ = write!(backoff_detail, "{}:{times}", kind.go_config());
        }
    }

    let _ = write!(
        msg,
        "\ntotal-backoff-times: {total_times}, backoff-detail: {backoff_detail}, \
         maxBackoffTimeExceeded: {max_backoff_time_exceeded}, \
         maxExcludedTimeExceeded: {max_excluded_time_exceeded}"
    );
    if let Some((kind, ms)) = longest {
        let _ = write!(
            msg,
            "\nlongest sleep type: {}, time: {ms}ms",
            kind.go_config()
        );
    }
    msg
}

/// The pattern for computing backoff times.
#[derive(Debug, Clone, PartialEq, Eq)]
enum BackoffKind {
    None,
    NoJitter,
    FullJitter,
    EqualJitter,
    DecorrelatedJitter,
    TimeBudget(TimeBudget),
}

/// A client-go `Backoffer`: the budget and, once started, the state its clones share.
#[derive(Debug, Clone)]
struct TimeBudget {
    max_sleep_ms: u64,
    state: Option<Arc<Mutex<BudgetState>>>,
}

/// Two budgets are equal when they allow the same (the state is not compared), so that
/// `RetryOptions` keep comparing by configuration.
impl PartialEq for TimeBudget {
    fn eq(&self, other: &Self) -> bool {
        self.max_sleep_ms == other.max_sleep_ms
    }
}

impl Eq for TimeBudget {}

/// client-go `Backoffer`'s counters: total and excluded sleep, attempts per kind of error
/// (its `fn` map of per-config backoff functions).
#[derive(Debug, Clone, Default)]
struct BudgetState {
    total_sleep_ms: u64,
    excluded_sleep_ms: u64,
    attempts: [u32; BACKOFF_COUNT],
    /// Sleep per kind (`backoffSleepMS`), for the error reported when the budget runs out.
    slept_ms: [u64; BACKOFF_COUNT],
    /// Number of backoffs per kind (`backoffTimes`), for the exhaustion summary.
    backoff_times: [u32; BACKOFF_COUNT],
    /// Recorded error lines (`"<err> at <RFC3339Nano>"`), matching client-go `b.errors`.
    errors: Vec<String>,
    /// The backoff type that hit the budget limit, for exhaustion warning logs.
    last_exhausted_type: Option<BackoffType>,
}

/// `serverBusy` sleeps excluded from the budget, at most (`isSleepExcluded`, config.go:144).
const SERVER_BUSY_EXCLUDED_MS: u64 = 600_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Jitter {
    No,
    Equal,
}

// go: client-go retry.Config.createBackoffFn L2
// go: client-go retry.NewBackoffFnCfg L3
/// client-go's curve for a kind of error: `(base ms, cap ms, jitter)`
/// (config/retry/config.go:122-140).
// go: client-go retry.newBackoffFn L2
const fn go_curve(t: BackoffType) -> (u64, u64, Jitter) {
    match t {
        // BoTiKVRPC (config.go:122).
        BackoffType::TikvRpc => (100, 2000, Jitter::Equal),
        // BoTxnLockFast (config.go:140); its base comes from `tidb_backoff_lock_fast`,
        // default 10 (`DefBackoffLockFast`, kv/variables.go:70).
        BackoffType::TikvLockFast => (10, 3000, Jitter::Equal),
        // BoRegionMiss (config.go:127).
        BackoffType::RegionMiss => (2, 500, Jitter::No),
        // BoRegionScheduling (config.go:128).
        BackoffType::RegionScheduling => (2, 500, Jitter::No),
        // BoTiKVServerBusy (config.go:129).
        BackoffType::ServerBusy => (2000, 10000, Jitter::Equal),
        // BoStaleCmd (config.go:134).
        BackoffType::StaleCommand => (2, 1000, Jitter::No),
        // BoTxnNotFound (config.go:133).
        BackoffType::TxnNotFound => (2, 500, Jitter::No),
        // BoMaxRegionNotInitialized (config.go:137).
        BackoffType::RegionNotInitialized => (2, 1000, Jitter::No),
        // BoPDRPC (config.go:125).
        // go: client-go retry.BoPDRPC L1
        BackoffType::PdRpc => (500, 3000, Jitter::Equal),
        // BoTiKVDiskFull (config.go:130).
        // go: client-go retry.BoTiKVDiskFull L1
        BackoffType::DiskFull => (500, 5000, Jitter::No),
        // BoMaxTsNotSynced (config.go:135).
        // go: client-go retry.BoMaxTsNotSynced L1
        BackoffType::MaxTimestampNotSynced => (2, 500, Jitter::No),
        // BoRegionRecoveryInProgress (config.go:131).
        // go: client-go retry.BoRegionRecoveryInProgress L1
        BackoffType::RegionRecoveryInProgress => (100, 10000, Jitter::Equal),
        // BoIsWitness (config.go:138).
        // go: client-go retry.BoIsWitness L1
        BackoffType::IsWitness => (1000, 10000, Jitter::Equal),
    }
}

impl TimeBudget {
    /// `Backoffer.BackoffWithCfgAndMaxSleep` (backoff.go:134-205) without the sleep itself:
    /// the sleep for `t`, at most `cap_ms`, charged to the budget.
    // go: client-go retry.Backoffer.BackoffWithCfgAndMaxSleep L2
    fn next_step(&mut self, t: BackoffType, cap_ms: Option<u64>) -> Option<BackoffStep> {
        let max_sleep_ms = self.max_sleep_ms;
        let state = self
            .state
            .get_or_insert_with(|| Arc::new(Mutex::new(BudgetState::default())));
        let mut state = state.lock().unwrap_or_else(|e| e.into_inner());
        let excluded = t == BackoffType::ServerBusy;
        // backoff.go:146-151.
        let budget_spent = state.total_sleep_ms - state.excluded_sleep_ms >= max_sleep_ms;
        let excluded_spent = excluded
            && state.excluded_sleep_ms >= SERVER_BUSY_EXCLUDED_MS
            && state.excluded_sleep_ms >= max_sleep_ms;
        if max_sleep_ms > 0 && (budget_spent || excluded_spent) {
            state.last_exhausted_type = Some(t);
            return None;
        }
        // newBackoffFn (config.go:169-214), expo (:216): `base < 2` becomes 2; `expo` is
        // min(cap, base * 2^attempts); EqualJitter is v/2 + rand(v/2).
        let (base, cap, jitter) = go_curve(t);
        let base = base.max(2);
        let attempt = state.attempts[t as usize];
        // go: client-go retry.expo L1
        let v = base
            .checked_shl(attempt)
            .filter(|v| *v >> attempt == base)
            .map_or(cap, |v| v.min(cap));
        let sleep = match jitter {
            Jitter::No => v,
            Jitter::Equal => v / 2 + thread_rng().gen_range(0..(v / 2).max(1)),
        };
        state.attempts[t as usize] += 1;
        state.backoff_times[t as usize] += 1;
        // `maxSleepMs` caps the sleep actually taken (config.go:196-199), which is what is
        // charged (backoff.go:200-203).
        let real_sleep = cap_ms.map_or(sleep, |cap| sleep.min(cap));
        state.total_sleep_ms += real_sleep;
        state.slept_ms[t as usize] += real_sleep;
        if excluded {
            state.excluded_sleep_ms += real_sleep;
        }
        Some(BackoffStep {
            delay: Duration::from_millis(real_sleep),
            base,
            sleep,
            attempts: attempt,
        })
    }
}

#[cfg(test)]
mod test {
    use std::convert::TryInto;

    use super::*;

    #[test]
    fn test_no_jitter_backoff() {
        // Tests for zero attempts.
        let mut backoff = Backoff::no_jitter_backoff(0, 0, 0);
        assert_eq!(backoff.next_delay_duration(), None);

        let mut backoff = Backoff::no_jitter_backoff(2, 7, 3);
        assert_eq!(
            backoff.next_delay_duration(),
            Some(Duration::from_millis(2))
        );
        assert_eq!(
            backoff.next_delay_duration(),
            Some(Duration::from_millis(4))
        );
        assert_eq!(
            backoff.next_delay_duration(),
            Some(Duration::from_millis(7))
        );
        assert_eq!(backoff.next_delay_duration(), None);
    }

    #[test]
    fn test_full_jitter_backoff() {
        let mut backoff = Backoff::full_jitter_backoff(2, 7, 3);
        assert!(backoff.next_delay_duration().unwrap() <= Duration::from_millis(2));
        assert!(backoff.next_delay_duration().unwrap() <= Duration::from_millis(4));
        assert!(backoff.next_delay_duration().unwrap() <= Duration::from_millis(7));
        assert_eq!(backoff.next_delay_duration(), None);
    }

    #[test]
    #[should_panic(expected = "Both base_delay_ms and max_delay_ms must be positive")]
    fn test_full_jitter_backoff_with_invalid_base_delay_ms() {
        Backoff::full_jitter_backoff(0, 7, 3);
    }

    #[test]
    #[should_panic(expected = "Both base_delay_ms and max_delay_ms must be positive")]
    fn test_full_jitter_backoff_with_invalid_max_delay_ms() {
        Backoff::full_jitter_backoff(2, 0, 3);
    }

    #[test]
    fn test_equal_jitter_backoff() {
        let mut backoff = Backoff::equal_jitter_backoff(2, 7, 3);

        let first_delay_dur = backoff.next_delay_duration().unwrap();
        assert!(first_delay_dur >= Duration::from_millis(1));
        assert!(first_delay_dur <= Duration::from_millis(2));

        let second_delay_dur = backoff.next_delay_duration().unwrap();
        assert!(second_delay_dur >= Duration::from_millis(2));
        assert!(second_delay_dur <= Duration::from_millis(4));

        let third_delay_dur = backoff.next_delay_duration().unwrap();
        assert!(third_delay_dur >= Duration::from_millis(3));
        assert!(third_delay_dur <= Duration::from_millis(6));

        assert_eq!(backoff.next_delay_duration(), None);
    }

    #[test]
    #[should_panic(expected = "Both base_delay_ms and max_delay_ms must be greater than 1")]
    fn test_equal_jitter_backoff_with_invalid_base_delay_ms() {
        Backoff::equal_jitter_backoff(1, 7, 3);
    }

    #[test]
    #[should_panic(expected = "Both base_delay_ms and max_delay_ms must be greater than 1")]
    fn test_equal_jitter_backoff_with_invalid_max_delay_ms() {
        Backoff::equal_jitter_backoff(2, 1, 3);
    }

    #[test]
    fn test_decorrelated_jitter_backoff() {
        let mut backoff = Backoff::decorrelated_jitter_backoff(2, 7, 3);

        let first_delay_dur = backoff.next_delay_duration().unwrap();
        assert!(first_delay_dur >= Duration::from_millis(2));
        assert!(first_delay_dur <= Duration::from_millis(6));

        let second_delay_dur = backoff.next_delay_duration().unwrap();
        assert!(second_delay_dur >= Duration::from_millis(2));
        let cap_ms = 7u64.min((first_delay_dur.as_millis() * 3).try_into().unwrap());
        assert!(second_delay_dur <= Duration::from_millis(cap_ms));

        let third_delay_dur = backoff.next_delay_duration().unwrap();
        assert!(third_delay_dur >= Duration::from_millis(2));
        let cap_ms = 7u64.min((second_delay_dur.as_millis() * 3).try_into().unwrap());
        assert!(second_delay_dur <= Duration::from_millis(cap_ms));

        assert_eq!(backoff.next_delay_duration(), None);
    }

    #[test]
    #[should_panic(expected = "base_delay_ms must be positive")]
    fn test_decorrelated_jitter_backoff_with_invalid_base_delay_ms() {
        Backoff::decorrelated_jitter_backoff(0, 7, 3);
    }

    /// client-go's curves per kind (config/retry/config.go:122-140), each with its own
    /// attempt count.
    #[test]
    fn test_time_budget_curves() {
        let mut b = Backoff::time_budget(1_000_000);
        let ms = |d: Option<Duration>| d.unwrap().as_millis() as u64;
        // regionMiss 2/500 ms, no jitter.
        let region_miss: Vec<u64> = (0..10)
            .map(|_| ms(b.next_delay_for(BackoffType::RegionMiss)))
            .collect();
        assert_eq!(region_miss, [2, 4, 8, 16, 32, 64, 128, 256, 500, 500]);
        // staleCommand 2/1000 ms starts at its own base.
        let stale: Vec<u64> = (0..11)
            .map(|_| ms(b.next_delay_for(BackoffType::StaleCommand)))
            .collect();
        assert_eq!(stale, [2, 4, 8, 16, 32, 64, 128, 256, 512, 1000, 1000]);
        // tikvRPC 100/2000 ms, equal jitter: in [v/2, v).
        for v in [100, 200, 400, 800, 1600, 2000, 2000] {
            let d = ms(b.next_delay_for(BackoffType::TikvRpc));
            assert!(v / 2 <= d && d < v, "{d} not in [{}, {v})", v / 2);
        }
        // serverBusy 2000/10000 ms, equal jitter.
        for v in [2000, 4000, 8000, 10000, 10000] {
            let d = ms(b.next_delay_for(BackoffType::ServerBusy));
            assert!(v / 2 <= d && d < v, "{d} not in [{}, {v})", v / 2);
        }
        // regionScheduling 2/500 ms, no jitter.
        let region_scheduling: Vec<u64> = (0..10)
            .map(|_| ms(b.next_delay_for(BackoffType::RegionScheduling)))
            .collect();
        assert_eq!(region_scheduling, [2, 4, 8, 16, 32, 64, 128, 256, 500, 500]);
        // regionNotInitialized 2/1000 ms, no jitter.
        let region_not_init: Vec<u64> = (0..11)
            .map(|_| ms(b.next_delay_for(BackoffType::RegionNotInitialized)))
            .collect();
        assert_eq!(
            region_not_init,
            [2, 4, 8, 16, 32, 64, 128, 256, 512, 1000, 1000]
        );
        // regionMiss went on from where it was.
        assert_eq!(ms(b.next_delay_for(BackoffType::RegionMiss)), 500);
        // `next_delay_duration` is regionMiss.
        assert_eq!(ms(b.next_delay_duration()), 500);
    }

    /// The budget is total sleep time, checked before each sleep (backoff.go:146): the sleep
    /// that crosses it is taken, the next is refused.
    #[test]
    fn test_time_budget_limits_total_sleep() {
        let mut b = Backoff::time_budget(20_000);
        let mut total = 0;
        let mut last = 0;
        while let Some(d) = b.next_delay_for(BackoffType::RegionMiss) {
            last = d.as_millis() as u64;
            total += last;
        }
        assert!(
            total >= 20_000 && total - last < 20_000,
            "total {total}, last {last}"
        );
        // Every kind is refused now.
        assert_eq!(b.next_delay_for(BackoffType::TikvRpc), None);
        // 2+4+...+256 = 510 ms in 8 steps, then 39 steps of 500 ms to reach 20 s: 47
        // regionMiss attempts, against the 10 of `DEFAULT_REGION_BACKOFF`.
        assert_eq!(b.current_attempts(), 47);
    }

    /// serverBusy sleeps are not charged, up to 10 minutes of them (config.go:144,
    /// backoff.go:148-150): a busy TiKV is waited for, and other errors keep their budget.
    #[test]
    fn test_time_budget_excludes_server_busy() {
        let mut b = Backoff::time_budget(20_000);
        let mut busy = 0;
        while let Some(d) = b.next_delay_for(BackoffType::ServerBusy) {
            busy += d.as_millis() as u64;
        }
        assert!(
            (SERVER_BUSY_EXCLUDED_MS..SERVER_BUSY_EXCLUDED_MS + 10_000).contains(&busy),
            "{busy}"
        );
        // The non-excluded budget is untouched: regionMiss still gets its 20 s.
        let mut other = 0;
        while let Some(d) = b.next_delay_for(BackoffType::RegionMiss) {
            other += d.as_millis() as u64;
        }
        assert!(other >= 20_000, "{other}");
    }

    fn drain(b: &mut Backoff, t: BackoffType) -> u64 {
        let mut total = 0;
        while let Some(d) = b.next_delay_for(t) {
            total += d.as_millis() as u64;
        }
        total
    }

    /// Once started, a budget is one client-go `bo`: every clone draws from it.
    #[test]
    fn test_time_budget_started_clones_share() {
        let mut read = Backoff::time_budget(1000).start();
        let mut resolution = read.clone();
        assert!(drain(&mut resolution, BackoffType::StaleCommand) >= 1000);
        assert_eq!(read.next_delay_for(BackoffType::RegionMiss), None);
        // A new read starts a new budget.
        assert!(read
            .start()
            .next_delay_for(BackoffType::RegionMiss)
            .is_some());
    }

    /// The template kept in `RetryOptions` is not shared: each clone starts on first use.
    #[test]
    fn test_time_budget_template_clones_are_independent() {
        let template = Backoff::time_budget(1000);
        assert!(drain(&mut template.clone(), BackoffType::RegionMiss) >= 1000);
        assert_eq!(
            template.clone().next_delay_for(BackoffType::RegionMiss),
            Some(Duration::from_millis(2))
        );
    }

    /// client-go `GetBackoffTimes` / `GetTotalBackoffTimes` / `GetBackoffSleepMS`
    /// (backoff.go:327-343): per-kind counts and sleep, keyed by config name, shared by
    /// clones of a started budget and copied into a fork.
    #[test]
    fn test_time_budget_backoff_accessors() {
        let template = Backoff::time_budget(20_000);
        assert!(template.backoff_times().is_empty());
        assert_eq!(template.total_backoff_times(), 0);
        assert!(Backoff::no_backoff().backoff_sleep_ms().is_empty());

        let mut read = template.start();
        let mut resolution = read.clone();
        for _ in 0..3 {
            read.next_delay_for(BackoffType::RegionMiss).unwrap();
        }
        for _ in 0..2 {
            resolution
                .next_delay_for(BackoffType::TikvLockFast)
                .unwrap();
        }
        let times = read.backoff_times();
        assert_eq!(
            times.into_iter().collect::<Vec<_>>(),
            vec![("regionMiss", 3), ("txnLockFast", 2)]
        );
        assert_eq!(read.total_backoff_times(), 5);
        let sleep = read.backoff_sleep_ms();
        assert_eq!(
            sleep.keys().copied().collect::<Vec<_>>(),
            ["regionMiss", "txnLockFast"]
        );
        // regionMiss: 2 + 4 + 8 ms (base 2, no jitter); the two kinds add up to the total.
        assert_eq!(sleep["regionMiss"], 14);
        assert_eq!(sleep.values().sum::<u64>(), read.total_sleep_ms());

        // A backoff capped to 0 ms is still listed, with 0 (client-go records realSleep).
        let mut stale = read.clone();
        assert_eq!(
            stale.next_delay_capped(BackoffType::StaleCommand, Some(Duration::ZERO)),
            Some(Duration::ZERO)
        );
        assert_eq!(read.backoff_sleep_ms()["staleCommand"], 0);
        assert_eq!(read.backoff_times()["staleCommand"], 1);

        let mut forked = read.fork();
        forked.next_delay_for(BackoffType::RegionMiss).unwrap();
        assert_eq!(forked.backoff_times()["regionMiss"], 4);
        assert_eq!(read.backoff_times()["regionMiss"], 3);
    }

    /// `fork` (client-go `Fork` / `Clone`, backoff.go:259-292): keeps the sleep spent so far,
    /// restarts every curve, and counts on its own afterwards.
    #[test]
    fn test_time_budget_fork() {
        let mut read = Backoff::time_budget(1000).start();
        for _ in 0..8 {
            read.next_delay_for(BackoffType::RegionMiss); // 2 + 4 + ... + 256 = 510 ms
        }
        let mut fork = read.fork();
        assert_eq!(
            fork.next_delay_for(BackoffType::RegionMiss),
            Some(Duration::from_millis(2))
        );
        // The fork has 1000 - 512 ms left.
        let forked = drain(&mut fork, BackoffType::RegionMiss);
        assert!((488..1000).contains(&forked), "{forked}");
        // The read itself is not charged for the fork's sleeps.
        assert_eq!(
            read.next_delay_for(BackoffType::RegionMiss),
            Some(Duration::from_millis(500))
        );
    }

    /// `next_delay_capped` (`BackoffWithMaxSleepTxnLockFast`): the capped sleep is what is
    /// charged, and the curve still advances.
    #[test]
    fn test_time_budget_capped_charges_capped_sleep() {
        let mut b = Backoff::time_budget(100).start();
        let cap = Some(Duration::from_millis(1));
        for _ in 0..100 {
            assert_eq!(
                b.next_delay_capped(BackoffType::TikvLockFast, cap),
                Some(Duration::from_millis(1))
            );
        }
        assert_eq!(b.next_delay_capped(BackoffType::TikvLockFast, cap), None);
    }

    /// `longest_sleep` (client-go `longestSleepCfg`, backoff.go:368-383): the kind slept on
    /// longest, `serverBusy` aside; forks keep what was slept.
    #[test]
    fn test_time_budget_longest_sleep() {
        let mut b = Backoff::time_budget(1_000_000).start();
        assert_eq!(b.longest_sleep(), None);
        for _ in 0..3 {
            b.next_delay_for(BackoffType::RegionMiss); // 2 + 4 + 8 ms
        }
        assert_eq!(b.longest_sleep(), Some(BackoffType::RegionMiss));
        b.next_delay_for(BackoffType::TikvRpc); // >= 50 ms
        assert_eq!(b.longest_sleep(), Some(BackoffType::TikvRpc));
        b.next_delay_for(BackoffType::ServerBusy); // >= 1000 ms, but excluded
        assert_eq!(b.longest_sleep(), Some(BackoffType::TikvRpc));
        assert_eq!(b.fork().longest_sleep(), Some(BackoffType::TikvRpc));
        // Count-based backoffs report nothing.
        let mut count = Backoff::no_jitter_backoff(2, 500, 10);
        count.next_delay_duration();
        assert_eq!(count.longest_sleep(), None);
    }

    #[tokio::test]
    async fn test_time_budget_logs_retry_later_and_exhaustion() {
        let start = crate::util::log::test_logger::checkpoint();
        let mut b = Backoff::time_budget(10).start().with_txn_start_ts(4242);
        let marker = "backoff-unit-test-err-991";

        let mut retries = 0;
        while b
            .backoff(
                BackoffType::RegionMiss,
                crate::Error::StringError(marker.to_owned()),
            )
            .await
            .is_ok()
        {
            retries += 1;
        }
        assert_eq!(retries, 3); // 2 + 4 + 8 = 14 ms >= 10 ms
        assert!(b.total_sleep_ms() >= 10);
        assert_eq!(b.excluded_sleep_ms(), 0);
        assert_eq!(b.max_sleep_ms(), 10);

        let records = crate::util::log::test_logger::since(start);

        assert!(
            records.iter().any(|r| {
                r.level == log::Level::Debug
                    && r.message == "backoff"
                    && r.kv("base") == Some("2")
                    && r.kv("sleep") == Some("2")
                    && r.kv("attempts") == Some("0")
            }),
            "expected 'backoff' debug log"
        );

        let retry_record = records
            .iter()
            .find(|r| {
                r.level == log::Level::Debug
                    && r.message == "retry later"
                    && r.kv("error").is_some_and(|e| e.contains(marker))
            })
            .expect("expected 'retry later' debug log");
        assert_eq!(retry_record.kv("type"), Some("regionMiss"));
        assert_eq!(retry_record.kv("maxSleep"), Some("10"));
        assert_eq!(retry_record.kv("excludedSleep"), Some("0"));
        assert_eq!(retry_record.kv("txnStartTS"), Some("4242"));
        assert!(retry_record.kv("totalSleep").is_some());

        let warn_record = records
            .iter()
            .find(|r| {
                r.level == log::Level::Warn
                    && r.message
                        .starts_with("regionMiss backoffer.maxSleep 10ms is exceeded, errors:")
                    && r.message.contains(marker)
            })
            .expect("expected backoffer.maxSleep warn log");
        assert!(
            warn_record.kvs.is_empty(),
            "backoffer.maxSleep WARN must have no KV fields, got {:?}",
            warn_record.kvs
        );
        let expected_err_prefix = format!("{marker} at ");
        assert!(
            warn_record.message.contains(&expected_err_prefix),
            "expected recorded error with timestamp in {:?}",
            warn_record.message
        );
        let total_ms = b.total_sleep_ms();
        let expected_summary = format!(
            "\ntotal-backoff-times: 3, backoff-detail: regionMiss:3, maxBackoffTimeExceeded: true, maxExcludedTimeExceeded: false\nlongest sleep type: regionMiss, time: {total_ms}ms"
        );
        assert!(
            warn_record.message.ends_with(&expected_summary),
            "unexpected maxSleep WARN message: {:?}",
            warn_record.message
        );
    }

    #[tokio::test]
    async fn test_lock_fast_logs_retry_later() {
        let start = crate::util::log::test_logger::checkpoint();
        let mut b = Backoff::time_budget(100).start();
        let marker = "backoff-lock-fast-err-992";
        b.backoff_with_max_sleep_txn_lock_fast(1, crate::Error::StringError(marker.to_owned()))
            .await
            .unwrap();

        let records = crate::util::log::test_logger::since(start);
        let backoff_record = records
            .iter()
            .find(|r| {
                r.level == log::Level::Debug
                    && r.message == "backoff"
                    && r.kv("base") == Some("10")
                    && r.kv("attempts") == Some("0")
            })
            .expect("expected 'backoff' debug log for txnLockFast");
        let sleep_ms: u64 = backoff_record
            .kv("sleep")
            .expect("sleep kv")
            .parse()
            .unwrap();
        assert!((5..10).contains(&sleep_ms), "unexpected sleep {sleep_ms}");

        let retry_record = records
            .iter()
            .find(|r| {
                r.level == log::Level::Debug
                    && r.message == "retry later"
                    && r.kv("error").is_some_and(|e| e.contains(marker))
            })
            .expect("expected 'retry later' debug log for txnLockFast");
        assert_eq!(retry_record.kv("type"), Some("txnLockFast"));
        assert_eq!(retry_record.kv("maxSleep"), Some("100"));
        assert_eq!(retry_record.kv("totalSleep"), Some("1"));
        assert_eq!(retry_record.kv("excludedSleep"), Some("0"));
        assert_eq!(retry_record.kv("txnStartTS"), Some("null"));
    }

    #[test]
    fn test_format_max_sleep_exceeded_msg_truncation_and_fields() {
        let mut backoff_times = [0u32; BACKOFF_COUNT];
        backoff_times[BackoffType::RegionMiss as usize] = 3;
        backoff_times[BackoffType::TikvRpc as usize] = 2;
        let errors = vec![
            "err-1 at 2026-01-01T00:00:01Z".to_owned(),
            "err-2 at 2026-01-01T00:00:02Z".to_owned(),
            "err-3 at 2026-01-01T00:00:03Z".to_owned(),
            "err-4 at 2026-01-01T00:00:04Z".to_owned(),
            "err-5 at 2026-01-01T00:00:05Z".to_owned(),
        ];

        let non_debug = format_max_sleep_exceeded_msg(
            Some(BackoffType::TikvRpc),
            200,
            250,
            0,
            &backoff_times,
            &errors,
            Some((BackoffType::TikvRpc, 210)),
            false,
        );
        assert_eq!(
            non_debug,
            "tikvRPC backoffer.maxSleep 200ms is exceeded, errors:\n\
             err-3 at 2026-01-01T00:00:03Z\n\
             err-4 at 2026-01-01T00:00:04Z\n\
             err-5 at 2026-01-01T00:00:05Z\n\
             total-backoff-times: 5, backoff-detail: tikvRPC:2, regionMiss:3, maxBackoffTimeExceeded: true, maxExcludedTimeExceeded: false\n\
             longest sleep type: tikvRPC, time: 210ms"
        );

        let with_debug = format_max_sleep_exceeded_msg(
            Some(BackoffType::TikvRpc),
            200,
            250,
            0,
            &backoff_times,
            &errors,
            Some((BackoffType::TikvRpc, 210)),
            true,
        );
        assert!(with_debug.contains("err-1 at 2026-01-01T00:00:01Z\n"));
        assert!(with_debug.contains("err-2 at 2026-01-01T00:00:02Z\n"));
        assert!(with_debug.contains("err-5 at 2026-01-01T00:00:05Z\n"));

        // Excluded limit exceeded with no non-excluded longest sleep omits longest line.
        let mut busy_times = [0u32; BACKOFF_COUNT];
        busy_times[BackoffType::ServerBusy as usize] = 1;
        let excluded = format_max_sleep_exceeded_msg(
            Some(BackoffType::ServerBusy),
            100,
            SERVER_BUSY_EXCLUDED_MS,
            SERVER_BUSY_EXCLUDED_MS,
            &busy_times,
            &errors[..1],
            None,
            false,
        );
        assert_eq!(
            excluded,
            "tikvServerBusy backoffer.maxSleep 100ms is exceeded, errors:\n\
             err-1 at 2026-01-01T00:00:01Z\n\
             total-backoff-times: 1, backoff-detail: tikvServerBusy:1, maxBackoffTimeExceeded: false, maxExcludedTimeExceeded: true"
        );
    }

    #[test]
    fn test_pd_rpc_go_curve_bounds() {
        let mut bo = Backoff::time_budget(10_000).start();
        let d0 = bo.next_delay_for(BackoffType::PdRpc).unwrap();
        assert!(
            (Duration::from_millis(250)..Duration::from_millis(500)).contains(&d0),
            "first pdRPC equal-jitter delay out of [250ms, 500ms): {d0:?}"
        );
        let d1 = bo.next_delay_for(BackoffType::PdRpc).unwrap();
        assert!(
            (Duration::from_millis(500)..Duration::from_millis(1000)).contains(&d1),
            "second pdRPC equal-jitter delay out of [500ms, 1000ms): {d1:?}"
        );
    }

    // go: client-go retry.Backoffer.BackoffWithCfgAndMaxSleep L2
    // Replays all differential vectors in `tests/vectors/client_go_v2/backoff.jsonl` generated
    // directly from pinned `client-go` (`c3b50791b9fb`, `config/retry/{config,backoff}.go`).
    #[test]
    fn govec_replay_backoff_vectors() {
        use std::collections::BTreeMap;

        fn parse_config(name: &str) -> BackoffType {
            match name {
                "tikvRPC" => BackoffType::TikvRpc,
                "txnLockFast" => BackoffType::TikvLockFast,
                "regionMiss" => BackoffType::RegionMiss,
                "regionScheduling" => BackoffType::RegionScheduling,
                "tikvServerBusy" => BackoffType::ServerBusy,
                "staleCommand" => BackoffType::StaleCommand,
                "txnNotFound" => BackoffType::TxnNotFound,
                "regionNotInitialized" => BackoffType::RegionNotInitialized,
                "pdRPC" => BackoffType::PdRpc,
                "tikvDiskFull" => BackoffType::DiskFull,
                "maxTsNotSynced" => BackoffType::MaxTimestampNotSynced,
                "regionRecoveryInProgress" => BackoffType::RegionRecoveryInProgress,
                "isWitness" => BackoffType::IsWitness,
                other => panic!("unexpected backoff config in vector: {other}"),
            }
        }

        let raw = include_str!("../tests/vectors/client_go_v2/backoff.jsonl");
        let mut replayed = 0usize;
        for (line_no, line) in raw.lines().enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            let v: serde_json::Value = serde_json::from_str(line)
                .unwrap_or_else(|e| panic!("backoff.jsonl:{}: {e}", line_no + 1));
            let kind = v["kind"].as_str().unwrap();
            let id = v["id"].as_str().unwrap();
            replayed += 1;

            match kind {
                "no_jitter_schedule" => {
                    let cfg = parse_config(v["config"].as_str().unwrap());
                    let max_sleep_ms = v["max_sleep_ms"].as_u64().unwrap();
                    let cap_ms = v["cap_ms"].as_i64().unwrap();
                    let cap = (cap_ms >= 0).then(|| Duration::from_millis(cap_ms as u64));
                    let expected_steps: Vec<u64> = v["steps_ms"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|x| x.as_u64().unwrap())
                        .collect();
                    let expected_total = v["total_sleep_ms"].as_u64().unwrap();

                    let mut bo = Backoff::time_budget(max_sleep_ms).start();
                    let mut actual_steps = Vec::new();
                    while let Some(d) = bo.next_delay_capped(cfg, cap) {
                        actual_steps.push(d.as_millis() as u64);
                    }
                    assert_eq!(actual_steps, expected_steps, "vector {id}: step sequence");
                    assert_eq!(
                        actual_steps.iter().sum::<u64>(),
                        expected_total,
                        "vector {id}: total sleep"
                    );
                    assert_eq!(bo.longest_sleep(), Some(cfg), "vector {id}: longest_sleep");
                }
                "equal_jitter_bounds" => {
                    let cfg = parse_config(v["config"].as_str().unwrap());
                    let attempt = v["attempt"].as_u64().unwrap() as usize;
                    let cap_ms = v["cap_ms"].as_i64().unwrap();
                    let cap = (cap_ms >= 0).then(|| Duration::from_millis(cap_ms as u64));
                    let exp_min = v["expected_min_ms"].as_u64().unwrap();
                    let exp_max = v["expected_max_ms"].as_u64().unwrap();

                    for _ in 0..64 {
                        let mut bo = Backoff::time_budget(1_000_000).start();
                        let mut last = 0u64;
                        for _ in 0..=attempt {
                            last = bo
                                .next_delay_capped(cfg, cap)
                                .expect("unexpected exhaustion")
                                .as_millis() as u64;
                        }
                        assert!(
                            (exp_min..=exp_max).contains(&last),
                            "vector {id}: Rust delay {last}ms outside Go bounds [{exp_min}, {exp_max}]"
                        );
                    }
                }
                "excluded_server_busy" => {
                    let max_sleep_ms = v["max_sleep_ms"].as_u64().unwrap();
                    let excluded_limit_ms = v["excluded_limit_ms"].as_u64().unwrap();
                    let follow_cfg = parse_config(v["followed_by_config"].as_str().unwrap());
                    let expected_follow_steps = v["followed_by_steps"].as_u64().unwrap() as usize;
                    let expected_follow_ms = v["followed_by_sleep_ms"].as_u64().unwrap();
                    assert_eq!(
                        excluded_limit_ms, SERVER_BUSY_EXCLUDED_MS,
                        "vector {id}: excluded limit mismatch"
                    );

                    // Exhausting ServerBusy alone must exceed SERVER_BUSY_EXCLUDED_MS (600s).
                    let mut bo = Backoff::time_budget(max_sleep_ms).start();
                    let mut busy_total = 0u64;
                    while let Some(d) = bo.next_delay_for(BackoffType::ServerBusy) {
                        busy_total += d.as_millis() as u64;
                    }
                    assert!(
                        busy_total >= SERVER_BUSY_EXCLUDED_MS,
                        "vector {id}: ServerBusy exhausted too early at {busy_total}ms"
                    );
                    assert_eq!(
                        bo.longest_sleep(),
                        None,
                        "vector {id}: ServerBusy is excluded from longest_sleep"
                    );

                    // 20 ServerBusy sleeps must leave the entire max_sleep_ms budget intact for
                    // subsequent non-excluded regionMiss backoffs.
                    let mut bo2 = Backoff::time_budget(max_sleep_ms).start();
                    for _ in 0..20 {
                        assert!(bo2.next_delay_for(BackoffType::ServerBusy).is_some());
                    }
                    let mut follow_steps = 0usize;
                    let mut follow_ms = 0u64;
                    while let Some(d) = bo2.next_delay_for(follow_cfg) {
                        follow_steps += 1;
                        follow_ms += d.as_millis() as u64;
                    }
                    assert_eq!(
                        follow_steps, expected_follow_steps,
                        "vector {id}: follow steps"
                    );
                    assert_eq!(follow_ms, expected_follow_ms, "vector {id}: follow sleep");
                    assert_eq!(bo2.longest_sleep(), Some(follow_cfg));
                }
                "mixed_sequence" => {
                    let max_sleep_ms = v["max_sleep_ms"].as_u64().unwrap();
                    let expected_steps: Vec<u64> = v["steps_ms"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|x| x.as_u64().unwrap())
                        .collect();
                    let expected_exhausted_at = v["exhausted_at_index"].as_i64().unwrap();
                    let expected_sleep_map: BTreeMap<String, u64> = v["backoff_sleep_ms"]
                        .as_object()
                        .unwrap()
                        .iter()
                        .map(|(k, val)| (k.clone(), val.as_u64().unwrap()))
                        .collect();

                    let mut bo = Backoff::time_budget(max_sleep_ms).start();
                    let mut actual_steps = Vec::new();
                    let mut actual_exhausted_at = -1i64;
                    for (idx, op) in v["ops"].as_array().unwrap().iter().enumerate() {
                        let cfg = parse_config(op["config"].as_str().unwrap());
                        let cap_ms = op["cap_ms"].as_i64().unwrap();
                        let cap = (cap_ms >= 0).then(|| Duration::from_millis(cap_ms as u64));
                        match bo.next_delay_capped(cfg, cap) {
                            Some(d) => actual_steps.push(d.as_millis() as u64),
                            None => {
                                actual_exhausted_at = idx as i64;
                                break;
                            }
                        }
                    }
                    assert_eq!(actual_steps, expected_steps, "vector {id}: steps");
                    assert_eq!(
                        actual_exhausted_at, expected_exhausted_at,
                        "vector {id}: exhausted_at"
                    );
                    let expected_longest = expected_sleep_map
                        .iter()
                        .filter(|(k, _)| k.as_str() != "tikvServerBusy")
                        .max_by_key(|(_, ms)| *ms)
                        .map(|(k, _)| parse_config(k));
                    assert_eq!(bo.longest_sleep(), expected_longest, "vector {id}: longest");
                }
                "fork" => {
                    let cfg = parse_config(v["config"].as_str().unwrap());
                    let max_sleep_ms = v["max_sleep_ms"].as_u64().unwrap();
                    let parent_calls = v["parent_calls"].as_u64().unwrap() as usize;
                    let exp_parent_steps: Vec<u64> = v["parent_steps_ms"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|x| x.as_u64().unwrap())
                        .collect();
                    let exp_child_steps: Vec<u64> = v["child_steps_ms"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|x| x.as_u64().unwrap())
                        .collect();
                    let exp_parent_next = v["parent_next_step_ms"].as_u64().unwrap();

                    let mut parent = Backoff::time_budget(max_sleep_ms).start();
                    let mut parent_steps = Vec::new();
                    for _ in 0..parent_calls {
                        parent_steps.push(parent.next_delay_for(cfg).unwrap().as_millis() as u64);
                    }
                    assert_eq!(parent_steps, exp_parent_steps, "vector {id}: parent steps");

                    let mut child = parent.fork();
                    let mut child_steps = Vec::new();
                    while let Some(d) = child.next_delay_for(cfg) {
                        child_steps.push(d.as_millis() as u64);
                    }
                    assert_eq!(child_steps, exp_child_steps, "vector {id}: child steps");
                    assert_eq!(
                        parent.next_delay_for(cfg).unwrap().as_millis() as u64,
                        exp_parent_next,
                        "vector {id}: parent next step after child exhaustion"
                    );
                }
                other => panic!("unexpected backoff vector kind: {other}"),
            }
        }
        assert_eq!(replayed, 165, "expected all 165 backoff vectors to replay");
    }

    #[tokio::test]
    async fn test_backoff_records_exec_details() {
        let details = std::sync::Arc::new(crate::ExecDetails::default());
        let total_ms = crate::with_exec_details(std::sync::Arc::clone(&details), async {
            let mut bo = Backoff::time_budget(200).start();
            bo.backoff(
                BackoffType::RegionMiss,
                crate::Error::StringError("miss".to_owned()),
            )
            .await
            .unwrap();
            bo.backoff_with_max_sleep_txn_lock_fast(
                5,
                crate::Error::StringError("lock".to_owned()),
            )
            .await
            .unwrap();
            bo.total_sleep_ms()
        })
        .await;

        let snap = details.snapshot();
        assert_eq!(snap.backoff_count, 2);
        assert_eq!(snap.backoff_duration, (total_ms as i64) * 1_000_000);
        assert!(snap.backoff_duration > 0);
    }
}
