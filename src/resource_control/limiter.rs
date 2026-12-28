// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! The local token bucket of a resource group
//! (Go `pd/client/resource_group/controller/limiter.go`).
//!
//! The meaning of `burst`:
//!
//! - `burst == 0`: the bucket has no capacity limit; tokens come in at `rate`.
//! - `burst < 0`: no limit at all, `rate` is ignored.
//! - `burst > 0`: the bucket holds at most `burst` tokens.

use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Duration;

use log::warn;
use tokio::sync::mpsc;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::Error;
use crate::Result;

/// The wait of a request that the bucket can never serve (Go `InfDuration`).
pub(super) const INF_DURATION: Duration = Duration::from_nanos(i64::MAX as u64);

const RESERVE_WARN_LOG_INTERVAL: Duration = Duration::from_millis(10);

/// New settings of a [`Limiter`] (Go `tokenBucketReconfigureArgs`).
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct ReconfigureArgs {
    pub new_tokens: f64,
    pub new_rate: f64,
    pub new_burst: i64,
    pub notify_threshold: f64,
    /// From this time on, use this threshold instead of `notify_threshold`. Go starts a timer
    /// and a goroutine for it (`handleTokenBucketUpdateEvent`); here the next use of the bucket
    /// after that time applies it.
    pub delayed_threshold: Option<(Instant, f64)>,
}

#[derive(Debug)]
struct State {
    rate: f64,
    tokens: f64,
    burst: i64,
    /// When `tokens` was last updated.
    last: Instant,
    notify_threshold: f64,
    delayed_threshold: Option<(Instant, f64)>,
    /// `notify_threshold` is 0 after a notification, so it does not tell whether the bucket is
    /// low; this does.
    is_low_process: bool,
    /// How many notifications may still be sent while a rate limit is already in force.
    remaining_notify_times: u32,
}

impl State {
    // go: pd/client/resource_group/controller Limiter.advance L1
    /// The time, the last update and the tokens at `now`; changes nothing.
    fn advance(&self, now: Instant) -> (Instant, f64) {
        let last = self.last.min(now);
        if self.burst < 0 {
            return (last, self.tokens);
        }
        let mut tokens = self.tokens + tokens_from_duration(self.rate, now - last);
        if self.burst > 0 {
            tokens = tokens.min(self.burst as f64);
        }
        (last, tokens)
    }

    // go: pd/client/resource_group/controller Limiter.updateLast L1
    /// `last` never goes back.
    fn update_last(&mut self, t: Instant) {
        self.last = self.last.max(t);
    }

    fn apply_delayed_threshold(&mut self, now: Instant) {
        if let Some((at, threshold)) = self.delayed_threshold {
            if now >= at {
                self.notify_threshold = threshold;
                self.delayed_threshold = None;
            }
        }
    }

    // go: pd/client/resource_group/controller Limiter.isLowTokensLocked L1
    fn is_low_tokens(&self) -> bool {
        self.burst >= 0
            && (self.is_low_process
                || (self.notify_threshold > 0.0 && self.tokens < self.notify_threshold))
    }
}

/// A token bucket that also reports when it runs low
/// (Go `pd/client/resource_group/controller.Limiter`).
// go: pd/client/resource_group/controller Limiter L2 (a waiter of a new configuration uses a `Notify`)
#[derive(Debug)]
pub(super) struct Limiter {
    name: String,
    state: Mutex<State>,
    low_tokens: mpsc::Sender<Instant>,
    /// Wakes the requests that wait for tokens when new ones arrive.
    pub reconfigured: Notify,
}

/// Tokens taken from a [`Limiter`], to be used after `delay`.
#[derive(Debug)]
pub(super) struct Reservation {
    tokens: f64,
    pub delay: Duration,
}

impl Limiter {
    // go: pd/client/resource_group/controller NewLimiterWithCfg L1
    pub fn new(
        name: String,
        now: Instant,
        args: ReconfigureArgs,
        low_tokens: mpsc::Sender<Instant>,
    ) -> Self {
        Limiter {
            name,
            state: Mutex::new(State {
                rate: args.new_rate,
                tokens: args.new_tokens,
                burst: args.new_burst,
                last: now,
                notify_threshold: args.notify_threshold,
                delayed_threshold: args.delayed_threshold,
                is_low_process: false,
                remaining_notify_times: 0,
            }),
            low_tokens,
            reconfigured: Notify::new(),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    // go: pd/client/resource_group/controller Limiter.notify L1
    /// Asks for tokens once; not again before the next [`Limiter::reconfigure`].
    fn notify(&self, state: &mut State) {
        if state.is_low_process {
            return;
        }
        state.notify_threshold = 0.0;
        state.is_low_process = true;
        let _ = self.low_tokens.try_send(Instant::now());
    }

    // go: pd/client/resource_group/controller Limiter.maybeNotify L1
    fn maybe_notify(&self, state: &mut State) {
        if state.is_low_tokens() {
            self.notify(state);
        }
    }

    // go: pd/client/resource_group/controller Limiter.IsLowTokens L1
    pub fn is_low_tokens(&self, now: Instant) -> bool {
        let mut state = self.state();
        state.apply_delayed_threshold(now);
        state.is_low_tokens()
    }

    // go: pd/client/resource_group/controller Limiter.GetBurst L1
    pub fn burst(&self) -> i64 {
        self.state().burst
    }

    // go: pd/client/resource_group/controller Limiter.AvailableTokens L1
    pub fn available_tokens(&self, now: Instant) -> f64 {
        self.state().advance(now).1
    }

    // go: pd/client/resource_group/controller Limiter.RemoveTokens L1
    /// Takes `amount` tokens without waiting; the bucket may go into debt.
    pub fn remove_tokens(&self, now: Instant, amount: f64) {
        let mut state = self.state();
        if state.burst < 0 {
            return;
        }
        state.apply_delayed_threshold(now);
        let (_, tokens) = state.advance(now);
        state.update_last(now);
        state.tokens = tokens - amount;
        self.maybe_notify(&mut state);
    }

    // go: pd/client/resource_group/controller Limiter.Reconfigure L1
    /// Adds tokens and replaces the settings; ends the low state and wakes the waiting requests.
    pub fn reconfigure(&self, now: Instant, args: ReconfigureArgs) {
        let mut state = self.state();
        if args.new_burst < 0 {
            state.tokens = args.new_tokens;
        } else {
            state.tokens = state.advance(now).1 + args.new_tokens;
        }
        state.update_last(now);
        state.rate = args.new_rate;
        state.burst = args.new_burst;
        state.notify_threshold = args.notify_threshold;
        state.delayed_threshold = args.delayed_threshold;
        state.is_low_process = false;
        self.maybe_notify(&mut state);
        drop(state);
        self.reconfigured.notify_waiters();
    }

    // go: pd/client/resource_group/controller Limiter.ResetRemainingNotifyTimes L1
    pub fn reset_remaining_notify_times(&self) {
        self.state().remaining_notify_times = 3;
    }

    // go: pd/client/resource_group/controller Limiter.reserveN L1
    /// Takes `n` tokens that are there at the latest in `max_wait`, or none and
    /// [`Error::ResourceGroupThrottled`].
    pub fn reserve(&self, now: Instant, n: f64, max_wait: Duration) -> Result<Reservation> {
        let mut state = self.state();
        if state.burst < 0 {
            return Ok(Reservation {
                tokens: n,
                delay: Duration::ZERO,
            });
        }
        state.apply_delayed_threshold(now);
        let (last, available) = state.advance(now);
        let tokens = available - n;
        let wait = if tokens < 0.0 {
            duration_from_tokens(state.rate, -tokens)
        } else {
            Duration::ZERO
        };
        if wait <= max_wait {
            state.update_last(now);
            state.tokens = tokens;
            self.maybe_notify(&mut state);
            return Ok(Reservation {
                tokens: n,
                delay: wait,
            });
        }

        if state.last.elapsed() > RESERVE_WARN_LOG_INTERVAL {
            warn!(
                need_wait_duration:? = wait,
                max_wait_duration:? = max_wait,
                current_ltb_tokens = state.tokens,
                current_ltb_rate = state.rate,
                request_tokens = n,
                notify_threshold = state.notify_threshold,
                is_low_process = state.is_low_process,
                burst = state.burst,
                remaining_notify_times = state.remaining_notify_times,
                name = self.name.as_str();
                "[resource group controller] cannot reserve enough tokens"
            );
        }
        state.update_last(last);
        if state.rate == 0.0 {
            self.notify(&mut state);
        } else if state.remaining_notify_times > 0 {
            // The server has already set a rate, so it gives what it can and asking again does not
            // help; except when its settings changed, so ask a few times.
            state.remaining_notify_times -= 1;
            self.notify(&mut state);
        }
        Err(Error::ResourceGroupThrottled {
            wait,
            rate: state.rate,
            tokens,
        })
    }

    // go: pd/client/resource_group/controller Reservation.CancelAt L1
    /// Gives the tokens of `reservation` back.
    pub fn cancel(&self, now: Instant, reservation: &Reservation) {
        let mut state = self.state();
        if reservation.tokens == 0.0 || state.burst < 0 {
            return;
        }
        let (_, tokens) = state.advance(now);
        state.update_last(now);
        state.tokens = tokens + reservation.tokens;
    }
}

// go: pd/client/resource_group/controller Limit.durationFromTokens L2 (too long is INF_DURATION; Go's conversion of such a value depends on the processor)
fn duration_from_tokens(rate: f64, tokens: f64) -> Duration {
    if rate <= 0.0 {
        return INF_DURATION;
    }
    Duration::try_from_secs_f64(tokens / rate).map_or(INF_DURATION, |d| d.min(INF_DURATION))
}

// go: pd/client/resource_group/controller Limit.tokensFromDuration L1
fn tokens_from_duration(rate: f64, d: Duration) -> f64 {
    if rate <= 0.0 {
        return 0.0;
    }
    d.as_secs_f64() * rate
}

/// Gives the tokens back when the request stops waiting for them.
struct CancelOnDrop<'a> {
    limiter: &'a Limiter,
    now: Instant,
    reservation: Option<Reservation>,
}

impl Drop for CancelOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(reservation) = &self.reservation {
            self.limiter.cancel(self.now, reservation);
        }
    }
}

impl Limiter {
    // go: pd/client/resource_group/controller WaitReservations L2 (one reservation: a group has one kind of tokens)
    /// Waits until the tokens of `reservation`, made at `now`, are there; returns how long that
    /// is. Dropping the future gives the tokens back.
    pub async fn wait(&self, now: Instant, reservation: Reservation) -> Duration {
        let delay = reservation.delay;
        if delay.is_zero() {
            return delay;
        }
        let mut cancel = CancelOnDrop {
            limiter: self,
            now,
            reservation: Some(reservation),
        };
        tokio::time::sleep(delay).await;
        cancel.reservation = None;
        delay
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: Duration = Duration::from_secs(1);

    fn limiter(now: Instant, rate: f64, tokens: f64) -> (Limiter, mpsc::Receiver<Instant>) {
        let (tx, rx) = mpsc::channel(1);
        let args = ReconfigureArgs {
            new_tokens: tokens,
            new_rate: rate,
            ..Default::default()
        };
        (Limiter::new("test".to_owned(), now, args, tx), rx)
    }

    /// `Some(seconds from t0 at which the request may run)`, `None` when it was refused.
    fn reserve(lim: &Limiter, t0: Instant, at: u32, n: f64, max_wait: Duration) -> Option<u64> {
        let now = t0 + S * at;
        lim.reserve(now, n, max_wait)
            .ok()
            .map(|r| (now + r.delay - t0 + S / 2).as_secs())
    }

    fn assert_tokens(lim: &Limiter, at: Instant, expected: f64) {
        let got = lim.available_tokens(at);
        assert!((got - expected).abs() <= 1e-6, "{got} != {expected}");
    }

    // go: pd/client/resource_group/controller TestSimpleReserve L1
    #[tokio::test]
    async fn requests_wait_for_the_tokens_of_those_before_them() {
        let t0 = Instant::now();
        let (lim, _rx) = limiter(t0, 1.0, 2.0);
        assert_eq!(reserve(&lim, t0, 0, 3.0, INF_DURATION), Some(1));
        assert_eq!(reserve(&lim, t0, 0, 3.0, INF_DURATION), Some(4));
        assert_eq!(reserve(&lim, t0, 3, 2.0, INF_DURATION), Some(6));

        // Refused requests take nothing.
        assert_eq!(reserve(&lim, t0, 3, 2.0, S * 4), None);
        assert_eq!(reserve(&lim, t0, 5, 2000.0, S * 100), None);
        assert_eq!(reserve(&lim, t0, 3, 2.0, S * 8), Some(8));

        let unlimited = ReconfigureArgs {
            new_burst: -1,
            ..Default::default()
        };
        lim.reconfigure(t0 + S, unlimited);
        assert_eq!(reserve(&lim, t0, 5, 2000.0, INF_DURATION), Some(5));
    }

    // go: pd/client/resource_group/controller TestReconfig L1
    #[tokio::test]
    async fn reconfigure_adds_tokens_unless_the_bucket_is_unlimited() {
        let t0 = Instant::now();
        let (lim, _rx) = limiter(t0, 1.0, 2.0);
        assert_eq!(reserve(&lim, t0, 0, 4.0, INF_DURATION), Some(2));
        let mut args = ReconfigureArgs {
            new_tokens: 6.0,
            new_rate: 2.0,
            ..Default::default()
        };
        lim.reconfigure(t0 + S, args);
        assert_tokens(&lim, t0 + S, 5.0);
        assert_tokens(&lim, t0 + S * 2, 7.0);

        args.new_burst = -1;
        lim.reconfigure(t0 + S, args);
        assert_tokens(&lim, t0 + S, 6.0);
        assert_tokens(&lim, t0 + S * 2, 6.0);
        assert_eq!(lim.burst(), -1);
    }

    // go: pd/client/resource_group/controller TestLastStaysMonotonicOnStaleNow L1
    #[tokio::test]
    async fn an_older_time_does_not_turn_the_clock_back() {
        type Change = fn(&Limiter, Instant, &Reservation);
        let changes: [(Change, f64); 3] = [
            (|lim, now, _| lim.remove_tokens(now, 0.0), 1090.0),
            (
                |lim, now, _| {
                    let args = ReconfigureArgs {
                        new_tokens: 10.0,
                        new_rate: 100.0,
                        ..Default::default()
                    };
                    lim.reconfigure(now, args);
                },
                1100.0,
            ),
            (|lim, now, r| lim.cancel(now, r), 1100.0),
        ];
        for (change, expected) in changes {
            let t0 = Instant::now();
            let (lim, _rx) = limiter(t0, 100.0, 0.0);
            let r = lim.reserve(t0 + S * 10, 10.0, INF_DURATION).unwrap();
            assert_tokens(&lim, t0 + S * 10, 990.0);
            change(&lim, t0 + S * 9, &r);
            assert_eq!(lim.state().last, t0 + S * 10);
            assert_tokens(&lim, t0 + S * 11, expected);
        }
    }

    // go: pd/client/resource_group/controller TestNotify L1
    #[tokio::test]
    async fn a_low_bucket_asks_for_tokens_once() {
        let t0 = Instant::now();
        let (lim, mut rx) = limiter(t0, 1.0, 0.0);
        let args = ReconfigureArgs {
            new_tokens: 1000.0,
            new_rate: 2.0,
            notify_threshold: 400.0,
            ..Default::default()
        };
        lim.reconfigure(t0 + S, args);
        assert!(rx.try_recv().is_err());
        assert_eq!(reserve(&lim, t0, 2, 1000.0, INF_DURATION), Some(2));
        assert!(rx.try_recv().is_ok());
        assert!(lim.is_low_tokens(t0 + S * 2));
        lim.remove_tokens(t0 + S * 2, 1.0);
        assert!(rx.try_recv().is_err());
    }

    // go: pd/client/resource_group/controller TestHandleTokenBucketUpdateEventCleansNotifyOnTimer L2 (no timer: the next use after the time applies it)
    #[tokio::test]
    async fn a_delayed_threshold_counts_from_its_time_on() {
        let t0 = Instant::now();
        let (lim, mut rx) = limiter(t0, 0.0, 0.0);
        let args = ReconfigureArgs {
            new_tokens: 10.0,
            delayed_threshold: Some((t0 + S * 3, 42.0)),
            ..Default::default()
        };
        lim.reconfigure(t0, args);
        lim.remove_tokens(t0 + S, 1.0);
        assert!(!lim.is_low_tokens(t0 + S * 2));
        assert!(lim.is_low_tokens(t0 + S * 3));
        assert!(rx.try_recv().is_err());
        lim.remove_tokens(t0 + S * 3, 1.0);
        assert!(rx.try_recv().is_ok());

        // A new configuration drops the one before it.
        lim.reconfigure(t0 + S * 3, args);
        lim.reconfigure(t0 + S * 3, ReconfigureArgs::default());
        assert!(!lim.is_low_tokens(t0 + S * 9));
    }

    // go: pd/client/resource_group/controller TestCancel L2 (one reservation; the error text is TestCancel's)
    #[tokio::test(start_paused = true)]
    async fn a_request_that_stops_waiting_gives_its_tokens_back() {
        let t0 = Instant::now();
        let (lim, _rx) = limiter(t0, 1.0, 10.0);
        let r = lim.reserve(t0, 5.0, INF_DURATION).unwrap();
        assert_tokens(&lim, t0, 5.0);
        lim.cancel(t0 + S, &r);
        assert_tokens(&lim, t0 + S, 11.0);

        let (lim, _rx) = limiter(t0, 1.0, 1.0);
        let err = lim.reserve(t0, 5.0, S).unwrap_err();
        assert_eq!(
            err.to_string(),
            "[PD:client:ErrClientResourceGroupThrottled]exceeded resource group quota limitation, \
             estimated wait time 4s, ltb state is 1.00:-4.00"
        );
        assert_tokens(&lim, t0, 1.0);

        let r = lim.reserve(t0, 5.0, INF_DURATION).unwrap();
        assert_tokens(&lim, t0, -4.0);
        assert!(tokio::time::timeout(S, lim.wait(t0, r)).await.is_err());
        assert_tokens(&lim, t0 + S, 2.0);

        let now = Instant::now();
        let r = lim.reserve(now, 5.0, INF_DURATION).unwrap();
        assert_eq!(lim.wait(now, r).await, S * 3);
        assert_eq!(now.elapsed().as_secs(), 3);
        assert_tokens(&lim, now + S * 3, 0.0);
    }

    // go: pd/client/resource_group/controller TestReconfiguredChWakesMultipleWaiters L1
    #[tokio::test(start_paused = true)]
    async fn a_new_configuration_wakes_all_waiting_requests() {
        let t0 = Instant::now();
        let (lim, _rx) = limiter(t0, 1.0, 0.0);
        let waiters: Vec<_> = (0..5).map(|_| lim.reconfigured.notified()).collect();
        lim.reconfigure(t0 + S, ReconfigureArgs::default());
        tokio::time::timeout(S, futures::future::join_all(waiters))
            .await
            .expect("woken");
        let later = lim.reconfigured.notified();
        assert!(tokio::time::timeout(S, later).await.is_err());
    }

    // go: pd/client/resource_group/controller TestQPS L2 (on a paused clock)
    #[tokio::test(start_paused = true)]
    async fn many_requests_together_get_the_rate_of_the_bucket() {
        let t0 = Instant::now();
        let (lim, _rx) = limiter(t0, 4000.0, 0.0);
        let lim = std::sync::Arc::new(lim);
        let requests = (0..100).map(|_| {
            let lim = lim.clone();
            async move {
                let mut done = 0;
                while t0.elapsed() < S * 10 {
                    let now = Instant::now();
                    let r = lim.reserve(now, 10.0, S * 30).unwrap();
                    lim.wait(now, r).await;
                    done += 1;
                }
                done
            }
        });
        let done: i32 = futures::future::join_all(requests).await.iter().sum();
        assert!((3900..=4110).contains(&done), "{done}");
    }
}
