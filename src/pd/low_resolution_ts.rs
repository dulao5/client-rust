// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! The low-resolution timestamp of a cluster client: client-go's `pdOracle.lastTSMap`
//! (oracle/oracles/pd.go:281-333), the latest TSO the client has fetched.
//!
//! `LowResolutionTs` tracks the latest TSO fetched from PD together with its arrival monotonic
//! timestamp, supports singleflight `validate_read_ts` and local delta `stale_ts` calculation
//! (client-go `ValidateReadTS` / `GetStaleTimestamp`), and provides an opt-in configurable
//! background refresh loop controlled by [`LowResolutionTs::set_refresh_enabled`] and
//! [`LowResolutionTs::set_update_interval`].
//!
//! Periodic background refresh is **disabled by default** so clients that do not enable low
//! resolution TSO or stale reads issue zero background PD RPCs.

use std::fmt;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;
use std::time::Duration;

use futures::future::BoxFuture;
use futures::future::FutureExt;
use futures::future::Shared;
use log::warn;
use tokio::sync::oneshot;
use tokio::sync::watch;
use tokio::time::Instant;

use crate::proto::pdpb::Timestamp;
use crate::timestamp::TimestampExt;
use crate::Error;
use crate::Result;

/// Asynchronous PD TSO fetcher used by [`LowResolutionTs`] when validation or periodic refresh
/// needs a fresh timestamp from PD.
pub type TsFetcher = Arc<dyn Fn() -> BoxFuture<'static, Result<Timestamp>> + Send + Sync + 'static>;

type SharedValidationFlight = Shared<BoxFuture<'static, std::result::Result<Timestamp, String>>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RefreshConfig {
    enabled: bool,
    interval: Duration,
    generation: u64,
}

impl Default for RefreshConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            interval: LowResolutionTs::DEFAULT_UPDATE_INTERVAL,
            generation: 0,
        }
    }
}

struct Inner {
    last: Mutex<Option<(Timestamp, Instant)>>,
    fetcher: Mutex<Option<TsFetcher>>,
    runtime: Mutex<Option<tokio::runtime::Handle>>,
    config_tx: watch::Sender<RefreshConfig>,
    refresh_control: Mutex<()>,
    flight_gen: AtomicU64,
    validation_flight: Mutex<Option<(u64, SharedValidationFlight)>>,
}

/// See the module documentation.
#[derive(Clone)]
pub struct LowResolutionTs {
    inner: Arc<Inner>,
}

impl fmt::Debug for LowResolutionTs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let cfg = *self.inner.config_tx.borrow();
        let last = self
            .inner
            .last
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|(ts, _)| ts.version());
        f.debug_struct("LowResolutionTs")
            .field("last_ts", &last)
            .field("refresh_enabled", &cfg.enabled)
            .field("update_interval", &cfg.interval)
            .finish()
    }
}

impl Default for LowResolutionTs {
    fn default() -> Self {
        Self::new()
    }
}

// go: client-go oracles.pdOracle.Close L2
impl Drop for LowResolutionTs {
    fn drop(&mut self) {
        // Cancel any background refresher once the last strong handle is dropped.
        if Arc::strong_count(&self.inner) == 1 {
            self.set_refresh_enabled(false);
        }
    }
}

impl LowResolutionTs {
    /// The longest a timestamp is served by [`Self::low_resolution_ts`] without a refresh
    /// (`CR-PR2` invariant: cached timestamps `<= MAX_AGE` are returned without refreshing PD).
    pub const MAX_AGE: Duration = Duration::from_secs(2);
    /// Default periodic refresh interval (client-go `defaultOracleUpdateInterval = 2s`).
    pub const DEFAULT_UPDATE_INTERVAL: Duration = Duration::from_secs(2);
    /// Minimum allowed periodic refresh interval (`tidb_low_resolution_tso_update_interval` lower bound).
    pub const MIN_UPDATE_INTERVAL: Duration = Duration::from_millis(10);
    /// Maximum allowed periodic refresh interval (`tidb_low_resolution_tso_update_interval` upper bound).
    pub const MAX_UPDATE_INTERVAL: Duration = Duration::from_millis(60_000);

    // go: client-go oracles.NewPdOracle L3
    /// Construct a passive [`LowResolutionTs`] cache with periodic refresh disabled.
    pub fn new() -> Self {
        let (config_tx, _) = watch::channel(RefreshConfig::default());
        Self {
            inner: Arc::new(Inner {
                last: Mutex::new(None),
                fetcher: Mutex::new(None),
                runtime: Mutex::new(None),
                config_tx,
                refresh_control: Mutex::new(()),
                flight_gen: AtomicU64::new(0),
                validation_flight: Mutex::new(None),
            }),
        }
    }

    /// Construct a [`LowResolutionTs`] wired with a PD TSO `fetcher` (periodic refresh starts disabled).
    pub fn with_fetcher(fetcher: TsFetcher) -> Self {
        let this = Self::new();
        this.set_fetcher(fetcher);
        this
    }

    /// Install or replace the PD TSO fetcher used by validation, cold stale-ts lookups, and
    /// opt-in periodic background refresh.
    pub fn set_fetcher(&self, fetcher: TsFetcher) {
        *self.inner.fetcher.lock().unwrap_or_else(|e| e.into_inner()) = Some(fetcher);
    }

    /// Configure the Tokio runtime handle used for background periodic refresh and detached
    /// singleflight TSO validation RPCs.
    pub fn set_runtime(&self, handle: tokio::runtime::Handle) {
        *self.inner.runtime.lock().unwrap_or_else(|e| e.into_inner()) = Some(handle);
    }

    // go: client-go oracles.pdOracle.setLastTS L2
    /// Record a TSO the client fetched (client-go `setLastTS`: keeps the larger one).
    pub fn set_last_ts(&self, ts: &Timestamp) {
        self.inner.set_last_ts(ts);
    }

    // go: client-go oracles.lowResolutionTsFuture.Wait L2
    // go: client-go oracles.pdOracle.GetLowResolutionTimestampAsync L2
    // go: client-go oracles.pdOracle.getLastTS L2
    /// The latest fetched TSO regardless of age, or `None` if no TSO has been recorded yet.
    pub fn last_ts(&self) -> Option<Timestamp> {
        self.inner
            .last
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|(ts, _)| ts.clone())
    }

    // go: client-go oracles.pdOracle.GetLowResolutionTimestamp L2
    /// The latest fetched TSO (client-go `GetLowResolutionTimestamp`, pd.go:577), or `None`
    /// if none was fetched within [`Self::MAX_AGE`].
    pub fn low_resolution_ts(&self) -> Option<Timestamp> {
        let last = self.inner.last.lock().unwrap_or_else(|e| e.into_inner());
        last.as_ref()
            .filter(|(_, at)| at.elapsed() < Self::MAX_AGE)
            .map(|(ts, _)| ts.clone())
    }

    /// Current configured periodic update interval.
    pub fn update_interval(&self) -> Duration {
        self.inner.config_tx.borrow().interval
    }

    /// Return whether opt-in periodic background TSO refresh is currently enabled.
    pub fn is_refresh_enabled(&self) -> bool {
        self.inner.config_tx.borrow().enabled
    }

    // go: client-go oracles.pdOracle.SetLowResolutionTimestampUpdateInterval L2
    /// Set the periodic background refresh interval, rejecting zero intervals (matching Go
    /// `SetLowResolutionTimestampUpdateInterval`) and clamping positive intervals to
    /// `[MIN_UPDATE_INTERVAL, MAX_UPDATE_INTERVAL]` (`[10ms, 60_000ms]`).
    ///
    /// Does not start background refreshing by itself; call [`Self::set_refresh_enabled`] to opt in.
    pub fn set_update_interval(&self, interval: Duration) -> Result<()> {
        if interval.is_zero() {
            return Err(Error::StringError("updateInterval must be > 0".to_owned()));
        }
        let clamped = interval.clamp(Self::MIN_UPDATE_INTERVAL, Self::MAX_UPDATE_INTERVAL);
        {
            let _guard = self
                .inner
                .refresh_control
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let mut cfg = *self.inner.config_tx.borrow();
            cfg.interval = clamped;
            self.inner.config_tx.send_replace(cfg);
        }
        crate::metrics::low_resolution_tso_update_interval(clamped);
        Ok(())
    }

    /// Enable or disable periodic background PD TSO refreshing.
    ///
    /// Periodic refreshing is **disabled by default** (zero background PD RPCs). Calling
    /// `set_refresh_enabled(false)` promptly cancels any active background task and stops further
    /// PD RPCs.
    pub fn set_refresh_enabled(&self, enabled: bool) {
        let _guard = self
            .inner
            .refresh_control
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut cfg = *self.inner.config_tx.borrow();
        if cfg.enabled == enabled {
            return;
        }
        cfg.enabled = enabled;
        cfg.generation = cfg.generation.wrapping_add(1);
        self.inner.config_tx.send_replace(cfg);

        if !enabled {
            return;
        }

        let Some(fetcher) = self
            .inner
            .fetcher
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
        else {
            warn!("low_resolution_ts refresh enabled without a TSO fetcher configured");
            return;
        };

        let Some(handle) = self.inner.runtime_handle() else {
            warn!("low_resolution_ts refresh enabled outside a Tokio runtime");
            return;
        };

        let weak = Arc::downgrade(&self.inner);
        let config_rx = self.inner.config_tx.subscribe();
        let initial_tick = Instant::now();
        let generation = cfg.generation;
        handle.spawn(run_refresh_loop(
            weak,
            fetcher,
            config_rx,
            generation,
            initial_tick,
        ));
    }

    // go: client-go oracles.pdOracle.ValidateReadTS L2
    /// Validate that `read_ts` does not exceed the latest TSO allocated by PD
    /// (client-go `pdOracle.ValidateReadTS`, pd.go:667-714).
    ///
    /// - When `MaxInt64 <= read_ts < MaxUint64`, returns [`Error::ReadTsOutOfRange`] with 0 RPCs.
    /// - When `read_ts == u64::MAX`, returns [`Error::LatestStaleRead`] if `is_stale_read`, else
    ///   `Ok(())` with 0 RPCs.
    /// - When cached `last_ts >= read_ts`, returns `Ok(())` immediately with 0 RPCs.
    /// - Otherwise coalesces concurrent callers into a singleflight PD `GetTimestamp` RPC, updates
    ///   `last_ts`, and returns [`Error::FutureTsRead`] if `read_ts > fresh_ts`.
    pub async fn validate_read_ts(&self, read_ts: u64, is_stale_read: bool) -> Result<()> {
        if read_ts >= i64::MAX as u64 && read_ts < u64::MAX {
            return Err(Error::ReadTsOutOfRange { read_ts });
        }
        if read_ts == u64::MAX {
            if is_stale_read {
                return Err(Error::LatestStaleRead);
            }
            return Ok(());
        }

        if let Some(cached) = self.last_ts() {
            if read_ts <= cached.version() {
                return Ok(());
            }
        }

        let fresh = self.inner.singleflight_fetch().await?;
        let current_ts = fresh.version();
        if read_ts > current_ts {
            return Err(Error::FutureTsRead {
                read_ts,
                current_ts,
            });
        }
        Ok(())
    }

    // go: client-go oracles.pdOracle.getStaleTimestamp L2
    /// Synchronously estimate the timestamp `prev_seconds` ago using only the cached `last_ts`
    /// and its monotonic elapsed duration since arrival (0 PD RPCs).
    pub fn cached_stale_ts(&self, prev_seconds: u64) -> Result<u64> {
        // go: client-go oracles.pdOracle.getLastTSWithArrivalTS L2
        let cached = {
            let guard = self.inner.last.lock().unwrap_or_else(|e| e.into_inner());
            guard.clone()
        };
        let Some((ts, arrival)) = cached else {
            return Err(Error::StringError(
                "get stale timestamp fail: no cached timestamp".to_owned(),
            ));
        };
        compute_stale_ts(&ts, arrival, prev_seconds)
    }

    // go: client-go oracles.pdOracle.GetStaleTimestamp L2
    /// Estimate the timestamp `prev_seconds` seconds ago matching client-go `GetStaleTimestamp`
    /// (pd.go:607-632) using the last observed physical TS plus local monotonic clock delta.
    ///
    /// Makes 0 PD RPCs when `last_ts` is already cached; fetches one TSO on cold start.
    pub async fn stale_ts(&self, prev_seconds: u64) -> Result<u64> {
        let cached = {
            let guard = self.inner.last.lock().unwrap_or_else(|e| e.into_inner());
            guard.clone()
        };
        match cached {
            Some((ts, arrival)) => compute_stale_ts(&ts, arrival, prev_seconds),
            None => {
                let ts = self.inner.singleflight_fetch().await?;
                let arrival = {
                    let guard = self.inner.last.lock().unwrap_or_else(|e| e.into_inner());
                    guard
                        .as_ref()
                        .filter(|(t, _)| t.version() == ts.version())
                        .map(|(_, at)| *at)
                        .unwrap_or_else(Instant::now)
                };
                compute_stale_ts(&ts, arrival, prev_seconds)
            }
        }
    }
}

impl Inner {
    fn set_last_ts(&self, ts: &Timestamp) {
        let mut last = self.last.lock().unwrap_or_else(|e| e.into_inner());
        if last
            .as_ref()
            .is_none_or(|(t, _)| t.version() < ts.version())
        {
            *last = Some((ts.clone(), Instant::now()));
        }
    }

    fn runtime_handle(&self) -> Option<tokio::runtime::Handle> {
        self.runtime
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
    }

    // go: client-go oracles.pdOracle.getCurrentTSForValidation L2
    async fn singleflight_fetch(self: &Arc<Self>) -> Result<Timestamp> {
        let shared = {
            let mut flight = self
                .validation_flight
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some((_, shared)) = flight.as_ref() {
                shared.clone()
            } else {
                let fetcher = self
                    .fetcher
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
                    .ok_or_else(|| Error::InternalError {
                        message: "low resolution TSO fetcher is not configured".to_owned(),
                    })?;
                let gen = self.flight_gen.fetch_add(1, Ordering::Relaxed) + 1;
                let shared = self.start_validation_flight(gen, fetcher);
                *flight = Some((gen, shared.clone()));
                shared
            }
        };

        shared
            .await
            .map_err(|msg| Error::StringError(format!("fail to validate read timestamp: {msg}")))
    }

    fn start_validation_flight(
        self: &Arc<Self>,
        gen: u64,
        fetcher: TsFetcher,
    ) -> SharedValidationFlight {
        let inner = Arc::clone(self);
        if let Some(handle) = self.runtime_handle() {
            let (tx, rx) = oneshot::channel();
            // Detach the PD fetch onto the Tokio runtime so one caller dropping its future
            // does not cancel the shared singleflight RPC for remaining waiters.
            handle.spawn(async move {
                crate::metrics::validate_read_ts_from_pd();
                let res = fetcher().await;
                if let Ok(ts) = &res {
                    inner.set_last_ts(ts);
                }
                inner.clear_validation_flight(gen);
                let _ = tx.send(res.map_err(|e| e.to_string()));
            });
            async move {
                rx.await
                    .unwrap_or_else(|_| Err("validation RPC task aborted".to_owned()))
            }
            .boxed()
            .shared()
        } else {
            async move {
                crate::metrics::validate_read_ts_from_pd();
                let res = fetcher().await;
                if let Ok(ts) = &res {
                    inner.set_last_ts(ts);
                }
                inner.clear_validation_flight(gen);
                res.map_err(|e| e.to_string())
            }
            .boxed()
            .shared()
        }
    }

    fn clear_validation_flight(&self, gen: u64) {
        let mut flight = self
            .validation_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if matches!(flight.as_ref(), Some((g, _)) if *g == gen) {
            *flight = None;
        }
    }
}

// go: client-go oracles.pdOracle.getStaleTimestampWithLastTS L2
fn compute_stale_ts(ts: &Timestamp, arrival: Instant, prev_seconds: u64) -> Result<u64> {
    let physical_ms = ts.physical;
    if physical_ms < 0 || (physical_ms as u64) / 1000 <= prev_seconds {
        return Err(Error::StringError(format!(
            "invalid prevSecond {prev_seconds}"
        )));
    }
    let elapsed_ms = arrival.elapsed().as_millis() as i128;
    let prev_ms = (prev_seconds as i128) * 1000;
    let stale_ms = (physical_ms as i128) + elapsed_ms - prev_ms;
    if stale_ms < 0 || stale_ms > (i64::MAX >> 18) as i128 {
        return Err(Error::StringError(format!(
            "invalid prevSecond {prev_seconds}"
        )));
    }
    Ok((stale_ms as u64) << 18)
}

async fn wait_until_stopped(rx: &mut watch::Receiver<RefreshConfig>, generation: u64) {
    loop {
        {
            let cfg = *rx.borrow_and_update();
            if !cfg.enabled || cfg.generation != generation {
                return;
            }
        }
        if rx.changed().await.is_err() {
            return;
        }
    }
}

// go: client-go oracles.pdOracle.updateTS L3
async fn run_refresh_loop(
    weak: Weak<Inner>,
    fetcher: TsFetcher,
    mut config_rx: watch::Receiver<RefreshConfig>,
    generation: u64,
    initial_tick: Instant,
) {
    let mut last_tick = initial_tick;
    let mut next_tick = initial_tick + config_rx.borrow().interval;

    loop {
        {
            let cfg = *config_rx.borrow_and_update();
            if !cfg.enabled || cfg.generation != generation {
                return;
            }
        }

        let sleep = tokio::time::sleep_until(next_tick);
        tokio::pin!(sleep);
        tokio::select! {
            biased;
            changed = config_rx.changed() => {
                if changed.is_err() {
                    return;
                }
                let cfg = *config_rx.borrow_and_update();
                if !cfg.enabled || cfg.generation != generation {
                    return;
                }
                next_tick = (last_tick + cfg.interval).max(Instant::now());
            }
            _ = &mut sleep => {
                let Some(inner) = weak.upgrade() else {
                    return;
                };
                {
                    let cfg = *config_rx.borrow();
                    if !cfg.enabled || cfg.generation != generation {
                        return;
                    }
                }
                let rpc_fut = fetcher();
                let res = tokio::select! {
                    biased;
                    _ = wait_until_stopped(&mut config_rx, generation) => {
                        return;
                    }
                    res = rpc_fut => res,
                };
                match res {
                    Ok(ts) => {
                        let cfg = *config_rx.borrow();
                        if !cfg.enabled || cfg.generation != generation {
                            return;
                        }
                        inner.set_last_ts(&ts);
                    }
                    Err(e) => {
                        warn!(error:% = e; "low_resolution_ts background update failed");
                    }
                }
                last_tick = Instant::now();
                let interval = config_rx.borrow().interval;
                next_tick = last_tick + interval;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;

    use super::*;

    fn ts_from_physical_logical(physical_ms: i64, logical: i64) -> Timestamp {
        Timestamp {
            physical: physical_ms,
            logical,
            ..Default::default()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn keeps_the_latest_and_expires() {
        let lr = LowResolutionTs::default();
        assert!(lr.low_resolution_ts().is_none());
        lr.set_last_ts(&Timestamp::from_version(10));
        lr.set_last_ts(&Timestamp::from_version(5)); // older: ignored
        assert_eq!(lr.low_resolution_ts().unwrap().version(), 10);
        tokio::time::advance(LowResolutionTs::MAX_AGE).await;
        assert!(lr.low_resolution_ts().is_none());
        // Raw last_ts remains visible regardless of MAX_AGE.
        assert_eq!(lr.last_ts().unwrap().version(), 10);
        lr.set_last_ts(&Timestamp::from_version(11));
        assert_eq!(lr.low_resolution_ts().unwrap().version(), 11);
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_disabled_by_default_makes_zero_pd_rpcs() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_c = calls.clone();
        let lr = LowResolutionTs::with_fetcher(Arc::new(move || {
            let n = calls_c.fetch_add(1, Ordering::SeqCst) + 1;
            async move { Ok(Timestamp::from_version(1000 + n as u64)) }.boxed()
        }));

        assert!(!lr.is_refresh_enabled());
        // Even changing interval while disabled must not start periodic RPCs.
        lr.set_update_interval(Duration::from_millis(100)).unwrap();
        assert!(!lr.is_refresh_enabled());

        // Advance >= 60s in paused simulated time; must remain 0 PD RPCs while inactive.
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        // Opt-in enables periodic ticks at the configured 100ms cadence.
        lr.set_refresh_enabled(true);
        assert!(lr.is_refresh_enabled());
        tokio::time::sleep(Duration::from_millis(350)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert_eq!(lr.last_ts().unwrap().version(), 1003);

        // Changing interval updates cadence dynamically (stretch to 500ms).
        lr.set_update_interval(Duration::from_millis(500)).unwrap();
        // Wait for next tick after last_tick (at 300ms): fires at 800ms total (+450ms from 350ms).
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 4);

        // Disable stops further PD RPCs even across >= 60s.
        lr.set_refresh_enabled(false);
        assert!(!lr.is_refresh_enabled());
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn interval_validation_and_clamping() {
        let lr = LowResolutionTs::new();
        assert_eq!(
            lr.update_interval(),
            LowResolutionTs::DEFAULT_UPDATE_INTERVAL
        );

        assert!(lr.set_update_interval(Duration::ZERO).is_err());

        lr.set_update_interval(Duration::from_millis(1)).unwrap();
        assert_eq!(lr.update_interval(), LowResolutionTs::MIN_UPDATE_INTERVAL);

        lr.set_update_interval(Duration::from_secs(120)).unwrap();
        assert_eq!(lr.update_interval(), LowResolutionTs::MAX_UPDATE_INTERVAL);

        lr.set_update_interval(Duration::from_millis(250)).unwrap();
        assert_eq!(lr.update_interval(), Duration::from_millis(250));
    }

    #[tokio::test(start_paused = true)]
    async fn drop_cancels_background_refresh() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_c = calls.clone();
        let lr = LowResolutionTs::with_fetcher(Arc::new(move || {
            calls_c.fetch_add(1, Ordering::SeqCst);
            async { Ok(Timestamp::from_version(42)) }.boxed()
        }));
        lr.set_update_interval(Duration::from_millis(50)).unwrap();
        lr.set_refresh_enabled(true);
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        drop(lr);
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn validate_read_ts_edge_cases_and_singleflight() {
        let calls = Arc::new(AtomicUsize::new(0));
        let next_ts = Arc::new(AtomicU64::new(100));
        let gate = Arc::new(tokio::sync::Notify::new());
        let block = Arc::new(AtomicBool::new(false));

        let (calls_c, next_c, gate_c, block_c) =
            (calls.clone(), next_ts.clone(), gate.clone(), block.clone());
        let lr = LowResolutionTs::with_fetcher(Arc::new(move || {
            let calls = calls_c.clone();
            let next_ts = next_c.clone();
            let gate = gate_c.clone();
            let block = block_c.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                if block.load(Ordering::SeqCst) {
                    gate.notified().await;
                }
                Ok(Timestamp::from_version(next_ts.load(Ordering::SeqCst)))
            }
            .boxed()
        }));

        // MaxUint64: stale fails with LatestStaleRead (0 RPCs); non-stale succeeds (0 RPCs).
        let err = lr.validate_read_ts(u64::MAX, true).await.unwrap_err();
        assert!(matches!(err, Error::LatestStaleRead), "got {err:?}");
        lr.validate_read_ts(u64::MAX, false).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        // MaxInt64 <= read_ts < MaxUint64 fails with ReadTsOutOfRange (0 RPCs).
        for bad in [i64::MAX as u64, (i64::MAX as u64) + 1, u64::MAX - 1] {
            let err = lr.validate_read_ts(bad, true).await.unwrap_err();
            assert!(
                matches!(err, Error::ReadTsOutOfRange { read_ts } if read_ts == bad),
                "got {err:?}"
            );
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        // Cold cache read_ts = 50 -> triggers 1 PD RPC (returns 100), caches 100.
        lr.validate_read_ts(50, true).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Cached 100 >= read_ts (even after > 2s MAX_AGE!) -> 0 RPCs.
        tokio::time::advance(Duration::from_secs(5)).await;
        lr.validate_read_ts(100, true).await.unwrap();
        lr.validate_read_ts(80, false).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Concurrent callers exceeding cached (100) coalesce into 1 PD RPC (returns 200),
        // and cancelling one waiter must not cancel remaining waiters.
        next_ts.store(200, Ordering::SeqCst);
        block.store(true, Ordering::SeqCst);

        let f_cancel = tokio::spawn({
            let lr = lr.clone();
            async move { lr.validate_read_ts(150, true).await }
        });
        let f_ok1 = tokio::spawn({
            let lr = lr.clone();
            async move { lr.validate_read_ts(180, true).await }
        });
        let f_ok2 = tokio::spawn({
            let lr = lr.clone();
            async move { lr.validate_read_ts(200, true).await }
        });
        let f_future = tokio::spawn({
            let lr = lr.clone();
            async move { lr.validate_read_ts(250, true).await }
        });

        tokio::task::yield_now().await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        // Cancel the first caller while PD RPC is still in flight.
        f_cancel.abort();
        let _ = f_cancel.await;
        tokio::task::yield_now().await;

        block.store(false, Ordering::SeqCst);
        gate.notify_waiters();

        f_ok1.await.unwrap().unwrap();
        f_ok2.await.unwrap().unwrap();
        let err = f_future.await.unwrap().unwrap_err();
        assert!(
            matches!(
                err,
                Error::FutureTsRead {
                    read_ts: 250,
                    current_ts: 200
                }
            ),
            "got {err:?}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(lr.last_ts().unwrap().version(), 200);
    }

    #[tokio::test(start_paused = true)]
    async fn stale_ts_uses_monotonic_elapsed_and_checks_bounds() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_c = calls.clone();
        let seed_physical_ms = 1_700_000_000_000i64;
        let lr = LowResolutionTs::with_fetcher(Arc::new(move || {
            calls_c.fetch_add(1, Ordering::SeqCst);
            async move { Ok(ts_from_physical_logical(seed_physical_ms, 7)) }.boxed()
        }));

        // Sync cached_stale_ts fails when uninitialized.
        assert!(lr.cached_stale_ts(5).is_err());

        // Async stale_ts initializes cold cache with 1 PD RPC.
        tokio::time::advance(Duration::from_secs(2)).await;
        let ts = lr.stale_ts(10).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(ts, ((seed_physical_ms - 10_000) as u64) << 18);

        // Advance 3s with no new PD RPC -> stale_ts shifts forward by 3s using monotonic clock delta.
        tokio::time::advance(Duration::from_secs(3)).await;
        let ts2 = lr.stale_ts(10).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(ts2, ((seed_physical_ms - 7_000) as u64) << 18);

        // Invalid large prev_seconds fails with 0 extra PD RPCs.
        let err = lr.stale_ts(1_000_000_000_000).await.unwrap_err();
        assert!(err.to_string().contains("invalid prevSecond"), "{err}");
        let err = lr.stale_ts(u64::MAX).await.unwrap_err();
        assert!(err.to_string().contains("invalid prevSecond"), "{err}");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    // go: client-go oracles.pdOracle.ValidateReadTS L2
    // Replays all 31 differential oracle vectors (`tso_compose`, `validate_read_ts`, `stale_ts`)
    // in `tests/vectors/client_go_v2/oracle.jsonl` generated from pinned `client-go`
    // (`c3b50791b9fb`, `oracle/oracle.go` & `oracle/oracles/pd.go`).
    #[tokio::test(start_paused = true)]
    async fn govec_replay_oracle_vectors() {
        let raw = include_str!("../../tests/vectors/client_go_v2/oracle.jsonl");
        let mut replayed = 0usize;
        for (line_no, line) in raw.lines().enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            let v: serde_json::Value = serde_json::from_str(line)
                .unwrap_or_else(|e| panic!("oracle.jsonl:{}: {e}", line_no + 1));
            let kind = v["kind"].as_str().unwrap();
            let id = v["id"].as_str().unwrap();
            replayed += 1;

            match kind {
                "tso_compose" => {
                    let physical = v["physical"].as_i64().unwrap();
                    let logical = v["logical"].as_i64().unwrap();
                    let exp_composed = v["composed"].as_u64().unwrap();
                    let exp_phys = v["extracted_physical"].as_i64().unwrap();
                    let exp_log = v["extracted_logical"].as_i64().unwrap();

                    let ts = ts_from_physical_logical(physical, logical);
                    assert_eq!(ts.version(), exp_composed, "vector {id}: ComposeTS");
                    let roundtrip = Timestamp::from_version(exp_composed);
                    assert_eq!(roundtrip.physical, exp_phys, "vector {id}: ExtractPhysical");
                    assert_eq!(roundtrip.logical, exp_log, "vector {id}: ExtractLogical");
                }
                "validate_read_ts" => {
                    let cached_phys = v["cached_physical_ms"].as_i64().unwrap();
                    let cached_log = v["cached_logical"].as_i64().unwrap();
                    let fresh_phys = v["fresh_physical_ms"].as_i64().unwrap();
                    let fresh_log = v["fresh_logical"].as_i64().unwrap();
                    let read_ts = v["read_ts"].as_u64().unwrap();
                    let is_stale_read = v["is_stale_read"].as_bool().unwrap();
                    let exp_result = v["expected_result"].as_str().unwrap();
                    let exp_pd_calls = v["expected_pd_calls"].as_u64().unwrap() as usize;

                    let pd_calls = Arc::new(AtomicUsize::new(0));
                    let pd_calls_c = pd_calls.clone();
                    let lr = LowResolutionTs::with_fetcher(Arc::new(move || {
                        pd_calls_c.fetch_add(1, Ordering::SeqCst);
                        async move { Ok(ts_from_physical_logical(fresh_phys, fresh_log)) }.boxed()
                    }));
                    lr.set_last_ts(&ts_from_physical_logical(cached_phys, cached_log));

                    let res = lr.validate_read_ts(read_ts, is_stale_read).await;
                    let actual = match &res {
                        Ok(()) => "ok",
                        Err(Error::ReadTsOutOfRange { .. }) => "out_of_range",
                        Err(Error::LatestStaleRead) => "latest_stale_read",
                        Err(Error::FutureTsRead { .. }) => "future_ts_read",
                        Err(other) => panic!("vector {id}: unexpected error variant: {other:?}"),
                    };
                    assert_eq!(actual, exp_result, "vector {id}: result mismatch ({res:?})");
                    assert_eq!(
                        pd_calls.load(Ordering::SeqCst),
                        exp_pd_calls,
                        "vector {id}: PD RPC count mismatch"
                    );
                }
                "stale_ts" => {
                    let cached_phys = v["cached_physical_ms"].as_i64().unwrap();
                    let cached_log = v["cached_logical"].as_i64().unwrap();
                    let prev_second = v["prev_second"].as_u64().unwrap();
                    let expect_err = v["expect_err"].as_bool().unwrap();

                    let lr = LowResolutionTs::new();
                    lr.set_last_ts(&ts_from_physical_logical(cached_phys, cached_log));
                    let res = lr.cached_stale_ts(prev_second);
                    if expect_err {
                        assert!(res.is_err(), "vector {id}: expected error, got {res:?}");
                    } else {
                        let exp_ts = v["expected_ts"].as_u64().unwrap();
                        assert_eq!(
                            res.unwrap(),
                            exp_ts,
                            "vector {id}: stale_ts mismatch under paused clock"
                        );
                    }
                }
                other => panic!("unexpected oracle vector kind: {other}"),
            }
        }
        assert_eq!(replayed, 31, "expected all 31 oracle vectors to replay");
    }
}
