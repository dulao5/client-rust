// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! What one resource group consumes, and the tokens it has for it
//! (Go `groupCostController`, `pd/client/resource_group/controller/controller.go`).
//!
//! Groups are limited by request units only (`GroupMode_RUMode`), as in Go, which refuses the
//! raw resource mode when it makes the controller of a group.

use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Duration;

use arc_swap::ArcSwap;
use log::info;
use tokio::sync::mpsc;
use tokio::time::Instant;

use super::limiter::Limiter;
use super::limiter::ReconfigureArgs;
use super::RuConsumption;
use crate::proto::resource_manager;
use crate::Error;
use crate::Result;

/// How long it should take to use the tokens of one request to PD (Go `defaultTargetPeriod`).
pub(super) const TARGET_PERIOD: Duration = Duration::from_secs(5);
/// How often the state of the groups is updated (Go `defaultGroupStateUpdateInterval`).
pub(super) const STATE_UPDATE_INTERVAL: Duration = Duration::from_secs(1);

const MOVING_AVG_FACTOR: f64 = 0.5;
const NOTIFY_FRACTION: f64 = 0.1;
const TOKEN_RESERVE_FRACTION: f64 = 0.8;
const CONSUMPTIONS_REPORTING_THRESHOLD: f64 = 100.0;
const EXTENDED_REPORTING_PERIOD_FACTOR: u32 = 4;
const NEED_TOKENS_AMPLIFICATION: f64 = 1.1;
const TRICKLE_RESERVE_DURATION: Duration = Duration::from_millis(1250);
/// 4 MiB, that is 16 RRU. (Go `bigRequestThreshold`)
const BIG_REQUEST_THRESHOLD: f64 = (4 * 1024 * 1024) as f64;

/// How long a request waits for tokens (the client part of Go `RUConfig`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct WaitConfig {
    /// A request that would have to wait longer is refused (`LTBMaxWaitDuration`).
    pub max_wait: Duration,
    /// After a refusal, the next try is after this time or when new tokens arrive.
    pub retry_interval: Duration,
    pub retry_times: u32,
}

/// Which groups ask for tokens (Go `selectType`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Select {
    /// Those that are low or whose consumption is due to be reported.
    PeriodicReport,
    /// Those that are low.
    LowTokens,
}

#[derive(Debug, Default)]
struct Usage {
    consumption: RuConsumption,
    /// For the penalty: `all_stores` when the last request to the store was sent, and what
    /// requests to this store have consumed since.
    by_store: HashMap<u64, RuConsumption>,
    all_stores: RuConsumption,
}

#[derive(Debug)]
struct RunState {
    now: Instant,
    last_request_time: Instant,
    /// Set from a request to PD until its answer; if there is none, the next tick asks again.
    request_in_progress: bool,
    initial_request_completed: bool,
    consumption: RuConsumption,
    last_request_consumption: RuConsumption,
    /// Moving average of the RU consumed per second, to estimate what is needed next.
    avg_ru_per_sec: f64,
    avg_last_ru: f64,
    avg_last_time: Instant,
    /// Until when the tokens of the last answer trickle in, and how fast.
    last_deadline: Option<Instant>,
    last_rate: f64,
    in_degraded_mode: bool,
    /// Whether nothing was consumed at the last cleanup.
    inactive: bool,
}

// go: pd/client/resource_group/controller groupCostController L2 (request units only)
#[derive(Debug)]
pub(super) struct GroupCostController {
    /// The name PD knows the tokens by: "default" for a deleted group.
    name: String,
    meta: ArcSwap<resource_manager::ResourceGroup>,
    limiter: Limiter,
    /// No limit: requests skip the token bucket.
    burstable: AtomicBool,
    /// PD hands out the tokens slowly.
    throttled: AtomicBool,
    usage: Mutex<Usage>,
    run: Mutex<RunState>,
}

/// Takes the cost of a request that was not sent off the consumption again.
struct NotSent<'a> {
    group: &'a GroupCostController,
    delta: &'a RuConsumption,
    sent: bool,
}

impl Drop for NotSent<'_> {
    fn drop(&mut self) {
        if !self.sent {
            self.group.usage().consumption.sub(self.delta);
        }
    }
}

// go: pd/client/resource_group/controller getRUTokenBucketSetting L2
fn token_settings(
    group: &resource_manager::ResourceGroup,
) -> Option<&resource_manager::TokenLimitSettings> {
    group.r_u_settings.as_ref()?.r_u.as_ref()?.settings.as_ref()
}

impl GroupCostController {
    // go: pd/client/resource_group/controller newGroupCostController L1
    // go: pd/client/resource_group/controller groupCostController.initRunState L1
    pub fn new(
        meta: Arc<resource_manager::ResourceGroup>,
        low_tokens: mpsc::Sender<Instant>,
    ) -> Result<Self> {
        if meta.mode != resource_manager::GroupMode::RuMode as i32 {
            return Err(Error::ResourceGroupConfigUnavailable(
                "not supports the resource type".to_owned(),
            ));
        }
        let Some(settings) = token_settings(&meta) else {
            return Err(Error::ResourceGroupConfigUnavailable(
                "not configured".to_owned(),
            ));
        };
        let now = Instant::now();
        let tokens = settings.fill_rate as f64;
        let args = ReconfigureArgs {
            new_tokens: tokens,
            new_rate: 0.0,
            new_burst: settings.burst_limit.min(0),
            // Asks for tokens as soon as the group starts to use them.
            notify_threshold: (tokens * TOKEN_RESERVE_FRACTION).max(1.0),
            delayed_threshold: None,
        };
        let name = meta.name.clone();
        Ok(GroupCostController {
            limiter: Limiter::new(name.clone(), now, args, low_tokens),
            name,
            burstable: AtomicBool::new(settings.burst_limit < 0),
            throttled: AtomicBool::new(false),
            usage: Mutex::default(),
            run: Mutex::new(RunState {
                now,
                last_request_time: now.checked_sub(TARGET_PERIOD).unwrap_or(now),
                request_in_progress: false,
                initial_request_completed: false,
                consumption: RuConsumption::default(),
                last_request_consumption: RuConsumption::default(),
                avg_ru_per_sec: 0.0,
                avg_last_ru: 0.0,
                avg_last_time: now,
                last_deadline: None,
                last_rate: 0.0,
                in_degraded_mode: false,
                inactive: false,
            }),
            meta: ArcSwap::new(meta),
        })
    }

    fn usage(&self) -> MutexGuard<'_, Usage> {
        self.usage.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn run(&self) -> MutexGuard<'_, RunState> {
        self.run.lock().unwrap_or_else(|e| e.into_inner())
    }

    // go: pd/client/resource_group/controller groupCostController.modifyMeta L1
    pub fn modify_meta(&self, meta: Arc<resource_manager::ResourceGroup>) {
        self.meta.store(meta);
    }

    fn fill_rate(&self) -> f64 {
        token_settings(&self.meta.load()).map_or(0.0, |s| s.fill_rate as f64)
    }

    // go: pd/client/resource_group/controller groupCostController.onRequestWaitImpl L1
    /// Takes the tokens for a request that costs `delta`, waiting for them if necessary. Returns
    /// what the group consumed on other stores since its last request to `store_id` (the
    /// penalty) and how long it waited.
    pub async fn on_request(
        &self,
        config: &WaitConfig,
        delta: &RuConsumption,
        store_id: u64,
    ) -> Result<(RuConsumption, Duration)> {
        let mut waited = Duration::ZERO;
        let limited = !self.burstable.load(Ordering::Relaxed);
        if limited {
            self.usage().consumption.add(delta);
            let mut not_sent = NotSent {
                group: self,
                delta,
                sent: false,
            };
            // Boxed: most groups have no limit, and their requests should not carry this future.
            waited = Box::pin(self.acquire_tokens(config, delta.ru(), false)).await?;
            not_sent.sent = true;
        }

        let mut usage = self.usage();
        if !limited {
            usage.consumption.add(delta);
        }
        let all_stores = usage.all_stores;
        // Set at once and not when the request has succeeded: requests at the same time would all
        // carry the same large penalty. Failures are rare.
        let penalty = match usage.by_store.insert(store_id, all_stores) {
            Some(store) => {
                let mut penalty = all_stores;
                penalty.sub(&store);
                penalty
            }
            None => RuConsumption::default(),
        };
        Ok((penalty, waited))
    }

    // go: pd/client/resource_group/controller groupCostController.onResponseWaitImpl L1
    /// Takes the tokens for a response that costs `delta`. A small one never waits: the bucket
    /// goes into debt. `request` is what the request cost.
    pub async fn on_response(
        &self,
        config: &WaitConfig,
        delta: &RuConsumption,
        request: &RuConsumption,
        store_id: u64,
    ) -> Result<Duration> {
        let mut waited = Duration::ZERO;
        if !self.burstable.load(Ordering::Relaxed) {
            let allow_debt = delta.read_bytes + delta.write_bytes < BIG_REQUEST_THRESHOLD
                || !self.throttled.load(Ordering::Relaxed);
            waited = Box::pin(self.acquire_tokens(config, delta.ru(), allow_debt)).await?;
        }
        let mut usage = self.usage();
        usage.consumption.add(delta);
        // The penalty counts a request when it is completed, so its own cost is added here.
        let mut completed = *delta;
        completed.add(request);
        if let Some(store) = usage.by_store.get_mut(&store_id) {
            store.add(&completed);
        }
        usage.all_stores.add(&completed);
        Ok(waited)
    }

    // go: pd/client/resource_group/controller groupCostController.acquireTokens L1
    /// Takes `ru` tokens and returns how long it waited for them.
    async fn acquire_tokens(
        &self,
        config: &WaitConfig,
        ru: f64,
        allow_debt: bool,
    ) -> Result<Duration> {
        let mut waited = Duration::ZERO;
        if ru <= 0.0 {
            return Ok(waited);
        }
        let mut refused = None;
        for _ in 0..config.retry_times {
            let now = Instant::now();
            // Before the tokens are tried: new ones that arrive after that must wake it.
            let reconfigured = self.limiter.reconfigured.notified();
            if allow_debt {
                self.limiter.remove_tokens(now, ru);
                return Ok(waited);
            }
            match self.limiter.reserve(now, ru, config.max_wait) {
                Ok(reservation) => {
                    return Ok(waited + self.limiter.wait(now, reservation).await);
                }
                Err(err) => refused = Some(err),
            }
            let start = Instant::now();
            let _ = tokio::time::timeout(config.retry_interval, reconfigured).await;
            waited += start.elapsed();
        }
        refused.map_or(Ok(waited), Err)
    }

    // go: pd/client/resource_group/controller groupCostController.updateRunState L1
    pub fn update_run_state(&self) {
        let now = Instant::now();
        let consumption = self.usage().consumption;
        let mut run = self.run();
        run.consumption = consumption;
        run.now = now;
    }

    // go: pd/client/resource_group/controller groupCostController.updateAvgRUPerSec L1
    // go: pd/client/resource_group/controller groupCostController.calcAvg L1
    pub fn update_avg_ru_per_sec(&self) {
        self.burstable
            .store(self.limiter.burst() < 0, Ordering::Relaxed);
        let mut run = self.run();
        let elapsed = run.now.saturating_duration_since(run.avg_last_time);
        // The group may have been made after the last `update_run_state`.
        if elapsed.is_zero() {
            return;
        }
        let ru = run.consumption.ru();
        let ru_per_sec = (ru - run.avg_last_ru) / elapsed.as_secs_f64();
        run.avg_ru_per_sec =
            MOVING_AVG_FACTOR * run.avg_ru_per_sec + (1.0 - MOVING_AVG_FACTOR) * ru_per_sec;
        run.avg_last_time = run.now;
        run.avg_last_ru = ru;
    }

    // go: pd/client/resource_group/controller groupCostController.resetEmergencyTokenAcquisition L1
    pub fn reset_emergency_token_acquisition(&self) {
        self.limiter.reset_remaining_notify_times();
    }

    // go: pd/client/resource_group/controller groupCostController.shouldReportConsumption L1
    fn should_report_consumption(run: &RunState) -> bool {
        if !run.initial_request_completed {
            return true;
        }
        let since = run.now.saturating_duration_since(run.last_request_time);
        // `last_request_time` is set a little later than the tick it belongs to.
        if since + STATE_UPDATE_INTERVAL / 2 < TARGET_PERIOD {
            return false;
        }
        since >= TARGET_PERIOD * EXTENDED_REPORTING_PERIOD_FACTOR
            || run.consumption.ru() - run.last_request_consumption.ru()
                >= CONSUMPTIONS_REPORTING_THRESHOLD
    }

    // go: pd/client/resource_group/controller groupCostController.collectRequestAndConsumption L1
    // go: pd/client/resource_group/controller groupCostController.calcRequest L1
    /// The request to PD for tokens, with the consumption since the last one; `None` when the
    /// group does not need one now.
    pub fn collect_request(&self, select: Select) -> Option<resource_manager::TokenBucketRequest> {
        let mut run = self.run();
        let selected = run.request_in_progress
            || (select == Select::PeriodicReport && Self::should_report_consumption(&run))
            || self.limiter.is_low_tokens(run.now);
        if !selected {
            return None;
        }
        // PD sets the rate by what is asked for: ask for more than now, or a higher fill rate of
        // the group would not be used.
        let need = run.avg_ru_per_sec * TARGET_PERIOD.as_secs_f64() * NEED_TOKENS_AMPLIFICATION
            - self.limiter.available_tokens(run.now);
        let consumption = run.consumption;
        let since_last_request = run.last_request_consumption.advance_to(&consumption);
        run.last_request_time = Instant::now();
        run.request_in_progress = true;
        Some(resource_manager::TokenBucketRequest {
            resource_group_name: self.name.clone(),
            consumption_since_last_request: Some(since_last_request.into()),
            request: Some(resource_manager::token_bucket_request::Request::RuItems(
                resource_manager::token_bucket_request::RequestRu {
                    request_r_u: vec![resource_manager::RequestUnitItem {
                        r#type: resource_manager::RequestUnitType::Ru as i32,
                        value: need.max(0.0),
                    }],
                },
            )),
            ..Default::default()
        })
    }

    // go: pd/client/resource_group/controller groupCostController.handleTokenBucketResponse L1
    // go: pd/client/resource_group/controller groupCostController.handleRUTokenResponse L1
    pub fn handle_token_response(&self, response: &resource_manager::TokenBucketResponse) {
        let mut run = self.run();
        run.request_in_progress = false;
        for granted in &response.granted_r_u_tokens {
            let bucket = granted.granted_tokens.clone().unwrap_or_default();
            self.add_granted_tokens(&mut run, &bucket, granted.trickle_time_ms);
        }
        run.initial_request_completed = true;
    }

    // go: pd/client/resource_group/controller groupCostController.modifyTokenCounter L1
    fn add_granted_tokens(
        &self,
        run: &mut RunState,
        bucket: &resource_manager::TokenBucket,
        trickle_time_ms: i64,
    ) {
        let now = run.now;
        let mut granted = bucket.tokens;
        // Tokens of the last answer that have not trickled in yet are added to the new ones.
        if let Some(deadline) = run.last_deadline {
            granted += run.last_rate * deadline.saturating_duration_since(now).as_secs_f64();
        }
        run.in_degraded_mode = false;
        let settings = bucket.settings.clone().unwrap_or_default();
        let fill_rate = settings.fill_rate as f64;
        let mut args = ReconfigureArgs {
            new_burst: settings.burst_limit,
            ..Default::default()
        };
        if trickle_time_ms == 0 {
            // PD has enough tokens: all of them are there now.
            args.new_tokens = granted;
            args.new_rate = fill_rate;
            run.last_deadline = None;
            args.notify_threshold = (granted + self.limiter.available_tokens(now))
                .min(run.avg_ru_per_sec * TARGET_PERIOD.as_secs_f64())
                * NOTIFY_FRACTION;
            if args.new_burst < 0 {
                args.new_tokens = self.fill_rate();
            }
            self.throttled.store(false, Ordering::Relaxed);
        } else {
            // The tokens come in over this time.
            let trickle = Duration::from_millis(trickle_time_ms.max(0) as u64);
            args.new_rate = fill_rate + granted / trickle.as_secs_f64();
            // Ask for the next ones a little before the end.
            let ask_after = match trickle.checked_sub(TRICKLE_RESERVE_DURATION) {
                Some(d) if !d.is_zero() => d,
                _ => (trickle + TRICKLE_RESERVE_DURATION) / 2,
            };
            args.delayed_threshold = Some((Instant::now() + ask_after, 1.0));
            run.last_deadline = Some(now + trickle);
            self.throttled.store(true, Ordering::Relaxed);
        }
        run.last_rate = args.new_rate;
        self.limiter.reconfigure(now, args);
    }

    // go: pd/client/resource_group/controller groupCostController.applyDegradedMode L1
    // go: pd/client/resource_group/controller groupCostController.applyBasicConfigForRUTokenCounters L1
    /// PD does not answer: a group that is low goes on with its own fill rate.
    pub fn apply_degraded_mode(&self) {
        let mut run = self.run();
        if run.in_degraded_mode || !self.limiter.is_low_tokens(run.now) {
            return;
        }
        run.in_degraded_mode = true;
        let fill_rate = self.fill_rate();
        let args = ReconfigureArgs {
            new_rate: fill_rate,
            new_burst: fill_rate as i64,
            ..Default::default()
        };
        self.limiter.reconfigure(run.now, args);
        info!(
            name = self.name.as_str(), r#type = "RU";
            "[resource group controller] resource token bucket enter degraded mode"
        );
    }

    // go: pd/client/resource_group/controller ResourceGroupsController.cleanUpResourceGroup L2 (the part of one group)
    /// Whether the group can be forgotten: nothing was consumed since the last update, and that
    /// was so the last time as well, or the group is deleted.
    pub fn is_unused(&self, tombstone: bool) -> bool {
        let latest = self.usage().consumption;
        let mut run = self.run();
        let idle = latest.rru == run.consumption.rru && latest.wru == run.consumption.wru;
        let unused = idle && (run.inactive || tombstone);
        run.inactive = idle;
        unused
    }
}

#[cfg(test)]
mod tests {
    use super::super::KvCalculator;
    use super::super::RequestUnitConfig;
    use super::*;

    const S: Duration = Duration::from_secs(1);
    const CONFIG: WaitConfig = WaitConfig {
        max_wait: Duration::from_secs(30),
        retry_interval: Duration::from_millis(50),
        retry_times: 20,
    };

    fn group(fill_rate: u64, burst_limit: i64) -> resource_manager::ResourceGroup {
        resource_manager::ResourceGroup {
            name: "test".to_owned(),
            mode: resource_manager::GroupMode::RuMode as i32,
            priority: 1,
            r_u_settings: Some(resource_manager::GroupRequestUnitSettings {
                r_u: Some(resource_manager::TokenBucket {
                    settings: Some(resource_manager::TokenLimitSettings {
                        fill_rate,
                        burst_limit,
                        max_tokens: 0.0,
                    }),
                    tokens: 0.0,
                }),
            }),
            ..Default::default()
        }
    }

    fn controller(fill_rate: u64) -> (GroupCostController, mpsc::Receiver<Instant>) {
        let (tx, rx) = mpsc::channel(1);
        let gc = GroupCostController::new(Arc::new(group(fill_rate, 0)), tx).unwrap();
        (gc, rx)
    }

    fn answer(
        tokens: f64,
        fill_rate: u64,
        burst_limit: i64,
        trickle_time_ms: i64,
    ) -> resource_manager::TokenBucketResponse {
        resource_manager::TokenBucketResponse {
            resource_group_name: "test".to_owned(),
            granted_r_u_tokens: vec![resource_manager::GrantedRuTokenBucket {
                r#type: resource_manager::RequestUnitType::Ru as i32,
                granted_tokens: Some(resource_manager::TokenBucket {
                    settings: Some(resource_manager::TokenLimitSettings {
                        fill_rate,
                        burst_limit,
                        max_tokens: 0.0,
                    }),
                    tokens,
                }),
                trickle_time_ms,
            }],
            ..Default::default()
        }
    }

    fn rru(rru: f64) -> RuConsumption {
        RuConsumption {
            rru,
            ..Default::default()
        }
    }

    fn requested(request: &resource_manager::TokenBucketRequest) -> f64 {
        match &request.request {
            Some(resource_manager::token_bucket_request::Request::RuItems(items)) => {
                items.request_r_u[0].value
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_group_without_request_unit_settings_is_refused() {
        let refuse = |meta: resource_manager::ResourceGroup| {
            let (tx, _rx) = mpsc::channel(1);
            GroupCostController::new(Arc::new(meta), tx)
                .unwrap_err()
                .to_string()
        };
        let mut meta = group(1, 0);
        meta.r_u_settings = None;
        assert_eq!(
            refuse(meta),
            "[PD:client:ErrClientResourceGroupConfigUnavailable]resource group config is \
             unavailable, not configured"
        );
        let mut meta = group(1, 0);
        meta.mode = resource_manager::GroupMode::RawMode as i32;
        assert_eq!(
            refuse(meta),
            "[PD:client:ErrClientResourceGroupConfigUnavailable]resource group config is \
             unavailable, not supports the resource type"
        );
    }

    // go: pd/client/resource_group/controller TestGroupControlBurstable L1
    #[tokio::test]
    async fn an_unlimited_answer_makes_the_group_burstable() {
        let (gc, _rx) = controller(1000);
        assert!(!gc.burstable.load(Ordering::Relaxed));
        gc.handle_token_response(&answer(0.0, 1000, -1, 0));
        gc.update_avg_ru_per_sec();
        assert!(gc.burstable.load(Ordering::Relaxed));
        // No tokens are taken, however much it costs.
        let (_, waited) = gc.on_request(&CONFIG, &rru(1e9), 1).await.unwrap();
        assert_eq!(waited, Duration::ZERO);
        assert_eq!(gc.usage().consumption.rru, 1e9);
    }

    // go: pd/client/resource_group/controller TestCalcAvgSkipsNonPositiveDeltaDuration L1
    #[tokio::test]
    async fn the_average_waits_for_time_to_pass() {
        let (gc, _rx) = controller(1000);
        gc.update_avg_ru_per_sec();
        assert_eq!(gc.run().avg_ru_per_sec, 0.0);
        assert_eq!(gc.run().avg_last_ru, 0.0);
        {
            let mut run = gc.run();
            run.consumption.rru = 100.0;
            run.now += S;
        }
        gc.update_avg_ru_per_sec();
        assert_eq!(gc.run().avg_ru_per_sec, 50.0);
        assert_eq!(gc.run().avg_last_ru, 100.0);
    }

    // go: pd/client/resource_group/controller TestRequestAndResponseConsumption L1
    #[tokio::test(start_paused = true)]
    async fn requests_and_responses_add_up_to_the_consumption() {
        let kv = KvCalculator::new(RequestUnitConfig::default());
        let mut expected = RuConsumption::default();
        let (gc, _rx) = controller(1000);
        for is_write in [true, false] {
            let request = kv.before_kv_request(is_write, 100, 1);
            gc.on_request(&CONFIG, &request, 1).await.unwrap();
            let response = kv.after_kv_request(is_write, 100, Duration::from_millis(100));
            gc.on_response(&CONFIG, &response, &request, 1)
                .await
                .unwrap();
            expected.add(&request);
            expected.add(&response);
        }
        assert_eq!(gc.usage().consumption, expected);
        let left = gc.limiter.available_tokens(Instant::now());
        assert!((left - (1000.0 - expected.ru())).abs() < 1e-6, "{left}");
    }

    // go: pd/client/resource_group/controller TestOnResponseWaitConsumption L1
    #[tokio::test(start_paused = true)]
    async fn only_a_large_response_of_a_throttled_group_waits() {
        let kv = KvCalculator::new(RequestUnitConfig::default());
        let (gc, _rx) = controller(1000);
        let none = RuConsumption::default();
        // 2000 RU.
        let large = kv.after_kv_request(false, 2000 * 64 * 1024, Duration::ZERO);
        assert_eq!(large.rru, 2000.0);
        let waited = gc.on_response(&CONFIG, &large, &none, 1).await.unwrap();
        assert_eq!(waited, Duration::ZERO);

        gc.handle_token_response(&answer(0.0, 1000, 1000, 5000));
        let small = kv.after_kv_request(false, 64 * 1024, Duration::ZERO);
        let waited = gc.on_response(&CONFIG, &small, &none, 1).await.unwrap();
        assert_eq!(waited, Duration::ZERO);
        // The debt of 1001 RU and the 2000 RU, at 1000 RU a second.
        let start = Instant::now();
        let waited = gc.on_response(&CONFIG, &large, &none, 1).await.unwrap();
        assert!((waited.as_secs_f64() - 3.001).abs() < 1e-3, "{waited:?}");
        assert!(start.elapsed() >= waited);
    }

    // go: pd/client/resource_group/controller TestResourceGroupThrottledError L1
    #[tokio::test(start_paused = true)]
    async fn a_request_that_costs_too_much_is_refused_and_not_counted() {
        let kv = KvCalculator::new(RequestUnitConfig::default());
        let (gc, _rx) = controller(1000);
        let request = kv.before_kv_request(true, 10_000_000, 1);
        let start = Instant::now();
        let err = gc.on_request(&CONFIG, &request, 1).await.unwrap_err();
        assert!(
            matches!(err, Error::ResourceGroupThrottled { .. }),
            "{err:?}"
        );
        // It tried for a second (20 times 50 ms).
        assert!(start.elapsed() >= S && start.elapsed() < S * 2);
        assert_eq!(gc.usage().consumption.wru, 0.0);
        assert_eq!(gc.limiter.available_tokens(Instant::now()), 1000.0);
    }

    // go: pd/client/resource_group/controller TestAcquireTokensSignalAwareWait L1
    // go: pd/client/resource_group/controller TestAcquireTokensFallbackToTimer L1
    #[tokio::test(start_paused = true)]
    async fn new_tokens_wake_a_waiting_request() {
        let config = WaitConfig {
            retry_interval: S * 5,
            retry_times: 3,
            ..CONFIG
        };
        let (gc, mut low) = controller(1000);
        let request = rru(5000.0);
        let start = Instant::now();
        let tokens = async {
            assert!(low.recv().await.is_some());
            tokio::time::sleep(S).await;
            gc.handle_token_response(&answer(100_000.0, 100_000, 0, 0));
        };
        let (result, ()) = tokio::join!(gc.on_request(&config, &request, 1), tokens);
        let (_, waited) = result.unwrap();
        assert!(waited >= S && waited < S * 2, "{waited:?}");
        assert!(start.elapsed() < S * 2);

        // Without them, it gives up after its retries.
        let (gc, _low) = controller(1000);
        let start = Instant::now();
        assert!(gc.on_request(&config, &request, 1).await.is_err());
        assert!(start.elapsed() >= S * 15);
    }

    // go: pd/client/resource_group/controller TestAcquireTokensCancelKeepsLastMonotonic L2 (the clock: see the limiter's test)
    #[tokio::test(start_paused = true)]
    async fn a_dropped_request_gives_back_tokens_and_consumption() {
        let (gc, _rx) = controller(1000);
        gc.handle_token_response(&answer(0.0, 1000, 0, 5000));
        let request = rru(10_000.0);
        let request = gc.on_request(&CONFIG, &request, 1);
        assert!(tokio::time::timeout(S, request).await.is_err());
        assert_eq!(gc.usage().consumption, RuConsumption::default());
        let left = gc.limiter.available_tokens(Instant::now());
        assert!((left - 2000.0).abs() < 5.0, "{left}");
    }

    #[tokio::test]
    async fn the_penalty_is_what_other_stores_did_since_the_last_request() {
        let (gc, _rx) = controller(1_000_000);
        let penalty = |cost: f64, store: u64| {
            let gc = &gc;
            async move {
                let request = rru(cost);
                let (penalty, _) = gc.on_request(&CONFIG, &request, store).await.unwrap();
                gc.on_response(&CONFIG, &rru(1.0), &request, store)
                    .await
                    .unwrap();
                penalty.rru
            }
        };
        assert_eq!(penalty(10.0, 1).await, 0.0);
        // The first request to a store has none.
        assert_eq!(penalty(20.0, 2).await, 0.0);
        assert_eq!(penalty(30.0, 2).await, 0.0);
        assert_eq!(penalty(5.0, 1).await, 21.0 + 31.0);
        assert_eq!(penalty(5.0, 1).await, 0.0);
        assert_eq!(penalty(5.0, 2).await, 6.0 + 6.0);
    }

    #[tokio::test(start_paused = true)]
    async fn tokens_are_asked_for_at_first_when_low_and_every_period() {
        let (gc, _rx) = controller(1000);
        let tick = |gc: &GroupCostController| {
            gc.update_run_state();
            gc.update_avg_ru_per_sec();
            gc.collect_request(Select::PeriodicReport)
        };
        // A new group reports itself, but is not low.
        assert!(gc.collect_request(Select::LowTokens).is_none());
        let first = tick(&gc).expect("the first request");
        assert_eq!(first.resource_group_name, "test");
        assert_eq!(requested(&first), 0.0);
        // No answer: it asks again.
        assert!(tick(&gc).is_some());
        gc.handle_token_response(&answer(0.0, 1000, 0, 0));
        assert!(tick(&gc).is_none());

        // 2000 RU in a second. The average is 1000 RU/s, so 1.1 times 5000 RU are needed; there
        // is a debt of 1000 RU, less the 1000 RU that came in.
        gc.on_response(&CONFIG, &rru(2000.0), &RuConsumption::default(), 1)
            .await
            .unwrap();
        tokio::time::advance(S).await;
        gc.update_run_state();
        gc.update_avg_ru_per_sec();
        let request = gc.collect_request(Select::PeriodicReport);
        assert!(request.is_none(), "not low, and the period is not over");
        tokio::time::advance(S * 4).await;
        let request = tick(&gc).expect("a period and 2000 RU later");
        let used = request.consumption_since_last_request.unwrap();
        assert_eq!(used.r_r_u, 2000.0);
        gc.handle_token_response(&answer(0.0, 1000, 0, 0));

        // Little consumption is reported only every fourth period.
        gc.on_response(&CONFIG, &rru(1.0), &RuConsumption::default(), 1)
            .await
            .unwrap();
        tokio::time::advance(S * 10).await;
        assert!(tick(&gc).is_none());
        tokio::time::advance(S * 10).await;
        let request = tick(&gc).expect("four periods later");
        let used = request.consumption_since_last_request.unwrap();
        assert_eq!(used.r_r_u, 1.0);
    }

    #[tokio::test(start_paused = true)]
    async fn trickled_tokens_set_the_rate_and_ask_again_before_the_end() {
        let (gc, mut low) = controller(0);
        gc.update_run_state();
        // 5000 RU over 5 s, on top of a fill rate of 100.
        gc.handle_token_response(&answer(5000.0, 100, 0, 5000));
        let now = Instant::now();
        assert!((gc.limiter.available_tokens(now + S) - 1100.0).abs() < 1e-6);
        while low.try_recv().is_ok() {}

        tokio::time::advance(S * 3).await;
        gc.limiter.remove_tokens(Instant::now(), 3300.0);
        assert!(low.try_recv().is_err());
        tokio::time::advance(S).await;
        gc.limiter.remove_tokens(Instant::now(), 1100.0);
        assert!(low.try_recv().is_ok(), "low after 3.75 s");

        // The 1100 RU of the last second are not lost.
        gc.update_run_state();
        gc.handle_token_response(&answer(1000.0, 100, 0, 0));
        assert!((gc.limiter.available_tokens(Instant::now()) - 2100.0).abs() < 1e-6);
    }

    #[tokio::test(start_paused = true)]
    async fn a_low_group_goes_on_with_its_fill_rate_without_pd() {
        let (gc, _rx) = controller(1000);
        gc.apply_degraded_mode();
        assert!(!gc.run().in_degraded_mode, "not low");
        gc.limiter.remove_tokens(Instant::now(), 1000.0);
        gc.apply_degraded_mode();
        assert!(gc.run().in_degraded_mode);
        assert_eq!(gc.limiter.burst(), 1000);
        let left = gc.limiter.available_tokens(Instant::now() + S * 10);
        assert_eq!(left, 1000.0, "at most one second of tokens");
        gc.handle_token_response(&answer(10.0, 1000, 0, 0));
        assert!(!gc.run().in_degraded_mode);
    }

    #[tokio::test]
    async fn a_group_is_unused_after_two_idle_cleanups() {
        let (gc, _rx) = controller(1000);
        gc.on_request(&CONFIG, &rru(1.0), 1).await.unwrap();
        assert!(!gc.is_unused(true), "consumed since the last update");
        gc.update_run_state();
        assert!(!gc.is_unused(false));
        assert!(gc.is_unused(false));
        gc.on_request(&CONFIG, &rru(1.0), 1).await.unwrap();
        assert!(!gc.is_unused(false));
        gc.update_run_state();
        assert!(gc.is_unused(true));
    }
}
