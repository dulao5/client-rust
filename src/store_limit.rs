// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;

use arc_swap::ArcSwap;

use crate::common::Error;
use crate::Result;

/// Per-client per-store in-flight request limiter (`client-go` `kv.StoreLimit` /
/// `RegionRequestSender.getStoreToken`).
///
/// Default limit is `0` (unlimited). When `limit <= 0`, [`Self::acquire_if_enabled`] returns
/// `Ok(None)` after a single relaxed atomic load, with zero locks, allocations, or per-store map
/// lookups.
///
/// Unlike `client-go`'s non-atomic check-then-add (`internal/locate/region_request.go:1577-1597`),
/// token acquisition uses an atomic CAS loop (`fetch_update`) paired with an RAII
/// [`StoreTokenGuard`] that decrements unconditionally on drop: concurrency strictly never exceeds
/// `limit`, requests that started while `limit <= 0` hold no guard and never decrement after the
/// limit is raised, and dynamic limit changes (`0 -> N`, `N -> M`, `N -> 0`) or task cancellations
/// never leak or underflow slots.
#[doc(hidden)]
#[derive(Debug)]
pub struct StoreLimiter {
    limit: AtomicI64,
    stores: ArcSwap<HashMap<u64, Arc<AtomicI64>>>,
    write_mu: Mutex<()>,
}

/// RAII token for one in-flight RPC against a specific TiKV store.
///
/// Dropping this guard releases the store slot whether the RPC succeeded, failed, or was cancelled.
#[derive(Debug)]
pub(crate) struct StoreTokenGuard {
    counter: Arc<AtomicI64>,
}

impl Drop for StoreTokenGuard {
    // go: client-go locate.RegionRequestSender.releaseStoreToken L2
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
    }
}

impl StoreLimiter {
    pub(crate) fn new(limit: i64) -> Self {
        Self {
            limit: AtomicI64::new(limit),
            stores: ArcSwap::from_pointee(HashMap::new()),
            write_mu: Mutex::new(()),
        }
    }

    // go: client-go kv.StoreLimit.Load L1
    #[inline]
    pub(crate) fn limit(&self) -> i64 {
        self.limit.load(Ordering::Relaxed)
    }

    // go: client-go kv.StoreLimit.Store L1
    pub(crate) fn set_limit(&self, limit: i64) {
        self.limit.store(limit, Ordering::Release);
    }

    // go: client-go locate.RegionRequestSender.getStoreToken L2
    /// Acquire one in-flight slot for `store_id` when `limit > 0`, returning `Ok(None)` when the
    /// limit is disabled (`<= 0`). Fails fast with [`Error::TokenLimit`] (without waiting or
    /// retrying) once `store_id` has `limit` requests in flight.
    #[inline]
    pub(crate) fn acquire_if_enabled(
        &self,
        store_id: u64,
        addr: &str,
    ) -> Result<Option<StoreTokenGuard>> {
        let limit = self.limit.load(Ordering::Relaxed);
        if limit <= 0 {
            return Ok(None);
        }
        self.acquire_slow(store_id, addr, limit).map(Some)
    }

    #[cold]
    #[inline(never)]
    fn acquire_slow(&self, store_id: u64, addr: &str, limit: i64) -> Result<StoreTokenGuard> {
        let counter = self.store_counter(store_id);
        match counter.fetch_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
            (cur < limit).then_some(cur + 1)
        }) {
            Ok(_) => Ok(StoreTokenGuard { counter }),
            Err(_) => {
                crate::metrics::store_limit_token_error(addr, store_id);
                Err(Error::TokenLimit { store_id })
            }
        }
    }

    fn store_counter(&self, store_id: u64) -> Arc<AtomicI64> {
        if let Some(counter) = self.stores.load().get(&store_id) {
            return Arc::clone(counter);
        }
        let _guard = self.write_mu.lock().unwrap_or_else(|e| e.into_inner());
        let current = self.stores.load();
        if let Some(counter) = current.get(&store_id) {
            return Arc::clone(counter);
        }
        let counter = Arc::new(AtomicI64::new(0));
        let mut next = (**current).clone();
        next.insert(store_id, Arc::clone(&counter));
        self.stores.store(Arc::new(next));
        counter
    }

    #[cfg(test)]
    pub(crate) fn inflight(&self, store_id: u64) -> i64 {
        self.stores
            .load()
            .get(&store_id)
            .map_or(0, |c| c.load(Ordering::Acquire))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::Barrier;

    use super::*;

    #[test]
    fn disabled_by_default_holds_no_tokens_and_never_underflows_after_enable() {
        let limiter = StoreLimiter::new(0);
        assert_eq!(limiter.limit(), 0);

        let g1 = limiter.acquire_if_enabled(1, "127.0.0.1:20160").unwrap();
        let g2 = limiter.acquire_if_enabled(1, "127.0.0.1:20160").unwrap();
        assert!(g1.is_none());
        assert!(g2.is_none());
        assert_eq!(limiter.inflight(1), 0);

        // Raise limit while g1/g2 are still "in flight".
        limiter.set_limit(2);
        let a = limiter
            .acquire_if_enabled(1, "127.0.0.1:20160")
            .unwrap()
            .expect("guard");
        let b = limiter
            .acquire_if_enabled(1, "127.0.0.1:20160")
            .unwrap()
            .expect("guard");
        assert_eq!(limiter.inflight(1), 2);

        // Dropping pre-limit requests must NOT decrement the counter.
        drop(g1);
        drop(g2);
        assert_eq!(limiter.inflight(1), 2);
        assert!(matches!(
            limiter.acquire_if_enabled(1, "127.0.0.1:20160"),
            Err(Error::TokenLimit { store_id: 1 })
        ));

        drop(a);
        drop(b);
        assert_eq!(limiter.inflight(1), 0);
    }

    #[test]
    fn dynamic_resize_up_down_and_disable_never_leaks_or_blocks() {
        let limiter = StoreLimiter::new(2);
        let g1 = limiter
            .acquire_if_enabled(7, "10.0.0.7:20160")
            .unwrap()
            .unwrap();
        let g2 = limiter
            .acquire_if_enabled(7, "10.0.0.7:20160")
            .unwrap()
            .unwrap();
        assert!(matches!(
            limiter.acquire_if_enabled(7, "10.0.0.7:20160"),
            Err(Error::TokenLimit { store_id: 7 })
        ));
        // Store 8 has an independent quota.
        let other = limiter
            .acquire_if_enabled(8, "10.0.0.8:20160")
            .unwrap()
            .unwrap();
        assert_eq!(limiter.inflight(8), 1);

        // Increase 2 -> 4: two more slots open immediately.
        limiter.set_limit(4);
        let g3 = limiter
            .acquire_if_enabled(7, "10.0.0.7:20160")
            .unwrap()
            .unwrap();
        let g4 = limiter
            .acquire_if_enabled(7, "10.0.0.7:20160")
            .unwrap()
            .unwrap();
        assert_eq!(limiter.inflight(7), 4);
        assert!(matches!(
            limiter.acquire_if_enabled(7, "10.0.0.7:20160"),
            Err(Error::TokenLimit { store_id: 7 })
        ));

        // Decrease 4 -> 1 while 4 are in flight: in-flight requests finish cleanly, new ones fail
        // fast until inflight drops below 1.
        limiter.set_limit(1);
        assert!(matches!(
            limiter.acquire_if_enabled(7, "10.0.0.7:20160"),
            Err(Error::TokenLimit { store_id: 7 })
        ));
        drop(g4);
        drop(g3);
        drop(g2);
        assert_eq!(limiter.inflight(7), 1);
        assert!(matches!(
            limiter.acquire_if_enabled(7, "10.0.0.7:20160"),
            Err(Error::TokenLimit { store_id: 7 })
        ));

        // Disable 1 -> 0 while g1 is still in flight: new requests pass with None, g1 still
        // releases its slot on drop so re-enabling later starts cleanly at 0.
        limiter.set_limit(0);
        assert!(limiter
            .acquire_if_enabled(7, "10.0.0.7:20160")
            .unwrap()
            .is_none());
        drop(g1);
        assert_eq!(limiter.inflight(7), 0);

        limiter.set_limit(1);
        let g_after = limiter
            .acquire_if_enabled(7, "10.0.0.7:20160")
            .unwrap()
            .unwrap();
        assert_eq!(limiter.inflight(7), 1);
        drop(g_after);
        drop(other);
        assert_eq!(limiter.inflight(7), 0);
        assert_eq!(limiter.inflight(8), 0);
    }

    #[test]
    fn concurrent_cas_strictly_respects_limit() {
        let limiter = Arc::new(StoreLimiter::new(4));
        let threads = 16;
        let start = Arc::new(Barrier::new(threads));
        let after_acquire = Arc::new(Barrier::new(threads));
        let before_drop = Arc::new(Barrier::new(threads));
        let acquired = Arc::new(AtomicUsize::new(0));
        let rejected = Arc::new(AtomicUsize::new(0));
        let max_inflight = Arc::new(AtomicI64::new(0));

        let mut handles = Vec::with_capacity(threads);
        for _ in 0..threads {
            let limiter = Arc::clone(&limiter);
            let start = Arc::clone(&start);
            let after_acquire = Arc::clone(&after_acquire);
            let before_drop = Arc::clone(&before_drop);
            let acquired = Arc::clone(&acquired);
            let rejected = Arc::clone(&rejected);
            let max_inflight = Arc::clone(&max_inflight);
            handles.push(std::thread::spawn(move || {
                start.wait();
                let res = limiter.acquire_if_enabled(42, "10.0.0.42:20160");
                let cur = limiter.inflight(42);
                max_inflight.fetch_max(cur, Ordering::Relaxed);
                match &res {
                    Ok(Some(_)) => {
                        acquired.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(None) => panic!("expected Some(guard)"),
                    Err(Error::TokenLimit { store_id: 42 }) => {
                        rejected.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(other) => panic!("unexpected error: {other:?}"),
                }
                // Hold all acquired guards until every thread has attempted acquisition and checked
                // the live in-flight count.
                after_acquire.wait();
                assert_eq!(limiter.inflight(42), 4);
                before_drop.wait();
                drop(res);
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(acquired.load(Ordering::Relaxed), 4);
        assert_eq!(rejected.load(Ordering::Relaxed), threads - 4);
        assert_eq!(max_inflight.load(Ordering::Relaxed), 4);
        assert_eq!(limiter.inflight(42), 0);
    }
}
