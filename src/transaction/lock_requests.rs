// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! The requests that resolving a lock takes, sent through [`RegionRequestSender`] as client-go's
//! `LockResolver` sends them (`txnkv/txnlock/lock_resolver.go`). What to do about a lock is
//! decided in `lock.rs`.

use std::any::Any;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use futures::future::join_all;
use futures::future::try_join_all;
use log::error;
use log::info;

use crate::backoff::Backoff;
use crate::metrics;
use crate::metrics::BackoffType;
use crate::metrics::LockAction as LockMetric;
use crate::pd::PdClient;
use crate::proto::errorpb;
use crate::proto::kvrpcpb;
use crate::region::RegionVerId;
use crate::region::RegionWithLeader;
use crate::request::region_request::RegionRequestOptions;
use crate::request::region_request::RegionRequestSender;
use crate::request::region_request::RequestState;
use crate::request::Keyspace;
use crate::request::Merge;
use crate::request::ReplicaReadType;
use crate::request::ResponseWithShard;
use crate::store::HasKeyErrors;
use crate::store::HasRegionError;
use crate::store::Request;
use crate::store::READ_TIMEOUT_SHORT;
use crate::transaction::lock::GoLockDisplay;
use crate::transaction::lock::ResolveLockErrorDisplay;
use crate::transaction::lock::RESOLVE_LOCK_LITE_THRESHOLD;
use crate::transaction::requests::new_check_secondary_locks_request;
use crate::transaction::requests::new_pessimistic_rollback_request;
use crate::transaction::requests::new_resolve_lock_request;
use crate::transaction::requests::CollectSecondaryLocks;
use crate::transaction::requests::SecondaryLocksStatus;
use crate::Error;
use crate::Result;

/// client-go `client.MaxWriteExecutionTime`: TiKV gives up on these requests after it.
pub(super) const MAX_WRITE_EXECUTION_TIME: Duration = Duration::from_secs(20);

/// Keys of one region.
type RegionKeys = (RegionWithLeader, Vec<Vec<u8>>);

/// Why a request to a region has no response.
enum SendError {
    /// The sender gave this region error back: locate the keys again.
    Region(Box<errorpb::Error>),
    Other(Error),
}

impl From<Error> for SendError {
    fn from(e: Error) -> Self {
        SendError::Other(e)
    }
}

impl SendError {
    /// Waits before the keys are located again. Unlike a read, client-go's `LockResolver` waits
    /// also when TiKV said what the regions are now.
    async fn wait(self, bo: &mut Backoff) -> Result<()> {
        match self {
            SendError::Region(e) => {
                bo.backoff(BackoffType::RegionMiss, Error::RegionError(e))
                    .await
            }
            SendError::Other(e) => Err(e),
        }
    }
}

/// Sends the requests of one lock resolution. Each method retries within the budget it is given.
pub(super) struct LockRequests<PdC: PdClient> {
    pub(super) pd_client: Arc<PdC>,
    pub(super) keyspace: Keyspace,
    pub(super) rpc_target_observer: Option<crate::RpcTargetObserver>,
    pub(super) rpc_trace_observer: Option<crate::RpcTraceObserver>,
    pub(super) source_stmt: Option<crate::SourceStmtInfo>,
}

impl<PdC: PdClient> LockRequests<PdC> {
    /// For work that goes on after the statement: client-go's `asyncBo` has its own context, so
    /// nothing of the statement is told about these requests.
    pub(super) fn in_background(pd_client: Arc<PdC>, keyspace: Keyspace) -> Self {
        LockRequests {
            pd_client,
            keyspace,
            rpc_target_observer: None,
            rpc_trace_observer: None,
            source_stmt: None,
        }
    }

    // go: client-go tikv.KVStore.SendReq L2
    async fn send<Resp: HasRegionError + Any + Send>(
        &self,
        bo: &mut Backoff,
        request: &mut dyn Request,
        state: &mut RequestState,
        region: RegionWithLeader,
    ) -> std::result::Result<Box<Resp>, SendError> {
        request.set_api_version(self.keyspace.api_version());
        if let Some(info) = &self.source_stmt {
            request.set_source_stmt(info.connection_id, &info.session_alias);
        }
        request.set_max_execution_duration(MAX_WRITE_EXECUTION_TIME);
        let options = RegionRequestOptions {
            match_labels: &[],
            timeout: READ_TIMEOUT_SHORT,
            lock_hints: None,
            rpc_target_observer: self.rpc_target_observer.as_ref(),
            rpc_trace_observer: self.rpc_trace_observer.as_ref(),
            runtime_stats: None,
        };
        let sent = RegionRequestSender::send::<Resp>(
            &self.pd_client,
            bo,
            request,
            state,
            &region.ver_id(),
            Some(region),
            options,
        )
        .await?;
        let Some(mut response) = sent.response else {
            return Err(SendError::Region(Box::new(errorpb::Error {
                epoch_not_match: Some(Default::default()),
                ..Default::default()
            })));
        };
        match response.region_error() {
            Some(e) => Err(SendError::Region(Box::new(e))),
            None => Ok(response),
        }
    }

    // go: client-go locate.RegionCache.GroupKeysByRegion L2
    async fn group_by_region(
        &self,
        bo: &mut Backoff,
        mut keys: Vec<Vec<u8>>,
    ) -> Result<Vec<RegionKeys>> {
        keys.sort_unstable();
        keys.dedup();
        let mut groups: Vec<RegionKeys> = Vec::new();
        for key in keys {
            match groups.last_mut() {
                Some((region, group)) if region.contains_bytes(&key) => group.push(key),
                _ => {
                    let region = self.pd_client.locate_key((&key).into(), bo).await?;
                    groups.push((region, vec![key]));
                }
            }
        }
        Ok(groups)
    }

    // go: client-go txnlock.LockResolver.getTxnStatus L2
    /// `CheckTxnStatus`. The response may hold a key error.
    pub(super) async fn check_txn_status(
        &self,
        bo: &mut Backoff,
        mut request: kvrpcpb::CheckTxnStatusRequest,
    ) -> Result<kvrpcpb::CheckTxnStatusResponse> {
        // The same request is sent again and again.
        let mut state = leader_request();
        loop {
            let primary = (&request.primary_key).into();
            let region = self.pd_client.locate_key(primary, bo).await?;
            match self.send(bo, &mut request, &mut state, region).await {
                Ok(response) => return Ok(*response),
                Err(e) => e.wait(bo).await?,
            }
        }
    }

    // go: client-go txnlock.LockResolver.checkAllSecondaries L2
    /// What the `secondaries` of an async-commit transaction say about it.
    pub(super) async fn check_all_secondaries(
        &self,
        bo: &mut Backoff,
        txn_id: u64,
        secondaries: Vec<Vec<u8>>,
    ) -> Result<SecondaryLocksStatus> {
        let regions = self.group_by_region(bo, secondaries).await?;
        let checks = regions.into_iter().map(|region_keys| {
            let mut bo = bo.fork();
            async move { self.check_secondaries(&mut bo, txn_id, region_keys).await }
        });
        let responses = try_join_all(checks).await?;
        CollectSecondaryLocks {
            start_version: txn_id,
        }
        .merge(responses.into_iter().flatten().map(Ok).collect())
    }

    // go: client-go txnlock.LockResolver.checkSecondaries L2
    /// The keys of one region; they are of several if it has been split meanwhile.
    async fn check_secondaries(
        &self,
        bo: &mut Backoff,
        txn_id: u64,
        region_keys: RegionKeys,
    ) -> Result<Vec<ResponseWithShard<kvrpcpb::CheckSecondaryLocksResponse, Vec<Vec<u8>>>>> {
        let mut to_check = vec![region_keys];
        let mut responses = Vec::new();
        while let Some((region, keys)) = to_check.pop() {
            metrics::lock_resolver(LockMetric::QueryCheckSecondaryLocks);
            let mut request = new_check_secondary_locks_request(keys, txn_id);
            let sent = self
                .send::<kvrpcpb::CheckSecondaryLocksResponse>(
                    bo,
                    &mut request,
                    &mut leader_request(),
                    region,
                )
                .await;
            match sent {
                Ok(mut response) => {
                    if let Some(errors) = response.key_errors() {
                        return Err(Error::MultipleKeyErrors(errors));
                    }
                    responses.push(ResponseWithShard(*response, request.keys));
                }
                Err(e) => {
                    e.wait(bo).await?;
                    to_check.extend(self.group_by_region(bo, request.keys).await?);
                }
            }
        }
        Ok(responses)
    }

    // go: client-go txnlock.LockResolver.resolveLock L2
    /// Commits (`commit_version` > 0) or rolls back `lock`, and unless it is `lite` or its
    /// transaction is small, all locks of the transaction in that region. `clean_regions`: where
    /// that is done already.
    pub(super) async fn resolve_lock(
        &self,
        bo: &mut Backoff,
        lock: &kvrpcpb::LockInfo,
        commit_version: u64,
        lite: bool,
        clean_regions: &mut HashSet<RegionVerId>,
    ) -> Result<()> {
        metrics::lock_resolver(LockMetric::QueryResolveLocks);
        let lite = lite || lock.txn_size < RESOLVE_LOCK_LITE_THRESHOLD;
        if lite && lock.key == lock.primary_lock {
            // CheckTxnStatus has resolved it.
            return Ok(());
        }
        loop {
            let key = (&lock.key).into();
            let region = self.pd_client.locate_key(key, bo).await?;
            let ver_id = region.ver_id();
            if clean_regions.contains(&ver_id) {
                return Ok(());
            }
            let mut request =
                new_resolve_lock_request(lock.lock_version, commit_version, lock.is_txn_file);
            if lite {
                metrics::lock_resolver(LockMetric::ResolveLockLite);
                request.keys = vec![lock.key.clone()];
            }
            let sent = async {
                let mut response = self
                    .send::<kvrpcpb::ResolveLockResponse>(
                        bo,
                        &mut request,
                        &mut leader_request(),
                        region,
                    )
                    .await?;
                match response.error.take() {
                    Some(e) => {
                        log_resolve_error(&e, lock);
                        Err(SendError::Other(Error::KeyError(Box::new(e))))
                    }
                    None => Ok(()),
                }
            };
            // go: client-go client.reqCollapse.tryCollapseRequest L3
            let result = match self.pd_client.lock_resolver_state() {
                Some(state) if !lite => {
                    state
                        .collapse_resolve(ver_id.id, lock.lock_version, sent)
                        .await
                }
                _ => sent.await,
            };
            match result {
                Ok(()) => {
                    if !lite {
                        clean_regions.insert(ver_id);
                    }
                    return Ok(());
                }
                Err(e) => e.wait(bo).await?,
            }
        }
    }

    // go: client-go txnlock.LockResolver.resolveAsyncResolveData L2
    /// Commits or rolls back all `keys` of the async-commit transaction of `lock`, in all regions
    /// at once. A region that fails does not stop the others.
    pub(super) async fn resolve_async_commit(
        &self,
        bo: &mut Backoff,
        lock: &kvrpcpb::LockInfo,
        commit_version: u64,
        keys: Vec<Vec<u8>>,
    ) -> Result<()> {
        let regions = self.group_by_region(bo, keys).await?;
        let resolves = regions.into_iter().map(|region_keys| {
            let mut bo = bo.fork();
            async move {
                self.resolve_region_locks(&mut bo, lock, commit_version, region_keys)
                    .await
            }
        });
        // client-go joins the texts of all errors.
        join_all(resolves).await.into_iter().collect()
    }

    // go: client-go txnlock.LockResolver.resolveRegionLocks L2
    async fn resolve_region_locks(
        &self,
        bo: &mut Backoff,
        lock: &kvrpcpb::LockInfo,
        commit_version: u64,
        region_keys: RegionKeys,
    ) -> Result<()> {
        let mut to_resolve = vec![region_keys];
        while let Some((region, keys)) = to_resolve.pop() {
            let region_id = region.id();
            let mut request =
                new_resolve_lock_request(lock.lock_version, commit_version, lock.is_txn_file);
            request.keys = keys;
            let sent = self
                .send::<kvrpcpb::ResolveLockResponse>(
                    bo,
                    &mut request,
                    &mut leader_request(),
                    region,
                )
                .await;
            match sent {
                Ok(response) => {
                    // Only logged: the transaction is decided, whoever meets the lock can
                    // resolve it.
                    if let Some(e) = &response.error {
                        log_resolve_error(e, lock);
                    }
                }
                Err(e) => {
                    e.wait(bo).await?;
                    info!(
                        lock:% = GoLockDisplay(lock),
                        region = region_id;
                        "resolveRegionLocks region error, regrouping"
                    );
                    to_resolve.extend(self.group_by_region(bo, request.keys).await?);
                }
            }
        }
        Ok(())
    }

    // go: client-go txnlock.LockResolver.resolvePessimisticLock L2
    /// Rolls back one pessimistic lock, leaving the rest of its transaction alone.
    pub(super) async fn pessimistic_rollback(
        &self,
        bo: &mut Backoff,
        lock: &kvrpcpb::LockInfo,
    ) -> Result<()> {
        metrics::lock_resolver(LockMetric::QueryResolveLocks);
        if lock.key == lock.primary_lock {
            // The lock is its transaction's primary: the CheckTxnStatus just sent to this very
            // key, with `resolving_pessimistic_lock` set, has already unlocked it if it had
            // expired. If TiKV reported a different primary instead, the lock at this key has
            // been re-acquired by the transaction and is legitimate.
            return Ok(());
        }
        let for_update_ts = match lock.lock_for_update_ts {
            0 => u64::MAX,
            ts => ts,
        };
        loop {
            let key = (&lock.key).into();
            let region = self.pd_client.locate_key(key, bo).await?;
            let mut request = new_pessimistic_rollback_request(
                vec![lock.key.clone()],
                lock.lock_version,
                for_update_ts,
            );
            let sent = self
                .send::<kvrpcpb::PessimisticRollbackResponse>(
                    bo,
                    &mut request,
                    &mut leader_request(),
                    region,
                )
                .await;
            match sent {
                Ok(mut response) => {
                    return match response.key_errors() {
                        Some(errors) => Err(Error::MultipleKeyErrors(errors)),
                        None => Ok(()),
                    }
                }
                Err(e) => e.wait(bo).await?,
            }
        }
    }
}

fn leader_request() -> RequestState {
    RequestState::new(ReplicaReadType::Leader, false)
}

fn log_resolve_error(key_err: &kvrpcpb::KeyError, lock: &kvrpcpb::LockInfo) {
    error!(
        error:% = ResolveLockErrorDisplay { key_err, lock };
        "resolveLock error"
    );
}

#[cfg(test)]
mod tests;
