// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! The coprocessor RPC of [`CopSender`](crate::CopSender).
//!
//! The request and response payloads are opaque bytes: callers encode a `tipb.DAGRequest` (or
//! any other coprocessor request type) themselves. Splitting a request into region tasks,
//! paging, scheduling and response handling are the caller's: tidb-rs ports TiDB's
//! `store/copr` for that (block D07.2) and sends each task through
//! [`CopSender::send`](crate::CopSender::send). The earlier `Transaction::coprocessor`
//! (this client's own task splitting and retries) is retired.

use std::time::Duration;

use async_trait::async_trait;
use tonic::transport::Channel;
use tonic::IntoRequest;

use crate::proto::coprocessor;
use crate::proto::kvrpcpb;
use crate::proto::metapb;
use crate::proto::tikvpb::tikv_client::TikvClient;
use crate::region::RegionWithLeader;
use crate::store::BatchCmd;
use crate::store::BatchRespCmd;
use crate::store::EncodedBatchCmd;
use crate::store::Request;
use crate::Error;
use crate::Result;

/// `coprocessor.Request.tp` for a `tipb.DAGRequest`.
pub const REQ_TYPE_DAG: i64 = 103;
/// `coprocessor.Request.tp` for a `tipb.AnalyzeReq`.
pub const REQ_TYPE_ANALYZE: i64 = 104;
/// `coprocessor.Request.tp` for a `tipb.ChecksumRequest`.
pub const REQ_TYPE_CHECKSUM: i64 = 105;

/// Default per-RPC timeout of a coprocessor request (TiDB's `copr-req-timeout`).
pub const DEFAULT_COPROCESSOR_TIMEOUT: Duration = Duration::from_secs(60);

// go: client-go tikvrpc.Request.Cop L3
/// The RPC wrapper: carries the coprocessor-specific timeout.
#[derive(Clone)]
pub(crate) struct CoprocessorRpc {
    pub(crate) inner: coprocessor::Request,
    pub(crate) timeout: Duration,
}

#[async_trait]
impl Request for CoprocessorRpc {
    async fn dispatch(
        &self,
        client: &TikvClient<Channel>,
        _timeout: Duration,
    ) -> Result<Box<dyn std::any::Any>> {
        // TiKV gives up at the RPC timeout too (client-go `SendReqCtx`,
        // internal/locate/region_request.go:1393-1397), unless the request has a deadline.
        let mut inner = self.inner.clone();
        let timeout = crate::store::with_deadline(&mut inner.context, self.timeout);
        let mut req = inner.into_request();
        req.set_timeout(timeout);
        let start = std::time::Instant::now();
        let result = client.clone().coprocessor(req).await;
        let wall_ns = result.as_ref().map_or(0, |r| {
            crate::store::exec_details_wall_time_ns(r.get_ref().exec_details_v2.as_deref())
        });
        crate::metrics::rpc(
            crate::metrics::CmdType::Cop,
            self.inner.context.as_ref(),
            crate::store::context_store_id(self.inner.context.as_ref()),
            start.elapsed(),
            wall_ns,
        );
        crate::metrics::stale_read_traffic(
            self.inner.context.as_ref(),
            || prost::Message::encoded_len(&self.inner),
            || {
                result
                    .as_ref()
                    .ok()
                    .map(|r| prost::Message::encoded_len(r.get_ref()))
            },
        );
        result
            .map(|r| Box::new(r.into_inner()) as Box<dyn std::any::Any>)
            .map_err(Error::from)
    }

    fn label(&self) -> &'static str {
        "coprocessor"
    }

    fn as_any(&self) -> &dyn std::any::Any {
        &self.inner
    }

    fn is_read_req(&self) -> bool {
        true
    }

    fn set_target(&mut self, region: &RegionWithLeader, peer: &metapb::Peer, replica_read: bool) {
        let is_read_req = self.is_read_req();
        crate::store::apply_target_to_context(
            &mut self.inner.context,
            region,
            peer,
            replica_read,
            is_read_req,
        );
    }

    fn has_replica_read(&self) -> bool {
        self.inner.context.as_ref().is_some_and(|c| c.replica_read)
    }

    fn clear_replica_read(&mut self) {
        if let Some(ctx) = self.inner.context.as_mut() {
            ctx.replica_read = false;
        }
    }

    fn set_stale_read(&mut self, stale_read: bool) {
        self.inner
            .context
            .get_or_insert_with(kvrpcpb::Context::default)
            .stale_read = stale_read;
    }

    fn set_api_version(&mut self, api_version: kvrpcpb::ApiVersion) {
        let ctx = self
            .inner
            .context
            .get_or_insert(kvrpcpb::Context::default());
        ctx.api_version = api_version.into();
    }

    fn patch_request_source(
        &mut self,
        state: &mut crate::store::RequestSourceState,
        is_leader: bool,
    ) {
        crate::store::patch_request_source(&mut self.inner.context, state, is_leader);
    }

    fn set_is_retry_request(&mut self, is_retry_request: bool) {
        let ctx = self
            .inner
            .context
            .get_or_insert(kvrpcpb::Context::default());
        ctx.is_retry_request = is_retry_request;
    }

    fn set_source_stmt(&mut self, connection_id: u64, session_alias: &str) {
        let ctx = self
            .inner
            .context
            .get_or_insert_with(kvrpcpb::Context::default);
        let src = ctx
            .source_stmt
            .get_or_insert_with(kvrpcpb::SourceStmt::default);
        src.connection_id = connection_id;
        src.session_alias = session_alias.to_owned();
    }

    fn kvrpc_context(&self) -> Option<&kvrpcpb::Context> {
        self.inner.context.as_ref()
    }

    fn set_resource_group_penalty(&mut self, penalty: crate::proto::resource_manager::Consumption) {
        self.inner
            .context
            .get_or_insert_with(Default::default)
            .resource_control_context
            .get_or_insert_with(Default::default)
            .penalty = Some(penalty);
    }

    fn set_override_priority_if_unset(&mut self, priority: u64) {
        if priority == 0 {
            return;
        }
        let rc = self
            .inner
            .context
            .get_or_insert_with(kvrpcpb::Context::default)
            .resource_control_context
            .get_or_insert_with(kvrpcpb::ResourceControlContext::default);
        if rc.override_priority == 0 {
            rc.override_priority = priority;
        }
    }

    fn set_lock_hints(&mut self, resolved: Vec<u64>, committed: Vec<u64>) {
        let ctx = self
            .inner
            .context
            .get_or_insert(kvrpcpb::Context::default());
        ctx.resolved_locks = resolved;
        ctx.committed_locks = committed;
    }

    /// client-go sends coprocessor requests in batches too (`CmdCop`,
    /// tikvrpc/tikvrpc.go:679-680).
    fn batch_cmd(&self, _timeout: Duration) -> Option<(BatchCmd, Duration)> {
        let mut inner = self.inner.clone();
        let timeout = crate::store::with_deadline(&mut inner.context, self.timeout);
        Some((BatchCmd::Coprocessor(inner), timeout))
    }

    /// The bytes of [`Request::batch_cmd`]'s command without copying the request: client-go
    /// encodes the request it was given (`ToBatchCommandsRequest` wraps the same
    /// `coprocessor.Request`), with the deadline set on it.
    fn encoded_batch_cmd(&self, _timeout: Duration) -> Option<(EncodedBatchCmd, Duration)> {
        let mut ctx = self.inner.context.clone();
        let timeout = crate::store::with_deadline(&mut ctx, self.timeout);
        let ctx = ctx.expect("with_deadline sets the context");
        Some((EncodedBatchCmd::coprocessor(&self.inner, &ctx), timeout))
    }

    fn batch_response(
        &self,
        result: std::result::Result<BatchRespCmd, tonic::Status>,
        elapsed: Duration,
    ) -> Result<Box<dyn std::any::Any>> {
        let result = result.and_then(|cmd| match cmd {
            BatchRespCmd::Coprocessor(resp) => Ok(resp),
            _ => Err(tonic::Status::internal("mismatched batch response")),
        });
        let wall_ns = result.as_ref().map_or(0, |r| {
            crate::store::exec_details_wall_time_ns(r.exec_details_v2.as_deref())
        });
        crate::metrics::rpc(
            crate::metrics::CmdType::Cop,
            self.inner.context.as_ref(),
            crate::store::context_store_id(self.inner.context.as_ref()),
            elapsed,
            wall_ns,
        );
        crate::metrics::stale_read_traffic(
            self.inner.context.as_ref(),
            || prost::Message::encoded_len(&self.inner),
            || result.as_ref().ok().map(prost::Message::encoded_len),
        );
        result
            .map(|r| Box::new(r) as Box<dyn std::any::Any>)
            .map_err(Error::from)
    }
}
