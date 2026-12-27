// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! The `BatchCommands` transport, after client-go's batch client
//! (`internal/client/client_batch.go` and `client.go` of client-go `c3b5079`, the version TiDB
//! v8.5.8 pins).
//!
//! One [`BatchConn`] per store address (client-go `batchConn`): callers put their request on a
//! bounded channel and wait for the answer on a oneshot. One send-loop task per store collects
//! what is pending into a `BatchCommandsRequest` (client-go `batchSendLoop`) and writes it to
//! the least loaded of the store's connections (`getClientAndSend` takes turns). Each
//! connection carries one long-lived `BatchCommands` stream with its own receive-loop task
//! (`batchCommandsClient.batchRecvLoop`) that hands each response to its caller by request id
//! and recreates the stream after a failure (`recreateStreamingClient`).
//!
//! Cancellation: a caller that stops waiting (timeout, or its future dropped) drops its
//! oneshot receiver; the send loop then skips the entry (client-go `entry.canceled`) and the
//! receive loop drops its response.

use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::time::Duration;
use std::time::Instant;

use fail::fail_point;
use futures::channel::mpsc as stream_mpsc;
use log::debug;
use log::info;
use log::warn;
use prost::bytes::Buf;
use prost::bytes::Bytes;
use prost::Message;
use serde_derive::Deserialize;
use serde_derive::Serialize;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;
use tonic::codec::BufferSettings;
use tonic::codec::Codec;
use tonic::codec::DecodeBuf;
use tonic::codec::Decoder;
use tonic::codec::ProstCodec;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::Channel;
use tonic::IntoStreamingRequest;
use tonic::Status;

use crate::backoff::Backoff;
use crate::metrics::BackoffType;
use crate::proto::tikvpb::batch_commands_request;
use crate::proto::tikvpb::batch_commands_response;
use crate::proto::tikvpb::BatchCommandsResponse;

/// The command of one request in a batch.
pub type BatchCmd = batch_commands_request::request::Cmd;
/// The command of one response in a batch.
pub type BatchRespCmd = batch_commands_response::response::Cmd;

// go: client-go client.encodedBatchCmd L2
/// One request of a batch, encoded by its caller: the bytes of a
/// `BatchCommandsRequest.Request` (client-go `encodedBatchCmd`, client_batch.go:74-96). The send
/// loop copies them into the batch as they are.
pub struct EncodedBatchCmd(Vec<u8>);

impl EncodedBatchCmd {
    // go: client-go client.encodeRequestCmd L2
    /// client-go `encodeRequestCmd` (client_batch.go:106-128): encode a command once, before it
    /// is queued (pooled buffers are Go's (reason: Go's GC; Rust frees the buffer when sent)).
    pub fn encode(cmd: BatchCmd) -> Self {
        EncodedBatchCmd(batch_commands_request::Request { cmd: Some(cmd) }.encode_to_vec())
    }

    /// The bytes of [`EncodedBatchCmd::encode`] of `BatchCmd::Coprocessor(req)` with
    /// `req.context` replaced by `ctx`, without copying `req`.
    pub(crate) fn coprocessor(
        req: &crate::proto::coprocessor::Request,
        ctx: &crate::proto::kvrpcpb::Context,
    ) -> Self {
        use prost::encoding::encode_key;
        use prost::encoding::encode_varint;
        use prost::encoding::encoded_len_varint;
        use prost::encoding::key_len;
        use prost::encoding::message;
        use prost::encoding::WireType;
        // `Cmd::Coprocessor` is field 22 of `BatchCommandsRequest.Request`'s `cmd` oneof;
        // `context` is field 1 of `coprocessor.Request`, so it is encoded first.
        const CMD_TAG: u32 = 22;
        const CTX_TAG: u32 = 1;
        let old_ctx_len = req
            .context
            .as_ref()
            .map_or(0, |c| message::encoded_len(CTX_TAG, c));
        let new_ctx_len = message::encoded_len(CTX_TAG, ctx);
        let body_len = req.encoded_len() - old_ctx_len + new_ctx_len;
        let head_len = key_len(CMD_TAG) + encoded_len_varint(body_len as u64) + new_ctx_len;
        // Encode `req` so that its own context field ends where the new head ends, then write
        // the head (command key, length, new context) over it.
        let mut buf = Vec::with_capacity(head_len + body_len - new_ctx_len);
        if head_len >= old_ctx_len {
            buf.resize(head_len - old_ctx_len, 0);
            req.encode_raw(&mut buf);
        } else {
            req.encode_raw(&mut buf);
            buf.drain(..old_ctx_len - head_len);
        }
        let mut head = &mut buf[..head_len];
        encode_key(CMD_TAG, WireType::LengthDelimited, &mut head);
        encode_varint(body_len as u64, &mut head);
        message::encode(CTX_TAG, ctx, &mut head);
        debug_assert!(head.is_empty());
        EncodedBatchCmd(buf)
    }
}

/// The `BatchCommandsRequest` the send loop writes, its requests already encoded (client-go
/// marshals an `encodedBatchCmd` by copying its bytes, client_batch.go:81-89): the same bytes
/// as the `BatchCommandsRequest` of the decoded requests.
#[derive(Debug, Default)]
struct EncodedBatchCommandsRequest {
    /// `requests` (field 1).
    requests: Vec<Vec<u8>>,
    /// `request_ids` (field 2, packed).
    request_ids: Vec<u64>,
    /// `client_send_time_ns` (field 3).
    client_send_time_ns: u64,
}

impl Message for EncodedBatchCommandsRequest {
    fn encode_raw(&self, buf: &mut impl prost::bytes::BufMut) {
        // A length-delimited field is written the same way whether it holds a message or bytes.
        for r in &self.requests {
            prost::encoding::bytes::encode(1, r, buf);
        }
        prost::encoding::uint64::encode_packed(2, &self.request_ids, buf);
        if self.client_send_time_ns != 0 {
            prost::encoding::uint64::encode(3, &self.client_send_time_ns, buf);
        }
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: prost::encoding::WireType,
        buf: &mut impl prost::bytes::Buf,
        ctx: prost::encoding::DecodeContext,
    ) -> std::result::Result<(), prost::DecodeError> {
        // Only ever encoded.
        prost::encoding::skip_field(wire_type, tag, buf, ctx)
    }

    fn encoded_len(&self) -> usize {
        prost::encoding::bytes::encoded_len_repeated(1, &self.requests)
            + prost::encoding::uint64::encoded_len_packed(2, &self.request_ids)
            + if self.client_send_time_ns != 0 {
                prost::encoding::uint64::encoded_len(3, &self.client_send_time_ns)
            } else {
                0
            }
    }

    fn clear(&mut self) {
        self.requests.clear();
        self.request_ids.clear();
        self.client_send_time_ns = 0;
    }
}

/// client-go `config.BatchPolicyBasic` / `Standard` / `Positive` / `Custom`
/// (config/client.go:55-62).
pub const BATCH_POLICY_BASIC: &str = "basic";
pub const BATCH_POLICY_STANDARD: &str = "standard";
pub const BATCH_POLICY_POSITIVE: &str = "positive";
pub const BATCH_POLICY_CUSTOM: &str = "custom";

/// The batch knobs of client-go's `TiKVClient` config, with its defaults
/// (config/client.go:50-51, :88-97, :115-117, :170-175, :194).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct BatchConfig {
    /// `max-batch-size`: the most requests in one `BatchCommandsRequest`; 0 sends every
    /// request as its own unary RPC. Default 128.
    pub max_batch_size: usize,
    /// `batch-policy`: `basic`, `standard` (default), `positive` or `custom {json}`.
    pub batch_policy: String,
    /// `max-batch-wait-time`: how long to wait for more requests when TiKV reports its
    /// transport layer overloaded (above `overload_threshold`). Default 0: never.
    pub max_batch_wait_time: Duration,
    /// `batch-wait-size`: how many requests to wait for in that case. Default 8.
    pub batch_wait_size: usize,
    /// `overload-threshold`: TiKV's transport-layer load above which the client waits.
    /// Default 200.
    pub overload_threshold: u64,
    /// `max-concurrency-request-limit`: requests in flight per connection. Default
    /// `i64::MAX` (no limit).
    pub max_concurrency_request_limit: i64,
}

impl Default for BatchConfig {
    fn default() -> Self {
        BatchConfig {
            max_batch_size: 128,
            batch_policy: BATCH_POLICY_STANDARD.to_owned(),
            max_batch_wait_time: Duration::ZERO,
            batch_wait_size: 8,
            overload_threshold: 200,
            max_concurrency_request_limit: i64::MAX,
        }
    }
}

// ---------------------------------------------------------------------------------------------
// The caller's side.

/// How many full batches can wait for the send loop. client-go has room for one
/// (`batchCommandsCh`); batch gets over many regions often fill that, and here a sender that
/// has to wait costs two more wake-ups between threads.
const QUEUED_BATCHES: usize = 8;

/// Result delivered to a waiting `BatchCommands` caller: the command response together with the
/// enclosing `BatchCommandsResponse`'s total `responses.len()`.
type BatchSendResult = Result<(BatchRespCmd, usize), Status>;

/// One request waiting to be sent (client-go `batchCommandsEntry`, client_batch.go:144-161).
struct Entry {
    cmd: EncodedBatchCmd,
    /// The caller's slot; closed once the caller stopped waiting (`entry.canceled`).
    /// Carries `(cmd, responses.len())` on success so opt-in RPC trace observers can report the
    /// enclosing batch response size (`client_batch.go:1084`).
    res: oneshot::Sender<BatchSendResult>,
    start: Instant,
}

impl Entry {
    // go: client-go client.batchCommandsEntry.isCanceled L2
    fn is_canceled(&self) -> bool {
        self.res.is_closed()
    }
}

// go: client-go client.batchConn.Close L2
/// The batch transport to one store (client-go `batchConn`). Dropping the last handle stops
/// its tasks and fails what is still in flight (client-go `batchConn.Close`).
pub struct BatchConn {
    tx: mpsc::Sender<Entry>,
    _closed: watch::Sender<()>,
}

impl BatchConn {
    // go: client-go client.newBatchConn L2
    /// Start the send loop over `clients` (one per connection to the store at `target`).
    pub(crate) fn start(target: &str, clients: &[BatchGrpc], cfg: BatchConfig) -> Self {
        let (closed_tx, closed_rx) = watch::channel(());
        let max_batch_size = cfg.max_batch_size.max(1);
        let (tx, rx) = mpsc::channel(max_batch_size * QUEUED_BATCHES);
        let load = Arc::new(AtomicU64::new(0));
        let metrics = Arc::new(crate::metrics::BatchMetrics::new(target));
        let clients: Arc<[Arc<BatchCommandsClient>]> = clients
            .iter()
            .map(|grpc| {
                Arc::new(BatchCommandsClient {
                    target: target.to_owned(),
                    grpc: grpc.clone(),
                    state: Mutex::new(StreamState::default()),
                    batched: Mutex::new(HashMap::new()),
                    sent: AtomicI64::new(0),
                    last_failure: LastFailure::new(),
                    limit: cfg.max_concurrency_request_limit,
                    tikv_load: load.clone(),
                    track_load: !cfg.max_batch_wait_time.is_zero(),
                    closed: closed_rx.clone(),
                })
            })
            .collect();
        let send_loop = SendLoop {
            rx,
            clients,
            builder: Builder::new(max_batch_size),
            index: 0,
            load,
            metrics,
            cfg,
        };
        tokio::spawn(send_loop.run());
        BatchConn {
            tx,
            _closed: closed_tx,
        }
    }

    // go: client-go client.sendBatchRequest L2
    /// client-go `sendBatchRequest` (client_batch.go:1209-1282): wait at most `timeout` for
    /// the send loop to take the request and for its response, also returning the enclosing
    /// `BatchCommandsResponse`'s total `responses.len()` for opt-in RPC trace observation
    /// (`client_batch.go:1084`).
    pub(crate) async fn send_with_batch_len(
        &self,
        cmd: EncodedBatchCmd,
        timeout: Duration,
    ) -> Result<(BatchRespCmd, usize), Status> {
        let start = Instant::now();
        let deadline = tokio::time::Instant::from_std(start + timeout);
        let (res, rx) = oneshot::channel();
        let entry = Entry { cmd, res, start };
        // One timer for both waits, as in client-go.
        let expired = tokio::time::sleep_until(deadline);
        tokio::pin!(expired);
        // Usually there is room, and nothing to wait for.
        let closed = match self.tx.try_send(entry) {
            Ok(()) => false,
            Err(mpsc::error::TrySendError::Closed(_)) => true,
            Err(mpsc::error::TrySendError::Full(entry)) => tokio::select! {
                biased;
                sent = self.tx.send(entry) => sent.is_err(),
                () = &mut expired => return Err(Status::deadline_exceeded("wait sendLoop")),
            },
        };
        if closed {
            return Err(Status::unavailable("batchConn closed"));
        }
        tokio::select! {
            biased;
            result = rx => {
                result.unwrap_or_else(|_| Err(Status::unavailable("batchConn closed")))
            }
            () = &mut expired => Err(Status::deadline_exceeded(format!(
                "wait recvLoop timeout, timeout:{timeout:?}"
            ))),
        }
    }
}

// ---------------------------------------------------------------------------------------------
// The send loop.

/// client-go `batchCommandsBuilder` (client_batch.go:192-317), without priorities (this client
/// sends no resource-control priority, so every entry is a normal-priority task and the queue
/// is first in, first out).
struct Builder {
    id_alloc: u64,
    entries: VecDeque<Entry>,
    latest_req_start: Option<Instant>,
}

impl Builder {
    // go: client-go client.newBatchCommandsBuilder L2
    fn new(max_batch_size: usize) -> Self {
        Builder {
            id_alloc: 0,
            entries: VecDeque::with_capacity(max_batch_size),
            latest_req_start: None,
        }
    }

    // go: client-go client.batchCommandsBuilder.len L1
    fn len(&self) -> usize {
        self.entries.len()
    }

    // go: client-go client.batchCommandsBuilder.push L2
    fn push(&mut self, entry: Entry) {
        if self.latest_req_start.is_none_or(|t| entry.start > t) {
            self.latest_req_start = Some(entry.start);
        }
        self.entries.push_back(entry);
    }

    // go: client-go client.batchCommandsBuilder.reset L2
    /// client-go `reset`: drop canceled entries, keep the rest for the next batch.
    fn reset(&mut self) {
        self.entries.retain(|e| !e.is_canceled());
    }

    // go: client-go client.batchCommandsBuilder.buildWithLimit L2
    /// client-go `buildWithLimit`: take up to `limit` live entries, in arrival order, giving
    /// each the next request id; the rest stay for the next batch.
    fn build_with_limit(&mut self, limit: i64, mut collect: impl FnMut(u64, Entry)) {
        let mut count = 0i64;
        while count < limit {
            let Some(entry) = self.entries.pop_front() else {
                break;
            };
            if entry.is_canceled() {
                continue;
            }
            count += 1;
            collect(self.id_alloc, entry);
            self.id_alloc += 1;
        }
    }

    // go: client-go client.batchCommandsBuilder.cancel L2
    /// client-go `cancel`: fail every entry.
    fn cancel(&mut self, err: &Status) {
        for entry in self.entries.drain(..) {
            // go: client-go client.batchCommandsEntry.error L2
            let _ = entry.res.send(Err(err.clone()));
        }
    }
}

/// client-go `turboBatchOptions` (client_batch.go:502-520).
#[derive(Clone, Copy, Debug, Default, PartialEq, Deserialize)]
#[serde(default)]
struct TurboBatchOptions {
    v: i32,
    n: i32,
    t: f64,
    w: f64,
    p: f64,
    q: f64,
}

const TURBO_BATCH_ALWAYS: i32 = 0;
const TURBO_BATCH_TIME_BASED: i32 = 1;
const TURBO_BATCH_PROB_BASED: i32 = 2;

/// client-go `presetBatchPolicies` (client_batch.go:488-494).
fn preset_batch_policy(policy: &str) -> Option<TurboBatchOptions> {
    match policy {
        BATCH_POLICY_BASIC => Some(TurboBatchOptions::default()),
        BATCH_POLICY_STANDARD => Some(TurboBatchOptions {
            v: TURBO_BATCH_TIME_BASED,
            t: 0.0001,
            n: 5,
            w: 0.2,
            p: 0.8,
            q: 0.8,
        }),
        BATCH_POLICY_POSITIVE => Some(TurboBatchOptions {
            v: TURBO_BATCH_ALWAYS,
            t: 0.0001,
            ..Default::default()
        }),
        _ => None,
    }
}

/// client-go `turboBatchTrigger` (client_batch.go:522-603).
#[derive(Debug, Default)]
struct TurboBatchTrigger {
    opts: TurboBatchOptions,
    est_fetch_more_prob: f64,
    est_arrival_interval: f64,
    max_arrival_interval: f64,
}

impl TurboBatchTrigger {
    // go: client-go client.newTurboBatchTriggerFromPolicy L2
    /// client-go `newTurboBatchTriggerFromPolicy`: `false` when the policy is invalid and the
    /// default one is used instead.
    fn from_policy(policy: &str) -> (TurboBatchTrigger, bool) {
        if let Some(opts) = preset_batch_policy(policy) {
            return (
                TurboBatchTrigger {
                    opts,
                    ..Default::default()
                },
                true,
            );
        }
        let raw = policy.strip_prefix(BATCH_POLICY_CUSTOM).unwrap_or(policy);
        match serde_json::from_str::<TurboBatchOptions>(raw.trim()) {
            Ok(opts) => (
                TurboBatchTrigger {
                    opts,
                    ..Default::default()
                },
                true,
            ),
            Err(_) => (
                TurboBatchTrigger {
                    opts: preset_batch_policy(BATCH_POLICY_STANDARD).expect("preset"),
                    ..Default::default()
                },
                false,
            ),
        }
    }

    // go: client-go client.turboBatchTrigger.turboWaitSeconds L1
    fn turbo_wait_seconds(&self) -> f64 {
        self.opts.t
    }

    // go: client-go client.turboBatchTrigger.turboWaitTime L2
    fn turbo_wait_time(&self) -> Duration {
        Duration::from_secs_f64(self.opts.t.max(0.0))
    }

    // go: client-go client.turboBatchTrigger.needFetchMore L1
    fn need_fetch_more(&mut self, req_arrival_interval: Duration) -> bool {
        match self.opts.v {
            TURBO_BATCH_TIME_BASED => {
                let mut this = req_arrival_interval.as_secs_f64();
                if self.max_arrival_interval == 0.0 {
                    self.max_arrival_interval = self.turbo_wait_seconds() * self.opts.n as f64;
                }
                if this > self.max_arrival_interval {
                    this = self.max_arrival_interval;
                }
                if self.est_arrival_interval == 0.0 {
                    self.est_arrival_interval = this;
                } else {
                    self.est_arrival_interval =
                        self.opts.w * this + (1.0 - self.opts.w) * self.est_arrival_interval;
                }
                self.est_arrival_interval < self.turbo_wait_seconds() * self.opts.p
            }
            TURBO_BATCH_PROB_BASED => {
                let this = if req_arrival_interval.as_secs_f64() < self.turbo_wait_seconds() {
                    1.0
                } else {
                    0.0
                };
                self.est_fetch_more_prob =
                    self.opts.w * this + (1.0 - self.opts.w) * self.est_fetch_more_prob;
                self.est_fetch_more_prob > self.opts.p
            }
            _ => true,
        }
    }

    // go: client-go client.turboBatchTrigger.preferredBatchWaitSize L1
    fn preferred_batch_wait_size(
        &self,
        avg_batch_wait_size: f64,
        def_batch_wait_size: usize,
    ) -> usize {
        if self.opts.v == TURBO_BATCH_ALWAYS {
            return def_batch_wait_size;
        }
        let n = avg_batch_wait_size.trunc();
        let m = avg_batch_wait_size - n;
        let mut size = n as usize;
        if m >= self.opts.q {
            size += 1;
        }
        size
    }
}

struct SendLoop {
    rx: mpsc::Receiver<Entry>,
    clients: Arc<[Arc<BatchCommandsClient>]>,
    builder: Builder,
    index: usize,
    load: Arc<AtomicU64>,
    metrics: Arc<crate::metrics::BatchMetrics>,
    cfg: BatchConfig,
}

/// How often in a row [`SendLoop::fetch_more_pending`] may find the queue empty before a batch of
/// [`ENOUGH_REQUESTS`] stops waiting. On a busy worker the other tasks run between two looks, so
/// the time limit comes first. On an idle one nothing runs between them, and the whole wait would
/// be spent looking.
const MAX_EMPTY_POLLS: usize = 32;

/// A batch with fewer requests waits the whole time: one more request in it saves TiKV more work
/// than the wait costs here.
const ENOUGH_REQUESTS: usize = 8;

static INIT_BATCH_POLICY_WARN: std::sync::Once = std::sync::Once::new();

struct RequestIdsDisplay<'a>(&'a [u64]);

impl std::fmt::Display for RequestIdsDisplay<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[")?;
        for (i, id) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(",")?;
            }
            write!(f, "{id}")?;
        }
        f.write_str("]")
    }
}

impl SendLoop {
    // go: client-go client.batchConn.batchSendLoop L2
    /// client-go `batchSendLoop` (client_batch.go:610-677). Ends when every [`BatchConn`]
    /// handle is dropped.
    async fn run(mut self) {
        let (mut trigger, ok) = TurboBatchTrigger::from_policy(&self.cfg.batch_policy);
        if !ok {
            INIT_BATCH_POLICY_WARN.call_once(|| {
                warn!(
                    value = self.cfg.batch_policy.as_str();
                    "fallback to default batch policy due to invalid value"
                );
            });
        }
        let turbo_wait = trigger.turbo_wait_time();
        let max_batch_size = self.cfg.max_batch_size.max(1);
        let mut avg_batch_wait_size = self.cfg.batch_wait_size as f64;
        loop {
            self.builder.reset();
            let Some(head_arrival_interval) = self.fetch_all_pending(max_batch_size).await else {
                // Every handle is gone: fail what is left (client-go `batchConn.Close`).
                self.builder
                    .cancel(&Status::unavailable("batchConn closed"));
                return;
            };
            let batch_size = self.builder.len();
            if batch_size < max_batch_size {
                if !self.cfg.max_batch_wait_time.is_zero()
                    && self.load.load(Ordering::Relaxed) > self.cfg.overload_threshold
                {
                    // The target TiKV is overloaded: wait a while to collect more requests.
                    self.metrics.wait_overload();
                    self.fetch_more_pending(
                        max_batch_size,
                        self.cfg.batch_wait_size,
                        self.cfg.max_batch_wait_time,
                        false,
                    )
                    .await;
                } else if !turbo_wait.is_zero()
                    && !head_arrival_interval.is_zero()
                    && trigger.need_fetch_more(head_arrival_interval)
                {
                    let wait_size = trigger
                        .preferred_batch_wait_size(avg_batch_wait_size, self.cfg.batch_wait_size);
                    self.fetch_more_pending(max_batch_size, wait_size, turbo_wait, true)
                        .await;
                }
            }
            let length = self.builder.len();
            self.metrics.pending(self.rx.len() + length);
            if length == 0 {
                continue;
            }
            avg_batch_wait_size = 0.2 * length as f64 + 0.8 * avg_batch_wait_size;
            self.get_client_and_send();
        }
    }

    // go: client-go client.batchConn.fetchAllPendingRequests L2
    /// client-go `fetchAllPendingRequests` (client_batch.go:389-431): wait for the first
    /// request, then take what else is already queued. `None` once every handle is dropped;
    /// otherwise the head request's arrival interval since the newest request of the previous
    /// batch (zero for the first one).
    async fn fetch_all_pending(&mut self, max_batch_size: usize) -> Option<Duration> {
        let latest = self.builder.latest_req_start;
        let head = self.rx.recv().await?;
        let interval = latest.map_or(Duration::ZERO, |l| head.start.saturating_duration_since(l));
        self.builder.push(head);
        while self.builder.len() < max_batch_size {
            match self.rx.try_recv() {
                Ok(e) => self.builder.push(e),
                Err(_) => break,
            }
        }
        Some(interval)
    }

    // go: client-go client.batchConn.fetchMorePendingRequests L2
    /// client-go `fetchMorePendingRequests` (client_batch.go:433-483): wait up to `max_wait`
    /// for `batch_wait_size` requests, then take what else is queued, yielding once.
    ///
    /// Waits under a millisecond (the `standard` policy waits 100 µs) poll the queue and yield
    /// between polls: the runtime's timers have a resolution of one millisecond. With
    /// `stop_early` and [`ENOUGH_REQUESTS`], they end after [`MAX_EMPTY_POLLS`].
    async fn fetch_more_pending(
        &mut self,
        max_batch_size: usize,
        batch_wait_size: usize,
        max_wait: Duration,
        stop_early: bool,
    ) {
        let deadline = Instant::now() + max_wait;
        let precise = max_wait < Duration::from_millis(1);
        let mut empty_polls = 0;
        while self.builder.len() < batch_wait_size {
            match self.rx.try_recv() {
                Ok(e) => {
                    self.builder.push(e);
                    empty_polls = 0;
                    continue;
                }
                Err(mpsc::error::TryRecvError::Disconnected) => return,
                Err(mpsc::error::TryRecvError::Empty) => {}
            }
            if Instant::now() >= deadline {
                break;
            }
            if precise {
                if stop_early
                    && empty_polls >= MAX_EMPTY_POLLS
                    && self.builder.len() >= ENOUGH_REQUESTS
                {
                    break;
                }
                empty_polls += 1;
                yield_once().await;
            } else {
                match tokio::time::timeout_at(deadline.into(), self.rx.recv()).await {
                    Ok(Some(e)) => self.builder.push(e),
                    Ok(None) => return,
                    Err(_) => break,
                }
            }
        }
        // One more non-blocking try up to `max_batch_size`, so that the observed batch sizes
        // can raise `batch_wait_size`.
        let mut yielded = false;
        while self.builder.len() < max_batch_size {
            match self.rx.try_recv() {
                Ok(e) => self.builder.push(e),
                Err(mpsc::error::TryRecvError::Empty) if !yielded => {
                    yield_once().await;
                    yielded = true;
                }
                Err(_) => return,
            }
        }
    }

    // go: client-go client.batchConn.getClientAndSend L2
    /// client-go `getClientAndSend` (client_batch.go:684-748).
    fn get_client_and_send(&mut self) {
        let clients = self.clients.clone();
        let n = clients.len();
        let mut chosen = None;
        let mut reasons = Vec::new();
        // The loop below starts after `self.index`.
        let first = least_loaded(n, self.index, |i| {
            let c = &clients[i];
            (c.last_failure.is_recent(), c.sent.load(Ordering::Relaxed))
        });
        self.index = (first + n - 1) % n;
        for _ in 0..n {
            self.index = (self.index + 1) % n;
            let c = &clients[self.index];
            if c.available() > 0 {
                // client-go `tryLockForSend`: wait for the lock, fail if the stream is being
                // recreated.
                // go: client-go client.tryLock.tryLockForSend L2
                let state = c.state.lock().unwrap_or_else(PoisonError::into_inner);
                if !state.recreating {
                    chosen = Some((c, state));
                    break;
                }
                reasons.push("tryLockForSend fail");
            } else {
                reasons.push("concurrency limit exceeded");
            }
        }
        let Some((cli, mut state)) = chosen else {
            info!(
                "target" = clients[self.index].target.as_str(),
                reasons:? = reasons;
                "no available connections"
            );
            crate::metrics::batch_no_available_connection();
            if self.cfg.max_concurrency_request_limit == i64::MAX {
                // client-go cancels only without a concurrency limit; with one, the requests
                // wait for their timeout.
                self.builder
                    .cancel(&Status::unavailable("no available connections"));
            }
            return;
        };
        let available = cli.available();
        let len = self.builder.len();
        let mut req = EncodedBatchCommandsRequest {
            requests: Vec::with_capacity(len),
            request_ids: Vec::with_capacity(len),
            client_send_time_ns: 0,
        };
        {
            let mut batched = cli.batched.lock().unwrap_or_else(PoisonError::into_inner);
            self.builder.build_with_limit(available, |id, entry| {
                req.request_ids.push(id);
                req.requests.push(entry.cmd.0);
                batched.insert(id, entry.res);
            });
        }
        if req.request_ids.is_empty() {
            return;
        }
        cli.sent
            .fetch_add(req.request_ids.len() as i64, Ordering::Relaxed);
        self.metrics.batch_size(req.request_ids.len());
        // go: client-go client.tryLock.unlockForSend L2
        cli.send(&mut state, req);
    }
}

/// The connection with the fewest requests in flight; of several, the first one after `last`.
///
/// client-go takes the connections in turn. TiKV serves each connection from one of its few gRPC
/// threads, chosen when the connection opens, so some threads often serve two or three of the
/// connections of a server and others none. Taking turns then keeps the crowded thread full while
/// the others wait; its connections answer later, and the load tells.
///
/// The load is compared after "its stream failed just now": a failed connection has nothing in
/// flight, so one that fails again and again would otherwise get most of the batches.
fn least_loaded(n: usize, last: usize, load: impl Fn(usize) -> (bool, i64)) -> usize {
    (1..=n)
        .map(|i| (last + i) % n)
        .min_by_key(|&i| load(i))
        .expect("a store has at least one connection")
}

/// When the stream of a connection last failed, in milliseconds since `start` plus one; 0 is
/// "not within [`LastFailure::RECENT`]", which costs the send loop no look at the clock.
struct LastFailure {
    start: Instant,
    at: AtomicU64,
}

impl LastFailure {
    const RECENT: Duration = Duration::from_millis(500);

    fn new() -> Self {
        Self {
            start: Instant::now(),
            at: AtomicU64::new(0),
        }
    }

    fn now(&self) -> u64 {
        self.start.elapsed().as_millis() as u64 + 1
    }

    fn record(&self) {
        self.at.store(self.now(), Ordering::Relaxed);
    }

    fn is_recent(&self) -> bool {
        let at = self.at.load(Ordering::Relaxed);
        if at == 0 {
            return false;
        }
        if self.now().saturating_sub(at) < Self::RECENT.as_millis() as u64 {
            return true;
        }
        // Unless it failed again meanwhile.
        let _ = self
            .at
            .compare_exchange(at, 0, Ordering::Relaxed, Ordering::Relaxed);
        false
    }
}

/// Fails the requests still waiting on a connection when its receive loop ends, also by a
/// panic. The loops' locks ignore poisoning (the maps and the stream state hold only
/// senders and flags, valid after a panic elsewhere): a second panic here, while unwinding,
/// would abort the process.
struct PendingGuard<'a>(&'a BatchCommandsClient);

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        self.0
            .fail_pending_requests(&Status::unavailable("batch receive loop ended"));
    }
}

/// The error of a request failed because its stream ended. client-go fails these requests
/// with the stream's error and `onSendFail` treats every one of them as a send failure:
/// switch replica after backoff (internal/locate/region_request.go:1599-1700). The stream's own
/// status says nothing about these requests (e.g. `ResourceExhausted` for one oversized
/// message on it), and this client's retry decides by the status
/// (`request::plan::grpc_error_action`): so every request on a failed stream gets a
/// connection-level `Unavailable`, with the stream's status in the message. A response's own
/// status, and the per-request timeouts, are left as they are.
fn stream_failed(err: &Status) -> Status {
    Status::unavailable(format!(
        "batch commands stream failed: {:?}: {}",
        err.code(),
        err.message()
    ))
}

/// Let the other tasks that are ready run once, then continue (Go's `runtime.Gosched`): the
/// task wakes itself and returns pending once, so it goes to the back of its worker's run
/// queue. Unlike `tokio::task::yield_now`, the wake is not deferred until the worker has polled
/// its I/O driver, which would add a driver poll (a system call) and its delay to every batch.
fn yield_once() -> impl std::future::Future<Output = ()> {
    let mut yielded = false;
    std::future::poll_fn(move |cx| {
        if yielded {
            return std::task::Poll::Ready(());
        }
        yielded = true;
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    })
}

// ---------------------------------------------------------------------------------------------
// One connection's stream.

#[derive(Default)]
struct StreamState {
    /// Feeds the current `BatchCommands` stream; `None` before the first send and while the
    /// stream is being recreated.
    stream: Option<stream_mpsc::UnboundedSender<EncodedBatchCommandsRequest>>,
    /// client-go `tryLock.reCreating`: the send loop skips this connection meanwhile.
    recreating: bool,
}

/// The gRPC client of one connection's `BatchCommands` streams: the store connection's
/// `TikvClient` settings, with requests encoded by [`EncodedBatchCommandsRequest`].
pub(crate) type BatchGrpc = tonic::client::Grpc<Channel>;

/// `TikvClient::batch_commands` over [`BatchGrpc`], writing [`EncodedBatchCommandsRequest`]s
/// (client-go's codec writes pre-encoded commands as they are, client_batch.go:81-89).
async fn batch_commands(
    grpc: &mut BatchGrpc,
    rx: stream_mpsc::UnboundedReceiver<EncodedBatchCommandsRequest>,
) -> Result<tonic::Response<tonic::codec::Streaming<BatchCommandsResponse>>, Status> {
    grpc.ready()
        .await
        .map_err(|e| Status::new(tonic::Code::Unknown, format!("Service was not ready: {e}")))?;
    let codec = BatchCommandsCodec;
    let path = PathAndQuery::from_static("/tikvpb.Tikv/BatchCommands");
    let mut req = rx.into_streaming_request();
    req.extensions_mut()
        .insert(tonic::GrpcMethod::new("tikvpb.Tikv", "BatchCommands"));
    grpc.streaming(req, path, codec).await
}

type EncodeOnly = ProstCodec<EncodedBatchCommandsRequest, BatchCommandsResponse>;

/// `ProstCodec` with [`BatchCommandsDecoder`] for the responses.
struct BatchCommandsCodec;

impl Codec for BatchCommandsCodec {
    type Encode = EncodedBatchCommandsRequest;
    type Decode = BatchCommandsResponse;
    type Encoder = <EncodeOnly as Codec>::Encoder;
    type Decoder = BatchCommandsDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        EncodeOnly::raw_encoder(BufferSettings::default())
    }

    fn decoder(&mut self) -> Self::Decoder {
        BatchCommandsDecoder::default()
    }
}

/// Responses of at least this size do not leave their receive buffer to the stream.
const LARGE_RESPONSE: usize = 64 * 1024;

/// `ProstDecoder` that makes the stream give up its receive buffer after a large response.
///
/// tonic receives all messages of a stream into one buffer, which grows to the largest message
/// and never shrinks: every stream kept the memory of its largest coprocessor response. tonic
/// allocates a new buffer when the old one has no room left and something else still refers to
/// it; without the reference it would reuse the old one. So this keeps a reference to a large
/// message until a message arrives in another buffer, and then frees it.
#[derive(Default)]
struct BatchCommandsDecoder {
    large: Option<LargeMessage>,
}

struct LargeMessage {
    /// Only keeps the buffer shared.
    _msg: Bytes,
    /// The address where the last message in the same buffer ends.
    end: usize,
}

/// The gRPC header in front of each message: the compression flag and the length.
const GRPC_HEADER: usize = 5;

impl Decoder for BatchCommandsDecoder {
    type Item = BatchCommandsResponse;
    type Error = Status;

    fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Status> {
        let len = buf.remaining();
        let start = buf.chunk().as_ptr() as usize;
        // A shared buffer is only appended to: the next message in it follows the last one.
        if let Some(large) = &mut self.large {
            if (large.end..=large.end + GRPC_HEADER).contains(&start) {
                large.end = start + len;
            } else {
                self.large = None;
            }
        }
        let resp = if len < LARGE_RESPONSE {
            BatchCommandsResponse::decode(buf)
        } else {
            let msg = buf.copy_to_bytes(len); // shares the buffer, does not copy
            let resp = BatchCommandsResponse::decode(&msg[..]);
            self.large = Some(LargeMessage {
                _msg: msg,
                end: start + len,
            });
            resp
        };
        // The status of `ProstDecoder`.
        resp.map(Some).map_err(|e| Status::internal(e.to_string()))
    }
}

/// client-go `batchCommandsClient` (client_batch.go:823-863), one per connection.
struct BatchCommandsClient {
    target: String,
    grpc: BatchGrpc,
    /// client-go `tryLock`: held by the send loop while it sends, and by the receive loop to
    /// mark the stream as being recreated.
    state: Mutex<StreamState>,
    /// client-go `batched`: the callers waiting for a response, by request id.
    batched: Mutex<HashMap<u64, oneshot::Sender<BatchSendResult>>>,
    sent: AtomicI64,
    last_failure: LastFailure,
    limit: i64,
    tikv_load: Arc<AtomicU64>,
    track_load: bool,
    closed: watch::Receiver<()>,
}

impl BatchCommandsClient {
    // go: client-go client.batchCommandsClient.available L1
    /// client-go `available` (client_batch.go:869-880).
    fn available(&self) -> i64 {
        let sent = self.sent.load(Ordering::Relaxed);
        if sent > 0 {
            if self.limit > sent {
                return self.limit - sent;
            }
            return 0;
        }
        self.limit
    }

    // go: client-go client.batchCommandsClient.isStopped L1
    fn is_stopped(&self) -> bool {
        self.closed.has_changed().is_err()
    }

    // go: client-go client.batchCommandsClient.send L2
    /// client-go `batchCommandsClient.send` (client_batch.go:882-911), with the stream created
    /// on first use (`initBatchClient`, :1172-1195).
    fn send(self: &Arc<Self>, state: &mut StreamState, req: EncodedBatchCommandsRequest) {
        // go: client-go client.batchCommandsClient.initBatchClient L2
        // go: client-go client.batchCommandsClient.newBatchStream L2
        if state.stream.is_none() {
            let (tx, rx) = stream_mpsc::unbounded();
            state.stream = Some(tx);
            tokio::spawn(self.clone().recv_loop(rx));
        }
        let stream = state.stream.as_ref().expect("stream");
        if let Err(e) = stream.unbounded_send(req) {
            let req = e.into_inner();
            let err_status = Status::unavailable("batch commands stream closed");
            info!(
                "target" = self.target.as_str(),
                forwardedHost = "",
                requestIDs:% = RequestIdsDisplay(&req.request_ids),
                error:% = err_status;
                "sending batch commands meets error"
            );
            self.fail_requests_by_ids(&err_status, &req.request_ids);
        }
    }

    // go: client-go client.batchCommandsClient.failPendingRequests L2
    /// client-go `failPendingRequests` (client_batch.go:924-934).
    fn fail_pending_requests(&self, err: &Status) {
        let pending: Vec<_> = self
            .batched
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain()
            .collect();
        // go: client-go client.batchCommandsClient.failRequest L2
        self.sent.fetch_sub(pending.len() as i64, Ordering::Relaxed);
        for (_, res) in pending {
            let _ = res.send(Err(err.clone()));
        }
    }

    // go: client-go client.batchCommandsClient.failRequestsByIDs L2
    /// client-go `failRequestsByIDs` (client_batch.go:950-958).
    fn fail_requests_by_ids(&self, err: &Status, ids: &[u64]) {
        let mut batched = self.batched.lock().unwrap_or_else(PoisonError::into_inner);
        for id in ids {
            if let Some(res) = batched.remove(id) {
                self.sent.fetch_sub(1, Ordering::Relaxed);
                let _ = res.send(Err(err.clone()));
            }
        }
    }

    /// Hand the responses of one batch to their callers (client_batch.go:1069-1097).
    fn on_response(&self, resp: BatchCommandsResponse) {
        let BatchCommandsResponse {
            responses,
            request_ids,
            transport_layer_load,
            ..
        } = resp;
        let batch_len = responses.len();
        let mut done = Vec::with_capacity(request_ids.len());
        {
            let mut batched = self.batched.lock().unwrap_or_else(PoisonError::into_inner);
            for (id, resp) in request_ids.into_iter().zip(responses) {
                match batched.remove(&id) {
                    Some(res) => done.push((res, resp)),
                    None => warn!(
                        requestID = id,
                        forwardedHost = "";
                        "batchRecvLoop receives outdated response"
                    ),
                }
            }
        }
        self.sent.fetch_sub(done.len() as i64, Ordering::Relaxed);
        // go: client-go client.batchCommandsEntry.response L2
        for (res, resp) in done {
            if !res.is_closed() {
                let result = resp
                    .cmd
                    .map(|cmd| (cmd, batch_len))
                    .ok_or_else(|| Status::internal("Unknown command response"));
                let _ = res.send(result);
            }
        }
        if transport_layer_load > 0 && self.track_load {
            // The load matters only when the batch-wait strategy is on.
            self.tikv_load
                .store(transport_layer_load, Ordering::Relaxed);
        }
    }

    // glue: the failpoints of run_stream
    /// The error a test asks for at `point`: for every store with the failpoint `<point>`, for
    /// this one with `<point>@<target>`. The address is in the name and not in the value, so
    /// that the connections of other tests do not use up a count (`1*return`).
    fn injected_error(&self, point: &'static str) -> Option<Status> {
        let injected = |_: Option<String>| Some(Status::unavailable(format!("failpoint: {point}")));
        fail_point!(point, injected);
        fail_point!(&format!("{point}@{}", self.target), injected);
        let _ = injected;
        None
    }

    /// Run one stream until it fails; `None` once the store's [`BatchConn`] is dropped.
    // go: client-go client.batchCommandsClient.batchRecvLoop L2
    async fn run_stream(
        &self,
        rx: stream_mpsc::UnboundedReceiver<EncodedBatchCommandsRequest>,
        healthy: &mut bool,
    ) -> Option<Status> {
        let mut closed = self.closed.clone();
        if let Some(status) = self.injected_error("batch-commands-open-error") {
            return Some(status);
        }
        // go: client-go client.batchCommandsClient.recreateStreamingClientOnce L2
        // go: client-go client.batchCommandsStream.recreate L2
        let mut grpc = self.grpc.clone();
        let call = batch_commands(&mut grpc, rx);
        let resp = tokio::select! {
            r = call => r,
            _ = closed.changed() => return None,
        };
        let mut streaming = match resp {
            Ok(r) => r.into_inner(),
            Err(status) => return Some(status),
        };
        loop {
            // go: client-go client.batchCommandsStream.recv L2
            let msg = tokio::select! {
                biased;
                m = streaming.message() => m,
                _ = closed.changed() => return None,
            };
            match msg {
                Ok(Some(resp)) => {
                    if let Some(status) = self.injected_error("batch-commands-recv-error") {
                        return Some(status);
                    }
                    *healthy = true;
                    self.on_response(resp);
                }
                Ok(None) => {
                    return Some(Status::unavailable(
                        "batch commands stream closed by the server",
                    ))
                }
                Err(status) => return Some(status),
            }
        }
    }

    // go: client-go client.batchCommandsClient.batchRecvLoop L2
    /// client-go `batchRecvLoop` (client_batch.go:1019-1100) with `recreateStreamingClient`
    /// (:1108-1162).
    async fn recv_loop(
        self: Arc<Self>,
        rx: stream_mpsc::UnboundedReceiver<EncodedBatchCommandsRequest>,
    ) {
        // client-go restarts a panicked receive loop (client_batch.go:1020-1031). Here the
        // task ends; this guard fails what is still waiting on it at once (`Unavailable`, so
        // the retry switches replica and drops the store's client, which is rebuilt on next
        // use) instead of leaving it to its timeout.
        let _guard = PendingGuard(&self);
        let mut rx = Some(rx);
        // client-go retries the stream with `BoTiKVRPC` (100 ms → 2 s, equal jitter,
        // config/retry/config.go:122) backed by `NewBackofferWithVars(ctx, math.MaxInt32, nil)`
        // (client_batch.go:1146) until it is recreated.
        let mut backoff = Backoff::time_budget(i32::MAX as u64).start();
        let mut failed_unused = false;
        loop {
            let mut healthy = false;
            let err = self
                .run_stream(rx.take().expect("stream"), &mut healthy)
                .await;
            let Some(err) = err else {
                // go: client-go client.batchCommandsClient.failAsyncRequestsOnClose L2
                self.fail_pending_requests(&Status::unavailable("batch client closed"));
                return;
            };
            if self.is_stopped() {
                self.fail_pending_requests(&Status::unavailable("batch client closed"));
                return;
            }
            debug!(
                "target" = self.target.as_str(),
                forwardedHost = "",
                error:% = err;
                "batchRecvLoop fails when receiving, needs to reconnect"
            );
            // go: client-go client.batchCommandsClient.recreateStreamingClient L2
            let unavailable_since = Instant::now();
            // Before the pending requests fail and the load drops to 0.
            self.last_failure.record();
            {
                // go: client-go client.tryLock.lockForRecreate L2
                let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                state.recreating = true;
                state.stream = None;
            }
            self.fail_pending_requests(&stream_failed(&err));
            // client-go recreates the stream at once when the connection is still up
            // (`waitConnReady` returns immediately) and otherwise retries with backoff. A
            // stream here cannot tell before it is used: the first recreation is immediate,
            // and a recreated stream that fails again before any response is taken as a
            // connection that is not ready.
            if healthy {
                backoff = Backoff::time_budget(i32::MAX as u64).start();
                failed_unused = false;
            } else if !failed_unused {
                failed_unused = true;
            } else if let Some(step) = backoff.next_step(BackoffType::TikvRpc, None) {
                Backoff::log_backoff_step(&step);
                let mut closed = self.closed.clone();
                tokio::select! {
                    _ = tokio::time::sleep(step.delay) => {
                        crate::metrics::backoff(BackoffType::TikvRpc, step.delay);
                        backoff.log_retry_later(BackoffType::TikvRpc, &crate::Error::GrpcAPI(err));
                    }
                    _ = closed.changed() => return,
                }
            }
            let (tx, new_rx) = stream_mpsc::unbounded();
            rx = Some(new_rx);
            {
                // go: client-go client.tryLock.unlockForRecreate L2
                let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                state.stream = Some(tx);
                state.recreating = false;
            }
            crate::metrics::batch_client_unavailable(unavailable_since.elapsed());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(start: Instant) -> (Entry, oneshot::Receiver<BatchSendResult>) {
        let (res, rx) = oneshot::channel();
        (
            Entry {
                cmd: EncodedBatchCmd::encode(BatchCmd::Get(Default::default())),
                res,
                start,
            },
            rx,
        )
    }

    fn sample_cop_request() -> coprocessor::Request {
        coprocessor::Request {
            context: Some(kvrpcpb::Context {
                region_id: 7,
                max_execution_duration_ms: 60_000,
                resource_group_tag: vec![1, 2, 3],
                ..Default::default()
            }),
            tp: 103,
            data: vec![9; 300],
            start_ts: 1 << 60,
            ranges: (0u8..200)
                .map(|i| coprocessor::KeyRange {
                    start: vec![b't', i, 0, 1],
                    end: vec![b't', i, 0, 2, 0xff],
                })
                .collect(),
            paging_size: 64,
            connection_id: 42,
            connection_alias: "alias".to_owned(),
            ..Default::default()
        }
    }

    /// The pre-encoded batch is the same bytes as the `BatchCommandsRequest` of the decoded
    /// commands (what the stream wrote before).
    #[test]
    fn encoded_batch_is_byte_identical() {
        let cop = sample_cop_request();
        let cmds = [
            BatchCmd::Get(kvrpcpb::GetRequest {
                key: b"k".to_vec(),
                version: 5,
                ..Default::default()
            }),
            BatchCmd::Coprocessor(cop.clone()),
            BatchCmd::Coprocessor(Default::default()),
        ];
        for (ids, send_time) in [(vec![0u64, 1, 300], 0u64), (vec![1 << 40, 2, 3], 12345)] {
            let plain = BatchCommandsRequest {
                requests: cmds
                    .iter()
                    .map(|c| batch_commands_request::Request {
                        cmd: Some(c.clone()),
                    })
                    .collect(),
                request_ids: ids.clone(),
                client_send_time_ns: send_time,
            };
            let encoded = EncodedBatchCommandsRequest {
                requests: cmds
                    .iter()
                    .map(|c| EncodedBatchCmd::encode(c.clone()).0)
                    .collect(),
                request_ids: ids,
                client_send_time_ns: send_time,
            };
            assert_eq!(encoded.encoded_len(), plain.encoded_len());
            assert_eq!(encoded.encode_to_vec(), plain.encode_to_vec());
        }
        assert_eq!(
            EncodedBatchCommandsRequest::default().encode_to_vec(),
            BatchCommandsRequest::default().encode_to_vec()
        );
    }

    /// A coprocessor request encoded in place, with another context, is the bytes of the
    /// command of its copy with that context.
    #[test]
    fn coprocessor_encoded_in_place_matches_the_command() {
        let small = kvrpcpb::Context::default();
        let big = kvrpcpb::Context {
            region_id: 9,
            max_execution_duration_ms: 1_000,
            resource_group_tag: vec![5; 400],
            resolved_locks: (0..50).collect(),
            ..Default::default()
        };
        let mut no_ctx = sample_cop_request();
        no_ctx.context = None;
        let mut big_ctx = sample_cop_request();
        big_ctx.context = Some(big.clone());
        for req in [
            sample_cop_request(),
            coprocessor::Request::default(),
            no_ctx,
            big_ctx,
        ] {
            for ctx in [&small, &big, req.context.as_ref().unwrap_or(&small)] {
                let mut copy = req.clone();
                copy.context = Some(ctx.clone());
                assert_eq!(
                    EncodedBatchCmd::coprocessor(&req, ctx).0,
                    EncodedBatchCmd::encode(BatchCmd::Coprocessor(copy)).0
                );
            }
        }
    }

    /// A coprocessor RPC encodes the same command with the same timeout as its copied batch
    /// form.
    #[test]
    fn coprocessor_rpc_encodes_without_a_copy() {
        use crate::store::Request;
        use crate::transaction::coprocessor::CoprocessorRpc;
        for ctx in [
            None,
            Some(kvrpcpb::Context::default()),
            Some(kvrpcpb::Context {
                max_execution_duration_ms: 2_500,
                ..Default::default()
            }),
        ] {
            let mut inner = sample_cop_request();
            inner.context = ctx;
            let rpc = CoprocessorRpc {
                inner,
                timeout: Duration::from_millis(60_000) + Duration::from_micros(7),
            };
            let (cmd, want_timeout) = rpc.batch_cmd(Duration::ZERO).unwrap();
            let (got, got_timeout) = rpc.encoded_batch_cmd(Duration::ZERO).unwrap();
            assert_eq!(got.0, EncodedBatchCmd::encode(cmd).0);
            assert_eq!(got_timeout, want_timeout);
        }
    }

    #[test]
    fn builder_skips_canceled_and_respects_the_limit() {
        let now = Instant::now();
        let mut b = Builder::new(8);
        let mut receivers = Vec::new();
        for _ in 0..4 {
            let (e, r) = entry(now);
            b.push(e);
            receivers.push(Some(r));
        }
        receivers[1] = None; // the caller of the second one stopped waiting
        let mut ids = Vec::new();
        b.build_with_limit(2, |id, _| ids.push(id));
        // The first and third entries, numbered 0 and 1; the fourth is left for the next batch.
        assert_eq!(ids, [0, 1]);
        assert_eq!(b.len(), 1);
        receivers[3] = None;
        b.reset();
        assert_eq!(b.len(), 0);
        let (e, _r) = entry(now);
        b.push(e);
        let mut ids = Vec::new();
        b.build_with_limit(i64::MAX, |id, _| ids.push(id));
        assert_eq!(ids, [2]);
    }

    #[test]
    fn turbo_trigger_follows_client_go() {
        let (mut t, ok) = TurboBatchTrigger::from_policy(BATCH_POLICY_STANDARD);
        assert!(ok);
        assert_eq!(t.turbo_wait_time(), Duration::from_micros(100));
        // Arrivals 10 µs apart: below p * t = 80 µs.
        assert!(t.need_fetch_more(Duration::from_micros(10)));
        // A long gap is capped at n * t = 500 µs; the estimate moves by w = 0.2.
        assert!(!t.need_fetch_more(Duration::from_secs(1)));
        assert!((t.est_arrival_interval - (0.2 * 0.0005 + 0.8 * 0.00001)).abs() < 1e-12);
        assert_eq!(t.preferred_batch_wait_size(3.79, 8), 3);
        assert_eq!(t.preferred_batch_wait_size(3.85, 8), 4);

        let (basic, ok) = TurboBatchTrigger::from_policy(BATCH_POLICY_BASIC);
        assert!(ok);
        assert!(basic.turbo_wait_time().is_zero());

        let (positive, _) = TurboBatchTrigger::from_policy(BATCH_POLICY_POSITIVE);
        assert_eq!(positive.preferred_batch_wait_size(3.9, 8), 8);

        let (custom, ok) =
            TurboBatchTrigger::from_policy(r#"custom {"v":2,"t":0.001,"w":0.5,"p":0.4}"#);
        assert!(ok);
        assert_eq!(custom.opts.v, TURBO_BATCH_PROB_BASED);
        assert_eq!(custom.opts.t, 0.001);

        let (bad, ok) = TurboBatchTrigger::from_policy("nonsense");
        assert!(!ok);
        assert_eq!(
            bad.opts,
            preset_batch_policy(BATCH_POLICY_STANDARD).unwrap()
        );
    }

    // -----------------------------------------------------------------------------------------
    // Against a fake TiKV that serves `BatchCommands`.

    use std::convert::Infallible;
    use std::pin::Pin;
    use std::sync::atomic::AtomicUsize;
    use std::task::Context;
    use std::task::Poll;

    use futures::StreamExt;
    use tonic::codegen::http;
    use tonic::codegen::Body;
    use tonic::codegen::BoxFuture;
    use tonic::codegen::Service;
    use tonic::codegen::StdError;
    use tonic::server::NamedService;
    use tonic::server::StreamingService;
    use tonic::transport::server::TcpIncoming;
    use tonic::transport::Server;
    use tonic::Code;

    use crate::proto::coprocessor;
    use crate::proto::kvrpcpb;
    use crate::proto::tikvpb::BatchCommandsRequest;
    use crate::store::KvClient;
    use crate::store::KvConnect;
    use crate::store::Request;
    use crate::store::StoreType;
    use crate::store::TikvConnect;
    use crate::Error;
    use crate::SecurityManager;

    const BIG: usize = 6 * 1024 * 1024;

    /// A TiKV whose `BatchCommands` answers each `Get` with its key as the value, except:
    /// key `slow` is never answered, key `drop` ends the stream with an error, key `big` gets a
    /// 6 MiB value. Responses of one batch come back one by one, in reverse order.
    #[derive(Clone, Default)]
    struct FakeTikv {
        streams: Arc<AtomicUsize>,
        open: Arc<AtomicUsize>,
        batch_sizes: Arc<Mutex<Vec<usize>>>,
        paths: Arc<Mutex<Vec<String>>>,
        /// The client address of every connection that sent a request.
        peers: Arc<Mutex<std::collections::HashSet<std::net::SocketAddr>>>,
    }

    impl NamedService for FakeTikv {
        const NAME: &'static str = "tikvpb.Tikv";
    }

    type RespStream =
        Pin<Box<dyn futures::Stream<Item = Result<BatchCommandsResponse, Status>> + Send>>;

    struct Batch(FakeTikv);

    impl StreamingService<BatchCommandsRequest> for Batch {
        type Response = BatchCommandsResponse;
        type ResponseStream = RespStream;
        type Future = BoxFuture<tonic::Response<RespStream>, Status>;

        fn call(
            &mut self,
            req: tonic::Request<tonic::Streaming<BatchCommandsRequest>>,
        ) -> Self::Future {
            let fake = self.0.clone();
            let stream_no = fake.streams.fetch_add(1, Ordering::SeqCst);
            fake.open.fetch_add(1, Ordering::SeqCst);
            let mut inbound = req.into_inner();
            let (tx, rx) = stream_mpsc::unbounded();
            tokio::spawn(async move {
                struct Open(Arc<AtomicUsize>);
                impl Drop for Open {
                    fn drop(&mut self) {
                        self.0.fetch_sub(1, Ordering::SeqCst);
                    }
                }
                let _open = Open(fake.open.clone());
                while let Some(Ok(batch)) = inbound.next().await {
                    fake.batch_sizes.lock().unwrap().push(batch.requests.len());
                    for (id, req) in batch.request_ids.iter().zip(batch.requests).rev() {
                        let key = match req.cmd {
                            Some(BatchCmd::Get(get)) => get.key,
                            _ => panic!("unexpected command"),
                        };
                        let value = match key.as_slice() {
                            b"slow" => continue,
                            b"drop" => {
                                let _ = tx.unbounded_send(Err(Status::unavailable("dropped")));
                                return;
                            }
                            b"exhaust" => {
                                let _ = tx.unbounded_send(Err(Status::resource_exhausted(
                                    "message too large",
                                )));
                                return;
                            }
                            b"big" => vec![7; BIG],
                            b"stream" => stream_no.to_string().into_bytes(),
                            _ => key,
                        };
                        let resp = BatchCommandsResponse {
                            responses: vec![batch_commands_response::Response {
                                cmd: Some(BatchRespCmd::Get(kvrpcpb::GetResponse {
                                    value,
                                    ..Default::default()
                                })),
                            }],
                            request_ids: vec![*id],
                            ..Default::default()
                        };
                        if tx.unbounded_send(Ok(resp)).is_err() {
                            return;
                        }
                    }
                }
            });
            Box::pin(async move { Ok(tonic::Response::new(Box::pin(rx) as RespStream)) })
        }
    }

    impl<B> Service<http::Request<B>> for FakeTikv
    where
        B: Body + Send + 'static,
        B::Error: Into<StdError> + Send + 'static,
    {
        type Response = http::Response<tonic::body::BoxBody>;
        type Error = Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: http::Request<B>) -> Self::Future {
            let path = req.uri().path().to_owned();
            self.paths.lock().unwrap().push(path.clone());
            let info = req
                .extensions()
                .get::<tonic::transport::server::TcpConnectInfo>();
            self.peers
                .lock()
                .unwrap()
                .extend(info.and_then(|info| info.remote_addr()));
            let fake = self.clone();
            Box::pin(async move {
                if path == "/tikvpb.Tikv/BatchCommands" {
                    Ok(
                        tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                            .streaming(Batch(fake), req)
                            .await,
                    )
                } else {
                    Ok(Status::unimplemented(path).into_http())
                }
            })
        }
    }

    async fn start_fake(fake: FakeTikv) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let incoming = TcpIncoming::from_listener(listener, true, None).unwrap();
        tokio::spawn(
            Server::builder()
                .add_service(fake)
                .serve_with_incoming(incoming),
        );
        format!("127.0.0.1:{}", addr.port())
    }

    async fn connect(addr: &str, max_decoding: usize) -> super::super::client::KvRpcClient {
        TikvConnect::new(
            Arc::new(SecurityManager::default()),
            Duration::from_secs(10),
            max_decoding,
        )
        .connect(addr)
        .await
        .unwrap()
    }

    fn get(key: &str) -> kvrpcpb::GetRequest {
        kvrpcpb::GetRequest {
            key: key.as_bytes().to_vec(),
            ..Default::default()
        }
    }

    async fn value_of(client: &impl KvClient, req: &dyn Request) -> crate::Result<Vec<u8>> {
        let resp = client.dispatch(req).await?;
        Ok(resp.downcast::<kvrpcpb::GetResponse>().unwrap().value)
    }

    fn grpc_code(err: &Error) -> Code {
        match err {
            Error::GrpcAPI(status) => status.code(),
            other => panic!("not a gRPC status: {other:?}"),
        }
    }

    /// Counts the live allocations of at least [`HUGE`] bytes, which only the test below makes.
    struct CountHuge;

    const HUGE: usize = 33 << 20;
    static HUGE_LIVE: AtomicUsize = AtomicUsize::new(0);

    #[global_allocator]
    static GLOBAL: CountHuge = CountHuge;

    // SAFETY: passes every call on to `System`; `realloc` is the default, `alloc` + `dealloc`.
    unsafe impl std::alloc::GlobalAlloc for CountHuge {
        unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
            if layout.size() >= HUGE {
                HUGE_LIVE.fetch_add(1, Ordering::SeqCst);
            }
            unsafe { std::alloc::System.alloc(layout) }
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: std::alloc::Layout) {
            if layout.size() >= HUGE {
                HUGE_LIVE.fetch_sub(1, Ordering::SeqCst);
            }
            unsafe { std::alloc::System.dealloc(ptr, layout) }
        }
    }

    /// Answers `BatchCommands` with the given messages in small pieces, so that the server has
    /// no huge allocation of its own.
    #[derive(Clone)]
    struct RawTikv(Arc<Mutex<Option<stream_mpsc::UnboundedReceiver<Vec<u8>>>>>);

    impl NamedService for RawTikv {
        const NAME: &'static str = "tikvpb.Tikv";
    }

    impl<B: Send + 'static> Service<http::Request<B>> for RawTikv {
        type Response = http::Response<tonic::body::BoxBody>;
        type Error = Infallible;
        type Future = futures::future::Ready<Result<Self::Response, Infallible>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _: http::Request<B>) -> Self::Future {
            let pieces = self.0.lock().unwrap().take().expect("one stream");
            let body = http_body_util::StreamBody::new(
                pieces.map(|p| Ok::<_, Status>(hyper::body::Frame::data(Bytes::from(p)))),
            );
            let resp = http::Response::builder()
                .header("content-type", "application/grpc")
                .body(tonic::body::boxed(body))
                .unwrap();
            futures::future::ready(Ok(resp))
        }
    }

    fn response(value_len: usize) -> BatchCommandsResponse {
        BatchCommandsResponse {
            responses: vec![batch_commands_response::Response {
                cmd: Some(BatchRespCmd::Get(kvrpcpb::GetResponse {
                    value: vec![7; value_len],
                    ..Default::default()
                })),
            }],
            request_ids: vec![1],
            ..Default::default()
        }
    }

    /// A stream does not keep the receive buffer of a large response once later ones needed more
    /// room than it had left.
    #[tokio::test]
    async fn a_large_response_does_not_stay_in_the_receive_buffer() {
        let (pieces, rx) = stream_mpsc::unbounded();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(
            Server::builder()
                .add_service(RawTikv(Arc::new(Mutex::new(Some(rx)))))
                .serve_with_incoming(TcpIncoming::from_listener(listener, true, None).unwrap()),
        );
        // Sends the responses back to back: a piece can hold the end of one and the start of the
        // next.
        let send = |value_lens: &[usize]| -> Vec<BatchCommandsResponse> {
            let resps: Vec<_> = value_lens.iter().map(|len| response(*len)).collect();
            let mut bytes = Vec::new();
            for resp in &resps {
                bytes.push(0);
                bytes.extend((resp.encoded_len() as u32).to_be_bytes());
                resp.encode(&mut bytes).unwrap();
            }
            for piece in bytes.chunks(16 << 10) {
                pieces.unbounded_send(piece.to_vec()).unwrap();
            }
            resps
        };

        let channel = Channel::from_shared(format!("http://{addr}")).unwrap();
        let mut grpc =
            BatchGrpc::new(channel.connect().await.unwrap()).max_decoding_message_size(usize::MAX);
        let (_requests, rx) = stream_mpsc::unbounded();
        let mut stream = batch_commands(&mut grpc, rx).await.unwrap().into_inner();
        let mut exchange = async |value_lens: &[usize]| {
            for sent in send(value_lens) {
                assert!(stream.message().await.unwrap() == Some(sent));
            }
            HUGE_LIVE.load(Ordering::SeqCst)
        };
        // The buffer has some room left after a huge response: about one piece, or as much again
        // when the start of the next response made it grow. The responses that follow use it
        // first, then the buffer must go.
        for (huge, following) in [
            (&[HUGE][..], 16),
            (&[HUGE, HUGE], 16),
            (&[HUGE, 10], HUGE / 1000),
        ] {
            assert_eq!(exchange(huge).await, 1, "huge buffers after {huge:?}");
            for _ in 0..following {
                exchange(&[1100]).await;
            }
            assert_eq!(exchange(&[10]).await, 0, "huge buffers left by {huge:?}");
        }
    }

    /// A malformed large response fails with the status of a malformed small one.
    #[tokio::test]
    async fn a_malformed_response_is_an_internal_error() {
        for len in [10, LARGE_RESPONSE] {
            let mut frame = vec![0];
            frame.extend((len as u32).to_be_bytes());
            frame.extend(vec![0xff; len]);
            let body = http_body_util::Full::new(Bytes::from(frame));
            let mut stream = tonic::Streaming::new_response(
                BatchCommandsDecoder::default(),
                body,
                http::StatusCode::OK,
                None,
                None,
            );
            let err = stream.message().await.unwrap_err();
            assert_eq!(
                (err.code(), err.message()),
                (
                    Code::Internal,
                    "failed to decode Protobuf message: invalid varint"
                )
            );
        }
    }

    /// Concurrent requests share batches and each caller gets its own response, though the
    /// responses come back out of order.
    #[tokio::test]
    async fn concurrent_requests_are_batched_and_demultiplexed() {
        let fake = FakeTikv::default();
        let addr = start_fake(fake.clone()).await;
        let client = connect(&addr, usize::MAX).await;
        let calls = (0..64).map(|i| {
            let client = client.clone();
            async move {
                let key = format!("k{i}");
                assert_eq!(
                    value_of(&client, &get(&key)).await.unwrap(),
                    key.into_bytes()
                );
            }
        });
        futures::future::join_all(calls).await;
        let sizes = fake.batch_sizes.lock().unwrap().clone();
        assert_eq!(sizes.iter().sum::<usize>(), 64);
        assert!(sizes.len() < 64, "no batching: {sizes:?}");
        assert!(sizes.iter().all(|n| *n <= 128));
        assert_eq!(fake.streams.load(Ordering::SeqCst), 1);
        // Only the stream: no unary call.
        assert!(fake
            .paths
            .lock()
            .unwrap()
            .iter()
            .all(|p| p == "/tikvpb.Tikv/BatchCommands"));
    }

    /// With enough requests, a short wait for more ends when the queue stays empty, long before
    /// its time is up; each request that arrives starts the count again. With fewer, it goes on.
    #[test]
    fn a_short_wait_ends_when_the_queue_stays_empty() {
        let (tx, rx) = mpsc::channel(8);
        let mut send_loop = SendLoop {
            rx,
            clients: Arc::new([]),
            builder: Builder::new(128),
            index: 0,
            load: Arc::default(),
            metrics: Arc::new(crate::metrics::BatchMetrics::new("test")),
            cfg: BatchConfig::default(),
        };
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        // Polls until the wait ends, with a request before each poll in `arrivals`. The last
        // poll is the second look for requests beyond the wanted number.
        let mut polls = |stop_early, queued: usize, arrivals: &[usize]| {
            send_loop.builder.reset();
            for _ in 0..queued {
                send_loop.builder.push(entry(Instant::now()).0);
            }
            let max_wait = Duration::from_micros(999);
            let mut wait = Box::pin(send_loop.fetch_more_pending(128, 100, max_wait, stop_early));
            let mut polls = 0;
            loop {
                if arrivals.contains(&polls) {
                    tx.try_send(entry(Instant::now()).0).ok().unwrap();
                }
                polls += 1;
                if std::future::Future::poll(wait.as_mut(), &mut cx).is_ready() {
                    break;
                }
            }
            drop(wait);
            (polls, send_loop.builder.len())
        };
        // Tried again if this thread stopped for so long that the time was up first.
        let mut check = |arrivals: &[usize], expected| {
            let expected = (expected, ENOUGH_REQUESTS + arrivals.len());
            let seen: Vec<_> = (0..20)
                .map(|_| polls(true, ENOUGH_REQUESTS, arrivals))
                .collect();
            assert!(seen.contains(&expected), "{expected:?} not in {seen:?}");
        };
        check(&[], MAX_EMPTY_POLLS + 2);
        check(&[0], MAX_EMPTY_POLLS + 2);
        check(&[10, 30], 30 + MAX_EMPTY_POLLS + 2);

        // With fewer requests, or when TiKV is overloaded, it waits the whole time.
        for (stop_early, queued) in [(true, ENOUGH_REQUESTS - 1), (false, ENOUGH_REQUESTS)] {
            let start = Instant::now();
            polls(stop_early, queued, &[]);
            assert!(start.elapsed() >= Duration::from_micros(999));
        }
    }

    /// The two waits of a request share one deadline, and the error tells which one it was. A
    /// connection that is closed fails a request in either of them.
    #[tokio::test]
    async fn a_request_waits_for_the_queue_and_for_its_answer_until_one_deadline() {
        let (tx, mut rx) = mpsc::channel(1);
        let conn = BatchConn {
            tx,
            _closed: watch::channel(()).0,
        };
        let conn = Arc::new(conn);
        let send = |ms| {
            let conn = conn.clone();
            let cmd = kvrpcpb::GetRequest::default()
                .encoded_batch_cmd(Duration::ZERO)
                .unwrap()
                .0;
            tokio::spawn(async move {
                let start = tokio::time::Instant::now();
                let timeout = Duration::from_millis(ms);
                let err = conn.send_with_batch_len(cmd, timeout).await.err().unwrap();
                (err, start.elapsed().as_millis() as u64)
            })
        };

        // Nobody takes requests: the first one is in the queue, the second one waits for room.
        let (first, second) = (send(50), send(70));
        let (err, ms) = first.await.unwrap();
        assert!(err.message().contains("wait recvLoop timeout"), "{err}");
        assert!(ms >= 50, "{ms}");
        let (err, ms) = second.await.unwrap();
        assert_eq!(err.message(), "wait sendLoop");
        assert!(ms >= 70, "{ms}");

        // Waits 500 ms for room, then only the rest of its time for the answer.
        let late = send(1000);
        tokio::time::sleep(Duration::from_millis(500)).await;
        let _taken = (rx.recv().await.unwrap(), rx.recv().await.unwrap());
        let (err, ms) = late.await.unwrap();
        assert!(err.message().contains("wait recvLoop timeout"), "{err}");
        assert!((1000..1450).contains(&ms), "{ms}");

        let (queued, waiting) = (send(10_000), send(10_000));
        tokio::time::sleep(Duration::from_millis(40)).await;
        drop(rx);
        for request in [queued, waiting, send(10_000)] {
            let (err, _) = request.await.unwrap();
            assert_eq!(err.message(), "batchConn closed");
        }
    }

    #[test]
    fn a_batch_goes_to_the_least_loaded_connection() {
        let next = |last, load: &[i64]| least_loaded(load.len(), last, |i| (false, load[i]));
        // Equal load: in turn.
        assert_eq!(next(0, &[0, 0, 0]), 1);
        assert_eq!(next(2, &[5, 5, 5]), 0);
        // Of the least loaded ones, the first after the last one used.
        assert_eq!(next(1, &[3, 3, 9, 3]), 3);
        assert_eq!(next(3, &[3, 3, 9, 3]), 0);
        assert_eq!(next(0, &[1, 7, 4, 2]), 0);
        assert_eq!(next(0, &[8]), 0);
    }

    #[test]
    fn a_connection_that_failed_just_now_comes_last() {
        let failed = LastFailure::new();
        assert!(!failed.is_recent());
        failed.record();
        assert!(failed.is_recent());
        let next = |last, load: &[(bool, i64)]| least_loaded(load.len(), last, |i| load[i]);
        assert_eq!(next(0, &[(false, 7), (true, 0), (false, 9)]), 0);
        // All failed (the store restarted): the load decides again.
        assert_eq!(next(0, &[(true, 7), (true, 0), (true, 9)]), 1);
        std::thread::sleep(LastFailure::RECENT + Duration::from_millis(20));
        assert!(!failed.is_recent());
        assert_eq!(failed.at.load(Ordering::Relaxed), 0);
    }

    /// A request without an answer fails at its deadline (client-go "wait recvLoop timeout"),
    /// and the stream keeps serving others; so does a caller that gave up on its own.
    #[tokio::test]
    async fn a_request_times_out_and_the_stream_stays_usable() {
        let fake = FakeTikv::default();
        let addr = start_fake(fake.clone()).await;
        let client = connect(&addr, usize::MAX).await;
        let mut slow = get("slow");
        slow.set_max_execution_duration(Duration::from_millis(100));
        let start = Instant::now();
        let err = value_of(&client, &slow).await.unwrap_err();
        assert_eq!(grpc_code(&err), Code::DeadlineExceeded);
        assert!(format!("{err:?}").contains("wait recvLoop timeout"));
        assert!(start.elapsed() < Duration::from_secs(5));

        // A caller that is dropped while waiting.
        let gave_up =
            tokio::time::timeout(Duration::from_millis(50), value_of(&client, &get("slow"))).await;
        assert!(gave_up.is_err());

        assert_eq!(value_of(&client, &get("a")).await.unwrap(), b"a");
        assert_eq!(fake.streams.load(Ordering::SeqCst), 1);
    }

    /// A connection whose stream failed has nothing in flight. It is not the first choice because
    /// of that: one that answers and fails, again and again, would get most of the requests.
    #[tokio::test]
    async fn a_failed_connection_is_avoided_while_another_works() {
        let fake = FakeTikv::default();
        let addr = start_fake(fake.clone()).await;
        let client = TikvConnect::new(
            Arc::new(SecurityManager::default()),
            Duration::from_secs(10),
            usize::MAX,
        )
        .with_connection_count(2)
        .connect(&addr)
        .await
        .unwrap();
        let mut used = std::collections::BTreeSet::new();
        for _ in 0..2 {
            used.insert(value_of(&client, &get("stream")).await.unwrap());
        }
        assert_eq!(used.len(), 2, "both connections are in use");
        value_of(&client, &get("drop")).await.unwrap_err();
        // The failed connection has a new stream.
        while fake.streams.load(Ordering::SeqCst) < 3 {
            tokio::task::yield_now().await;
        }
        for _ in 0..6 {
            let stream = value_of(&client, &get("stream")).await.unwrap();
            assert!(used.contains(&stream), "stream {stream:?} just failed");
        }
    }

    /// When the stream fails, every request in flight on it fails at once with the stream's
    /// error (client-go `failPendingRequests`), and the stream is recreated for the next ones.
    #[tokio::test]
    async fn a_failed_stream_fails_pending_requests_and_is_recreated() {
        let fake = FakeTikv::default();
        let addr = start_fake(fake.clone()).await;
        let client = connect(&addr, usize::MAX).await;
        let waiting = {
            let client = client.clone();
            tokio::spawn(async move { value_of(&client, &get("slow")).await })
        };
        // Let the slow request reach the server first.
        while fake.batch_sizes.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        let start = Instant::now();
        let err = value_of(&client, &get("drop")).await.unwrap_err();
        assert_eq!(grpc_code(&err), Code::Unavailable);
        let err = waiting.await.unwrap().unwrap_err();
        assert_eq!(grpc_code(&err), Code::Unavailable, "{err:?}");
        assert!(start.elapsed() < Duration::from_secs(5));

        assert_eq!(value_of(&client, &get("b")).await.unwrap(), b"b");
        assert_eq!(fake.streams.load(Ordering::SeqCst), 2);
    }

    /// Requests that client-go never batches are unary RPCs, also with batching on.
    #[tokio::test]
    async fn unbatched_requests_use_unary_rpcs() {
        let fake = FakeTikv::default();
        let addr = start_fake(fake.clone()).await;
        let client = connect(&addr, usize::MAX).await;
        let err = client
            .dispatch(&kvrpcpb::RawGetKeyTtlRequest::default())
            .await
            .unwrap_err();
        assert_eq!(grpc_code(&err), Code::Unimplemented);
        assert_eq!(
            fake.paths.lock().unwrap().clone(),
            ["/tikvpb.Tikv/RawGetKeyTTL"]
        );
    }

    /// No receive limit on the stream either (client-go `MaxRecvMsgSize`); an explicit limit
    /// fails the stream, and with it the request.
    #[tokio::test]
    async fn batch_responses_over_4_mib() {
        let fake = FakeTikv::default();
        let addr = start_fake(fake.clone()).await;
        let client = connect(&addr, usize::MAX).await;
        assert_eq!(value_of(&client, &get("big")).await.unwrap().len(), BIG);

        let limited = connect(&addr, 4 * 1024 * 1024).await;
        let err = value_of(&limited, &get("big")).await.unwrap_err();
        // The stream fails, and with it the request, as a connection-level failure.
        assert_eq!(grpc_code(&err), Code::Unavailable, "{err:?}");
        assert!(format!("{err:?}").contains("OutOfRange"), "{err:?}");
    }

    /// A stream that ends with a status about one message (`ResourceExhausted`) fails the other
    /// requests in flight on it as a connection failure, which the retry logic retries on
    /// another replica after invalidating the store, as client-go's `onSendFail` does.
    #[tokio::test]
    async fn requests_on_a_failed_stream_are_retried_as_connection_failures() {
        let fake = FakeTikv::default();
        let addr = start_fake(fake.clone()).await;
        let client = connect(&addr, usize::MAX).await;
        let waiting = {
            let client = client.clone();
            tokio::spawn(async move { value_of(&client, &get("slow")).await })
        };
        while fake.batch_sizes.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        let err = value_of(&client, &get("exhaust")).await.unwrap_err();
        assert_eq!(grpc_code(&err), Code::Unavailable, "{err:?}");
        let err = waiting.await.unwrap().unwrap_err();
        assert_eq!(grpc_code(&err), Code::Unavailable, "{err:?}");
        assert!(format!("{err:?}").contains("ResourceExhausted"), "{err:?}");
        assert!(matches!(
            crate::request::plan::grpc_error_action(&err),
            crate::request::plan::GrpcErrorAction::TryNextPeerAndInvalidate
        ));
        // A request's own timeout is still a deadline, not a connection failure.
        let mut slow = get("slow");
        slow.set_max_execution_duration(Duration::from_millis(50));
        let err = value_of(&client, &slow).await.unwrap_err();
        assert_eq!(grpc_code(&err), Code::DeadlineExceeded);
    }

    /// Dropping the last handle stops the store's tasks and closes its streams.
    #[tokio::test]
    async fn dropping_the_client_closes_the_stream() {
        let fake = FakeTikv::default();
        let addr = start_fake(fake.clone()).await;
        let client = connect(&addr, usize::MAX).await;
        assert_eq!(value_of(&client, &get("a")).await.unwrap(), b"a");
        let conn = Arc::downgrade(client.batch.as_ref().unwrap());
        assert_eq!(fake.open.load(Ordering::SeqCst), 1);
        drop(client);
        assert!(conn.upgrade().is_none());
        // The server sees the stream end.
        tokio::time::timeout(Duration::from_secs(5), async {
            while fake.open.load(Ordering::SeqCst) != 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the stream is closed");
    }

    /// Many callers on several threads over several connections: every caller gets its own
    /// answer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn many_callers_over_several_connections() {
        let fake = FakeTikv::default();
        let addr = start_fake(fake.clone()).await;
        let client = TikvConnect::new(
            Arc::new(SecurityManager::default()),
            Duration::from_secs(10),
            usize::MAX,
        )
        .with_connection_count(4)
        .connect(&addr)
        .await
        .unwrap();
        let tasks: Vec<_> = (0..32)
            .map(|t| {
                let client = client.clone();
                tokio::spawn(async move {
                    for i in 0..200 {
                        let key = format!("t{t}-{i}");
                        assert_eq!(
                            value_of(&client, &get(&key)).await.unwrap(),
                            key.into_bytes()
                        );
                    }
                })
            })
            .collect();
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(
            fake.batch_sizes.lock().unwrap().iter().sum::<usize>(),
            32 * 200
        );
        assert!(fake.streams.load(Ordering::SeqCst) <= 4);
    }

    /// With request runtimes, a connection's tasks run on the first runtime that uses it, a
    /// request takes the connection of the runtime it is sent from, and the number of
    /// connections stays the same.
    #[test]
    fn requests_use_the_connection_of_their_runtime() {
        let one_worker = || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .unwrap()
        };
        let others = one_worker();
        let fake = FakeTikv::default();
        let addr = others
            .block_on(others.spawn(start_fake(fake.clone())))
            .unwrap();
        let sessions: Vec<_> = (0..4).map(|_| one_worker()).collect();
        let connect = TikvConnect::new(
            Arc::new(SecurityManager::default()),
            Duration::from_secs(10),
            usize::MAX,
        )
        .with_connection_count(2);
        let handles = || sessions.iter().map(|rt| rt.handle().clone()).collect();
        assert!(!connect.set_request_runtimes(Vec::new()));
        assert!(connect.set_request_runtimes(handles()));
        assert!(!connect.set_request_runtimes(handles()));
        let client = others
            .block_on(others.spawn(async move { connect.connect(&addr).await }))
            .unwrap()
            .unwrap();
        // Blocks the only worker thread of `rt` until the sender is dropped.
        let block = |rt: &tokio::runtime::Runtime| {
            let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            rt.spawn(async move {
                started_tx.send(()).unwrap();
                let _ = release_rx.recv();
            });
            started_rx.recv().unwrap();
            release_tx
        };
        let answered = |rt: &tokio::runtime::Runtime, wait: Duration| {
            let client = client.clone();
            others
                .block_on(rt.spawn(async move {
                    tokio::time::timeout(wait, value_of(&client, &get("a"))).await
                }))
                .unwrap()
                .is_ok_and(|v| v.unwrap() == b"a")
        };
        let long = Duration::from_secs(10);
        for rt in sessions.iter().chain([&others]) {
            assert!(answered(rt, long));
        }
        // Runtimes 0 and 1 share the connection of runtime 0, 2 and 3 that of runtime 2.
        let first = block(&sessions[0]);
        assert!(!answered(&sessions[1], Duration::from_millis(300)));
        assert!(answered(&sessions[2], long));
        assert!(answered(&sessions[3], long));
        drop(first);
        assert!(answered(&sessions[1], long));
        // A runtime that only uses a connection holds up nobody else.
        let _second = block(&sessions[1]);
        assert!(answered(&sessions[0], long));
        // Two streams for the sessions, at most one more per connection for the others.
        assert!((3..=4).contains(&fake.streams.load(Ordering::SeqCst)));
        assert_eq!(fake.peers.lock().unwrap().len(), 2);
    }

    /// A TiFlash store never gets a batch client (client-go enables batching only for TiKV,
    /// internal/client/client.go:586-589): a coprocessor request to it is a unary RPC.
    #[tokio::test]
    async fn tiflash_stores_are_not_batched() {
        let fake = FakeTikv::default();
        let addr = start_fake(fake.clone()).await;
        for store_type in [StoreType::TiFlash, StoreType::TiFlashCompute] {
            let client = TikvConnect::new(
                Arc::new(SecurityManager::default()),
                Duration::from_secs(10),
                usize::MAX,
            )
            .connect_store(&addr, store_type)
            .await
            .unwrap();
            assert!(client.batch.is_none());
            let cop = crate::transaction::coprocessor::CoprocessorRpc {
                inner: Default::default(),
                timeout: Duration::from_secs(1),
            };
            let err = client.dispatch(&cop).await.unwrap_err();
            assert_eq!(grpc_code(&err), Code::Unimplemented);
        }
        assert_eq!(
            fake.paths.lock().unwrap().clone(),
            ["/tikvpb.Tikv/Coprocessor", "/tikvpb.Tikv/Coprocessor"]
        );
        assert_eq!(fake.streams.load(Ordering::SeqCst), 0);
        // The same request to a TiKV store goes through the stream.
        let client = connect(&addr, usize::MAX).await;
        assert!(client.batch.is_some());
    }
    /// Opens a store connection from a task on `opener`, blocks the only worker thread of
    /// `opener`, then sends a request on that connection from `caller` and returns whether it
    /// got its response within `wait`.
    fn request_with_blocked_opener(
        connection_runtime: Option<&tokio::runtime::Handle>,
        caller: &tokio::runtime::Runtime,
        addr: &str,
        wait: Duration,
    ) -> bool {
        let opener = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let connect = Arc::new(TikvConnect::new(
            Arc::new(SecurityManager::default()),
            Duration::from_secs(10),
            usize::MAX,
        ));
        let cache = Arc::new(tokio::sync::RwLock::new(HashMap::new()));
        let connection_runtime = connection_runtime.cloned();
        let addr = addr.to_owned();
        let client = caller
            .block_on(opener.spawn(async move {
                crate::pd::kv_client_of_type_with(
                    &connect,
                    &cache,
                    connection_runtime.as_ref(),
                    &addr,
                    StoreType::TiKV,
                )
                .await
                .unwrap()
            }))
            .unwrap();
        // A task that holds the opener's only worker thread until released, as a session
        // does that blocks its thread.
        let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        opener.spawn(async move {
            started_tx.send(()).unwrap();
            let _ = release_rx.recv();
        });
        started_rx.recv().unwrap();
        let answered = caller.block_on(async {
            matches!(
                tokio::time::timeout(wait, value_of(client.as_ref(), &get("a"))).await,
                Ok(Ok(v)) if v == b"a"
            )
        });
        drop(release_tx);
        opener.shutdown_background();
        answered
    }

    /// A store connection opened with a connection runtime runs its tasks (the channel's
    /// connection driver and buffer, the `BatchCommands` send and receive loops) there, so
    /// requests from other runtimes do not depend on the threads of the runtime that opened
    /// it. Without one they do: the request waits until those threads are free.
    #[test]
    fn store_connection_tasks_run_on_the_connection_runtime() {
        let connection = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let addr = connection.block_on(start_fake(FakeTikv::default()));
        let caller = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        assert!(
            !request_with_blocked_opener(None, &caller, &addr, Duration::from_millis(300)),
            "without a connection runtime the request should need the opener's threads"
        );
        assert!(
            request_with_blocked_opener(
                Some(connection.handle()),
                &caller,
                &addr,
                Duration::from_secs(10)
            ),
            "the request needed the threads of the runtime that opened the connection"
        );
    }

    /// The receive loop's guard fails the waiting requests when the loop ends, also by a
    /// panic (simulated here by dropping the guard).
    #[tokio::test]
    async fn waiting_requests_fail_when_the_receive_loop_ends() {
        let (_closed_tx, closed) = watch::channel(());
        let client = BatchCommandsClient {
            target: "nowhere".to_owned(),
            grpc: BatchGrpc::new(Channel::from_static("http://127.0.0.1:1").connect_lazy()),
            state: Mutex::new(StreamState::default()),
            batched: Mutex::new(HashMap::new()),
            sent: AtomicI64::new(1),
            last_failure: LastFailure::new(),
            limit: i64::MAX,
            tikv_load: Arc::new(AtomicU64::new(0)),
            track_load: false,
            closed,
        };
        let (res, rx) = oneshot::channel();
        client.batched.lock().unwrap().insert(7, res);
        let unwinding = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = PendingGuard(&client);
            panic!("in the receive loop");
        }));
        assert!(unwinding.is_err());
        let err = rx.await.unwrap().unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert_eq!(client.sent.load(Ordering::Relaxed), 0);
    }
    /// A lock poisoned by a panic elsewhere (here: a thread that panics while holding the
    /// `batched` map) neither makes the guard panic again while unwinding, which would abort
    /// the process, nor strands the waiting requests.
    #[tokio::test]
    async fn a_poisoned_lock_does_not_abort_and_waiting_requests_still_fail() {
        let (_closed_tx, closed) = watch::channel(());
        let client = Arc::new(BatchCommandsClient {
            target: "nowhere".to_owned(),
            grpc: BatchGrpc::new(Channel::from_static("http://127.0.0.1:1").connect_lazy()),
            state: Mutex::new(StreamState::default()),
            batched: Mutex::new(HashMap::new()),
            sent: AtomicI64::new(1),
            last_failure: LastFailure::new(),
            limit: i64::MAX,
            tikv_load: Arc::new(AtomicU64::new(0)),
            track_load: false,
            closed,
        });
        let (res, rx) = oneshot::channel();
        client.batched.lock().unwrap().insert(7, res);
        // Poison both locks.
        for poison in [0, 1] {
            let c = client.clone();
            let _ = std::thread::spawn(move || {
                let _held = (poison == 0).then(|| c.batched.lock().unwrap());
                let _state = (poison == 1).then(|| c.state.lock().unwrap());
                panic!("panic while holding the lock");
            })
            .join();
        }
        assert!(client.batched.is_poisoned() && client.state.is_poisoned());
        // The guard drops while unwinding from another panic: no double panic.
        let unwinding = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = PendingGuard(&client);
            panic!("in the receive loop");
        }));
        assert!(unwinding.is_err());
        let err = rx.await.unwrap().unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        // The loops' other uses of the locks keep working too.
        client.fail_requests_by_ids(&Status::unavailable("x"), &[1, 2]);
        client.on_response(BatchCommandsResponse::default());
        assert!(
            !client
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .recreating
        );
    }

    #[test]
    fn request_ids_display_matches_go_compact_slice() {
        assert_eq!(RequestIdsDisplay(&[]).to_string(), "[]");
        assert_eq!(RequestIdsDisplay(&[7]).to_string(), "[7]");
        assert_eq!(RequestIdsDisplay(&[1, 2, 3]).to_string(), "[1,2,3]");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn batch_commands_failpoints_exercise_stream_loss_and_reopen_recovery() {
        let scenario = fail::FailScenario::setup();
        let fake = FakeTikv::default();
        let addr = start_fake(fake.clone()).await;
        let open_error = format!("batch-commands-open-error@{addr}");
        let recv_error = format!("batch-commands-recv-error@{addr}");
        let client = connect(&addr, usize::MAX).await;

        // Warm up the first BatchCommands stream.
        assert_eq!(value_of(&client, &get("warm")).await.unwrap(), b"warm");
        assert_eq!(fake.streams.load(Ordering::SeqCst), 1);

        // 1. Mid-flight recv error fails pending request with Unavailable and recreates stream.
        fail::cfg(&recv_error, "1*return").unwrap();
        let err = value_of(&client, &get("drop-once")).await.unwrap_err();
        assert_eq!(grpc_code(&err), Code::Unavailable, "{err:?}");
        assert!(format!("{err:?}").contains("batch-commands-recv-error"));

        // Next call succeeds on the recreated stream.
        assert_eq!(
            value_of(&client, &get("after-recv-err")).await.unwrap(),
            b"after-recv-err"
        );
        assert_eq!(fake.streams.load(Ordering::SeqCst), 2);

        // 2. Drop stream and fail the next 2 open attempts (exercising recreate backoff),
        // then verify subsequent request succeeds once the 3rd open attempt passes.
        fail::cfg(&open_error, "2*return").unwrap();
        fail::cfg(&recv_error, "1*return").unwrap();
        let err = value_of(&client, &get("drop-and-reopen"))
            .await
            .unwrap_err();
        assert_eq!(grpc_code(&err), Code::Unavailable, "{err:?}");

        // Poll briefly while recv_loop retries past the 2 injected open failures.
        let mut recovered = false;
        for _ in 0..20 {
            if let Ok(v) = value_of(&client, &get("recovered")).await {
                assert_eq!(v, b"recovered");
                recovered = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            recovered,
            "BatchCommands stream did not recover after open errors"
        );
        assert_eq!(fake.streams.load(Ordering::SeqCst), 3);

        scenario.teardown();
    }

    #[tokio::test]
    async fn rpc_trace_observer_captures_batch_commands_resp_type_and_batch_len() {
        use crate::mock::MockPdClient;
        use crate::proto::metapb;
        use crate::request::Keyspace;
        use crate::request::Plan;
        use crate::request::PlanBuilder;
        use crate::store::RegionStore;
        use crate::RegionWithLeader;

        let fake = FakeTikv::default();
        let addr = start_fake(fake.clone()).await;
        let kv_client = Arc::new(connect(&addr, usize::MAX).await);

        let region = RegionWithLeader::new(
            metapb::Region {
                id: 77,
                region_epoch: Some(metapb::RegionEpoch {
                    conf_ver: 1,
                    version: 1,
                }),
                ..Default::default()
            },
            Some(metapb::Peer {
                id: 1,
                store_id: 1,
                ..Default::default()
            }),
        );
        let store = RegionStore::new(region.clone(), kv_client.clone()).with_store(Arc::new(
            metapb::Store {
                id: 1,
                address: addr.clone(),
                ..Default::default()
            },
        ));
        let pd = Arc::new(MockPdClient::default());

        let events = Arc::new(Mutex::new(Vec::<crate::RpcTraceEvent>::new()));
        let hook = Arc::clone(&events);
        let observer = crate::RpcTraceObserver::new(move |ev: &crate::RpcTraceEvent| {
            hook.lock().unwrap().push(ev.clone());
        });

        let plan = PlanBuilder::new(pd, Keyspace::Disable, get("trace-batch"))
            .rpc_trace_observer(Some(observer))
            .single_region_with_store(store)
            .await
            .unwrap()
            .plan();
        let resp = plan.execute().await.unwrap();
        assert_eq!(resp.value, b"trace-batch");

        let recorded = events.lock().unwrap().clone();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].region_id, 77);
        assert_eq!(recorded[0].store_addr, addr);
        assert_eq!(recorded[0].cmd_type, "Get");
        assert_eq!(
            recorded[0].batch_receive,
            Some(("*tikvpb.BatchCommandsResponse_Response_Get", 1))
        );
    }
}
