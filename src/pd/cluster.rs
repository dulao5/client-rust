// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use async_trait::async_trait;
use futures::stream::FuturesUnordered;
use futures::StreamExt;
use log::error;
use log::info;
use log::warn;
use tonic::transport::Channel;
use tonic::IntoRequest;
use tonic::Request;

use super::timestamp::TimestampOracle;
use crate::internal_err;
use crate::proto::keyspacepb;
use crate::proto::meta_storagepb;
use crate::proto::pdpb;
use crate::proto::resource_manager;
use crate::util::log::GoDuration;
use crate::Error;
use crate::Result;
use crate::SecurityManager;
use crate::Timestamp;

/// Maps `tonic::Code` to Go `google.golang.org/grpc/codes.Code.String()` so gRPC error texts
/// (`rpc error: code = <Code> desc = <msg>`) match Go `pd/client` byte-for-byte.
fn grpc_code_name(code: tonic::Code) -> &'static str {
    match code {
        tonic::Code::Ok => "OK",
        tonic::Code::Cancelled => "Canceled",
        tonic::Code::Unknown => "Unknown",
        tonic::Code::InvalidArgument => "InvalidArgument",
        tonic::Code::DeadlineExceeded => "DeadlineExceeded",
        tonic::Code::NotFound => "NotFound",
        tonic::Code::AlreadyExists => "AlreadyExists",
        tonic::Code::PermissionDenied => "PermissionDenied",
        tonic::Code::ResourceExhausted => "ResourceExhausted",
        tonic::Code::FailedPrecondition => "FailedPrecondition",
        tonic::Code::Aborted => "Aborted",
        tonic::Code::OutOfRange => "OutOfRange",
        tonic::Code::Unimplemented => "Unimplemented",
        tonic::Code::Internal => "Internal",
        tonic::Code::Unavailable => "Unavailable",
        tonic::Code::DataLoss => "DataLoss",
        tonic::Code::Unauthenticated => "Unauthenticated",
    }
}

/// Computes the etcd/MetaStorage exclusive prefix upper bound for `key`
/// (`pd/client/meta_storage_client.go:41-52`).
// go: pd/client getPrefix L1
pub fn meta_storage_prefix_end(key: &[u8]) -> Vec<u8> {
    let mut end = key.to_vec();
    for i in (0..end.len()).rev() {
        if end[i] < 0xff {
            end[i] += 1;
            end.truncate(i + 1);
            return end;
        }
    }
    vec![0]
}

/// A PD cluster.
pub struct Cluster {
    id: u64,
    client: pdpb::pd_client::PdClient<Channel>,
    keyspace_client: keyspacepb::keyspace_client::KeyspaceClient<Channel>,
    resource_manager_client:
        resource_manager::resource_manager_client::ResourceManagerClient<Channel>,
    meta_storage_client: meta_storagepb::meta_storage_client::MetaStorageClient<Channel>,
    members: std::sync::RwLock<pdpb::GetMembersResponse>,
    tso: TimestampOracle,
}

macro_rules! pd_request {
    ($cluster_id:expr, $type:ty) => {{
        let mut request = <$type>::default();
        let mut header = pdpb::RequestHeader::default();
        header.cluster_id = $cluster_id;
        request.header = Some(header);
        request
    }};
}

// These methods make a single attempt to make a request.
impl Cluster {
    /// Return the PD cluster ID captured during the initial handshake.
    pub fn id(&self) -> u64 {
        self.id
    }

    /// Return PD member client URLs ordered with the current leader first, followed by other
    /// cluster members (deduplicated, preserving order).
    pub(crate) fn http_urls(&self) -> Vec<String> {
        let members = self.members.read().unwrap_or_else(|e| e.into_inner());
        let mut urls = Vec::new();
        let mut seen = HashSet::new();
        if let Some(leader) = &members.leader {
            for url in &leader.client_urls {
                if !url.is_empty() && seen.insert(url.clone()) {
                    urls.push(url.clone());
                }
            }
        }
        for member in &members.members {
            for url in &member.client_urls {
                if !url.is_empty() && seen.insert(url.clone()) {
                    urls.push(url.clone());
                }
            }
        }
        urls
    }

    pub(crate) fn is_tso_closed(&self) -> bool {
        self.tso.is_closed()
    }

    fn current_leader_matches(&self, resp: &pdpb::GetMembersResponse) -> bool {
        let current = self.members.read().unwrap_or_else(|e| e.into_inner());
        match (current.leader.as_ref(), resp.leader.as_ref()) {
            (Some(cur), Some(next)) => {
                !next.client_urls.is_empty()
                    && cur.member_id == next.member_id
                    && cur.client_urls == next.client_urls
            }
            _ => false,
        }
    }

    fn update_members_in_place(&self, resp: pdpb::GetMembersResponse) {
        *self.members.write().unwrap_or_else(|e| e.into_inner()) = resp;
    }

    pub async fn get_region(
        &self,
        key: Vec<u8>,
        timeout: Duration,
    ) -> Result<pdpb::GetRegionResponse> {
        let mut req = pd_request!(self.id, pdpb::GetRegionRequest);
        req.region_key = key;
        // client-go `loadRegion` always asks for buckets (`opt.WithBuckets()`,
        // internal/locate/region_cache.go:2134).
        req.need_buckets = true;
        let mut client = self.client.clone();
        req.send(&mut client, timeout).await
    }

    pub async fn get_prev_region(
        &self,
        key: Vec<u8>,
        timeout: Duration,
    ) -> Result<pdpb::GetRegionResponse> {
        let mut req = pd_request!(self.id, pdpb::GetRegionRequest);
        req.region_key = key;
        // client-go `loadRegion` (the `searchPrev` retry) also asks for buckets.
        req.need_buckets = true;
        let mut client = self.client.clone();
        GetPrevRegionRequest(req).send(&mut client, timeout).await
    }

    pub async fn get_region_by_id(
        &self,
        id: u64,
        timeout: Duration,
    ) -> Result<pdpb::GetRegionResponse> {
        let mut req = pd_request!(self.id, pdpb::GetRegionByIdRequest);
        req.region_id = id;
        // client-go `loadRegionByID` always asks for buckets (`opt.WithBuckets()`,
        // internal/locate/region_cache.go:2196).
        req.need_buckets = true;
        let mut client = self.client.clone();
        req.send(&mut client, timeout).await
    }

    // go: pd/client pd.client.ScanRegions L2
    pub async fn scan_regions(
        &self,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
        limit: i32,
        timeout: Duration,
    ) -> Result<pdpb::ScanRegionsResponse> {
        let mut req = pd_request!(self.id, pdpb::ScanRegionsRequest);
        req.start_key = start_key;
        req.end_key = end_key;
        req.limit = limit;
        let mut client = self.client.clone();
        req.send(&mut client, timeout).await
    }

    // go: pd/client pd.client.BatchScanRegions L2
    pub async fn batch_scan_regions(
        &self,
        ranges: Vec<pdpb::KeyRange>,
        limit: i32,
        contain_all_key_range: bool,
        need_buckets: bool,
        timeout: Duration,
    ) -> Result<pdpb::BatchScanRegionsResponse> {
        let mut req = pd_request!(self.id, pdpb::BatchScanRegionsRequest);
        req.ranges = ranges;
        req.limit = limit;
        req.contain_all_key_range = contain_all_key_range;
        req.need_buckets = need_buckets;
        let mut client = self.client.clone();
        req.send(&mut client, timeout).await
    }

    pub async fn get_store(&self, id: u64, timeout: Duration) -> Result<pdpb::GetStoreResponse> {
        let mut req = pd_request!(self.id, pdpb::GetStoreRequest);
        req.store_id = id;
        let mut client = self.client.clone();
        req.send(&mut client, timeout).await
    }

    pub async fn get_all_stores(&self, timeout: Duration) -> Result<pdpb::GetAllStoresResponse> {
        self.get_all_stores_with_options(false, timeout).await
    }

    pub async fn get_all_stores_with_options(
        &self,
        exclude_tombstone: bool,
        timeout: Duration,
    ) -> Result<pdpb::GetAllStoresResponse> {
        let mut req = pd_request!(self.id, pdpb::GetAllStoresRequest);
        req.exclude_tombstone_stores = exclude_tombstone;
        let mut client = self.client.clone();
        req.send(&mut client, timeout).await
    }

    pub async fn get_members(&self, timeout: Duration) -> Result<pdpb::GetMembersResponse> {
        let req = pd_request!(self.id, pdpb::GetMembersRequest);
        let mut client = self.client.clone();
        req.send(&mut client, timeout).await
    }

    /// Fetch the active scheduling operator (if any) for `region_id` from PD.
    ///
    /// Matches Go `pd/client` (`client.go:1345-1364`): returns the raw
    /// [`pdpb::GetOperatorResponse`] without turning `header.error` (such as
    /// `"operator not found"`) into an `Err`, so callers like
    /// `CheckRegionInScattering` can inspect `desc` and `status` directly.
    // go: pd/client pd.client.GetOperator L2
    pub async fn get_operator(
        &self,
        region_id: u64,
        timeout: Duration,
    ) -> Result<pdpb::GetOperatorResponse> {
        let mut req_body = pd_request!(self.id, pdpb::GetOperatorRequest);
        req_body.region_id = region_id;
        let mut req = tonic::Request::new(req_body);
        req.set_timeout(timeout);
        let mut client = self.client.clone();
        Ok(client.get_operator(req).await?.into_inner())
    }

    pub async fn list_resource_groups(
        &self,
        timeout: Duration,
    ) -> Result<Vec<resource_manager::ResourceGroup>> {
        let mut req = tonic::Request::new(resource_manager::ListResourceGroupsRequest {
            with_ru_stats: false,
            keyspace_id: None,
        });
        req.set_timeout(timeout);
        let mut client = self.resource_manager_client.clone();
        let resp = client.list_resource_groups(req).await?.into_inner();
        if let Some(err) = resp.error {
            return Err(Error::PdClientError(err.message));
        }
        Ok(resp.groups)
    }

    // go: pd/client pd.client.GetResourceGroup L2
    pub async fn get_resource_group(
        &self,
        name: &str,
        timeout: Duration,
    ) -> Result<Option<resource_manager::ResourceGroup>> {
        let mut req = tonic::Request::new(resource_manager::GetResourceGroupRequest {
            resource_group_name: name.to_owned(),
            with_ru_stats: false,
            keyspace_id: None,
        });
        req.set_timeout(timeout);
        let mut client = self.resource_manager_client.clone();
        let resp = match client.get_resource_group(req).await {
            Ok(resp) => resp.into_inner(),
            Err(status) => {
                let cause = format!(
                    "rpc error: code = {} desc = {}",
                    grpc_code_name(status.code()),
                    status.message()
                );
                return Err(Error::ResourceGroupError {
                    name: name.to_owned(),
                    message: format!("get resource group {name} failed, {cause}"),
                });
            }
        };
        if let Some(err) = resp.error {
            return Err(Error::ResourceGroupError {
                name: name.to_owned(),
                message: format!("get resource group {name} failed, {}", err.message),
            });
        }
        Ok(resp.group)
    }

    // go: pd/client pd.client.tryResourceManagerConnect L2 (one attempt)
    /// Opens a stream for token requests by sending `request`; returns it with the answer. (PD
    /// answers the call only when it has the first request.)
    pub(super) async fn open_token_stream(
        &self,
        request: resource_manager::TokenBucketsRequest,
    ) -> Result<(TokenStream, Vec<resource_manager::TokenBucketResponse>)> {
        let (requests, rx) = futures::channel::mpsc::unbounded();
        let _ = requests.unbounded_send(request);
        let mut client = self.resource_manager_client.clone();
        let responses = client.acquire_token_buckets(rx).await?.into_inner();
        let mut stream = TokenStream {
            requests,
            responses,
        };
        let response = stream.receive().await?;
        Ok((stream, response))
    }

    // go: pd/client pd.client.Get L2
    pub async fn meta_storage_get(
        &self,
        key: Vec<u8>,
        range_end: Vec<u8>,
        timeout: Duration,
    ) -> Result<meta_storagepb::GetResponse> {
        let mut req = tonic::Request::new(meta_storagepb::GetRequest {
            header: Some(meta_storagepb::RequestHeader {
                cluster_id: self.id,
                source: String::new(),
            }),
            key,
            range_end,
            limit: 0,
            revision: 0,
        });
        req.set_timeout(timeout);
        let mut client = self.meta_storage_client.clone();
        let resp = client.get(req).await?.into_inner();
        if let Some(err) = resp.header.as_ref().and_then(|h| h.error.as_ref()) {
            return Err(Error::PdClientError(err.message.clone()));
        }
        Ok(resp)
    }

    // go: pd/client pd.client.Watch L2
    pub async fn meta_storage_watch(
        &self,
        key: Vec<u8>,
        range_end: Vec<u8>,
        start_revision: i64,
        prev_kv: bool,
    ) -> Result<tonic::Streaming<meta_storagepb::WatchResponse>> {
        let req = tonic::Request::new(meta_storagepb::WatchRequest {
            header: Some(meta_storagepb::RequestHeader {
                cluster_id: self.id,
                source: String::new(),
            }),
            key,
            range_end,
            start_revision,
            prev_kv,
        });
        let mut client = self.meta_storage_client.clone();
        Ok(client.watch(req).await?.into_inner())
    }

    pub async fn get_timestamp(&self) -> Result<Timestamp> {
        self.tso.clone().get_timestamp().await
    }

    pub async fn get_timestamp_silent(&self) -> Result<Timestamp> {
        self.tso.clone().get_timestamp_silent().await
    }

    pub async fn update_safepoint(
        &self,
        safepoint: u64,
        timeout: Duration,
    ) -> Result<pdpb::UpdateGcSafePointResponse> {
        let mut req = pd_request!(self.id, pdpb::UpdateGcSafePointRequest);
        req.safe_point = safepoint;
        let mut client = self.client.clone();
        req.send(&mut client, timeout).await
    }

    // go: pd/client pd.client.GetExternalTimestamp L2
    pub async fn get_external_timestamp(
        &self,
        timeout: Duration,
    ) -> Result<pdpb::GetExternalTimestampResponse> {
        let req = pd_request!(self.id, pdpb::GetExternalTimestampRequest);
        let mut client = self.client.clone();
        req.send(&mut client, timeout).await
    }

    pub async fn load_keyspace(
        &self,
        keyspace: &str,
        timeout: Duration,
    ) -> Result<keyspacepb::KeyspaceMeta> {
        let mut req = pd_request!(self.id, keyspacepb::LoadKeyspaceRequest);
        req.name = keyspace.to_string();
        let mut keyspace_client = self.keyspace_client.clone();
        let resp = req.send(&mut keyspace_client, timeout).await?;
        let keyspace = resp
            .keyspace
            .ok_or_else(|| Error::KeyspaceNotFound(keyspace.to_owned()))?;
        Ok(keyspace)
    }
}

/// An open `AcquireTokenBuckets` stream. It carries one request at a time.
pub(super) struct TokenStream {
    requests: futures::channel::mpsc::UnboundedSender<resource_manager::TokenBucketsRequest>,
    responses: tonic::Streaming<resource_manager::TokenBucketsResponse>,
}

impl TokenStream {
    // go: pd/client pd.client.processTokenRequests L2 (an error in the answer ends the request; in Go it hangs)
    pub async fn exchange(
        &mut self,
        request: resource_manager::TokenBucketsRequest,
    ) -> Result<Vec<resource_manager::TokenBucketResponse>> {
        // If the stream has ended, `receive` tells why.
        let _ = self.requests.unbounded_send(request);
        self.receive().await
    }

    async fn receive(&mut self) -> Result<Vec<resource_manager::TokenBucketResponse>> {
        let Some(response) = self.responses.message().await? else {
            return Err(Error::PdClientError(
                "[resource_manager] token stream is closed".to_owned(),
            ));
        };
        match response.error {
            Some(err) => Err(Error::PdClientError(format!(
                "[resource_manager] {}",
                err.message
            ))),
            None => Ok(response.responses),
        }
    }
}

/// An object for connecting and reconnecting to a PD cluster.
pub struct Connection {
    security_mgr: Arc<SecurityManager>,
    max_decoding_message_size: usize,
}

// go: pd/client servicediscovery.pdServiceDiscovery.initRetry L2
async fn init_retry<T, F, Fut>(max_retries: usize, retry_interval: Duration, mut op: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let attempts = max_retries.max(1);
    let mut ticker = if !retry_interval.is_zero() {
        let mut iv = tokio::time::interval(retry_interval);
        iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Consume the immediate tick at t=0 so subsequent ticks align with `retry_interval`
        // (matching Go `time.NewTicker(time.Second)`).
        iv.tick().await;
        Some(iv)
    } else {
        None
    };

    let mut last_err = None;
    for attempt in 0..attempts {
        match op().await {
            Ok(val) => return Ok(val),
            Err(err) => last_err = Some(err),
        }
        if attempt + 1 < attempts {
            if let Some(iv) = ticker.as_mut() {
                iv.tick().await;
            }
        }
    }
    Err(last_err.expect("attempts >= 1"))
}

impl Connection {
    pub fn new(security_mgr: Arc<SecurityManager>) -> Connection {
        Connection {
            security_mgr,
            max_decoding_message_size: crate::Config::default().grpc_max_decoding_message_size,
        }
    }

    pub fn with_max_decoding_message_size(mut self, max_decoding_message_size: usize) -> Self {
        self.max_decoding_message_size = max_decoding_message_size;
        self
    }

    pub(crate) fn security_mgr(&self) -> &Arc<SecurityManager> {
        &self.security_mgr
    }

    // go: pd/client servicediscovery.pdServiceDiscovery.Init L2
    pub async fn connect_cluster_with_retry(
        &self,
        endpoints: &[String],
        timeout: Duration,
        max_retries: usize,
        retry_interval: Duration,
    ) -> Result<Cluster> {
        if endpoints.is_empty() {
            return Err(Error::PdClientError(
                "PD endpoints list is empty".to_owned(),
            ));
        }
        let mut seen = HashSet::with_capacity(endpoints.len());
        for ep in endpoints {
            if !seen.insert(ep) {
                return Err(Error::PdClientError(format!("duplicated PD endpoint {ep}")));
            }
        }

        let members = init_retry(max_retries, retry_interval, || {
            self.validate_endpoints(endpoints, timeout)
        })
        .await?;
        let ConnectedPdClients {
            client,
            keyspace_client,
            resource_manager_client,
            meta_storage_client,
            members,
        } = init_retry(max_retries, retry_interval, || async {
            match self.try_connect_leader(&members, timeout).await {
                Ok(v) => Ok(v),
                Err(e) => {
                    warn!(error:% = e; "[pd] failed to update member");
                    Err(e)
                }
            }
        })
        .await?;
        let id = members.header.as_ref().unwrap().cluster_id;
        info!("cluster-id" = id; "[pd] init cluster id");
        let tso = TimestampOracle::new(id, &client)?;
        let cluster = Cluster {
            id,
            client,
            keyspace_client,
            resource_manager_client,
            meta_storage_client,
            members: std::sync::RwLock::new(members),
            tso,
        };
        Ok(cluster)
    }

    fn has_other_member_urls(&self, members: &pdpb::GetMembersResponse) -> bool {
        let leader_urls: HashSet<&str> = members
            .leader
            .as_ref()
            .map(|l| l.client_urls.iter().map(String::as_str).collect())
            .unwrap_or_default();
        members.members.iter().any(|m| {
            m.client_urls
                .iter()
                .any(|u| !u.is_empty() && !leader_urls.contains(u.as_str()))
        })
    }

    /// Queries `GetMembers` on the current PD connection first (matching Go
    /// `pdServiceDiscovery.updateMember`). When the leader is unchanged and the TSO oracle is
    /// still alive, refreshes the member list in place and returns `Ok(None)` without tearing
    /// down gRPC channels, resetting the TSO stream, or logging a reconnect warning. Rebuilds the
    /// `Cluster` (`Ok(Some(next))`) only when `GetMembers` fails, the leader changed, or the TSO
    /// oracle terminated.
    // go: pd/client servicediscovery.pdServiceDiscovery.updateMember L2
    pub(crate) async fn refresh_members_or_reconnect(
        &self,
        cluster: &Cluster,
        timeout: Duration,
    ) -> Result<Option<Cluster>> {
        let seed_members = match cluster.get_members(timeout).await {
            Ok(resp) => {
                if cluster.current_leader_matches(&resp) && !cluster.is_tso_closed() {
                    cluster.update_members_in_place(resp);
                    return Ok(None);
                }
                resp
            }
            Err(err) => {
                let prev = cluster
                    .members
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                if !self.has_other_member_urls(&prev) {
                    return Err(Error::PdClientError(format!(
                        "failed to update PD members: {err}"
                    )));
                }
                prev
            }
        };
        self.reconnect_with_members(cluster.id, &seed_members, timeout)
            .await
            .map(Some)
    }

    // Re-establish connection with PD leader in asynchronous fashion without mutating
    // the caller's existing `Cluster` handle in place.
    // go: pd/client servicediscovery.pdServiceDiscovery.updateMember L2
    #[allow(dead_code)]
    pub async fn reconnect(&self, cluster: &Cluster, timeout: Duration) -> Result<Cluster> {
        let seed_members = cluster
            .members
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        self.reconnect_with_members(cluster.id, &seed_members, timeout)
            .await
    }

    async fn reconnect_with_members(
        &self,
        cluster_id: u64,
        seed_members: &pdpb::GetMembersResponse,
        timeout: Duration,
    ) -> Result<Cluster> {
        warn!("updating pd client");
        let start = Instant::now();
        let ConnectedPdClients {
            client,
            keyspace_client,
            resource_manager_client,
            meta_storage_client,
            members,
        } = self.try_connect_leader(seed_members, timeout).await?;
        let tso = TimestampOracle::new(cluster_id, &client)?;
        let next = Cluster {
            id: cluster_id,
            client,
            keyspace_client,
            resource_manager_client,
            meta_storage_client,
            members: std::sync::RwLock::new(members),
            tso,
        };

        info!(spent:% = GoDuration(start.elapsed()); "updating PD client done");
        Ok(next)
    }

    // go: pd/client servicediscovery.pdServiceDiscovery.initClusterID L2
    async fn validate_endpoints(
        &self,
        endpoints: &[String],
        timeout: Duration,
    ) -> Result<pdpb::GetMembersResponse> {
        let mut endpoints_set = HashSet::with_capacity(endpoints.len());

        let mut members = None;
        let mut cluster_id = None;
        for ep in endpoints {
            if !endpoints_set.insert(ep) {
                return Err(Error::PdClientError(format!("duplicated PD endpoint {ep}")));
            }

            let resp = match self.connect(ep, timeout).await {
                Ok(connected) => connected.members,
                // Ignore failed PD node and let `init_retry` retry across transient failures /
                // TLS mismatches (matching Go `pd/client` `initClusterID`).
                Err(e) => {
                    warn!(url = ep.as_str(), error:% = e; "[pd] failed to get cluster id");
                    continue;
                }
            };

            // Check cluster ID.
            let cid = resp.header.as_ref().unwrap().cluster_id;
            if let Some(sample) = cluster_id {
                if sample != cid {
                    return Err(internal_err!(
                        "PD response cluster_id mismatch, want {}, got {}",
                        sample,
                        cid
                    ));
                }
            } else {
                cluster_id = Some(cid);
            }
            // TODO: check all fields later?

            if members.is_none() {
                members = Some(resp);
            }
        }

        match members {
            Some(members) => {
                info!(endpoints:? = endpoints; "all PD endpoints are consistent");
                Ok(members)
            }
            _ => Err(Error::PdClientError(
                "PD cluster failed to respond".to_owned(),
            )),
        }
    }

    // go: pd/client servicediscovery.pdServiceDiscovery.getMembers L2
    async fn connect(&self, addr: &str, timeout: Duration) -> Result<ConnectedPdClients> {
        let ch = self
            .security_mgr
            .connect_with_timeout(addr, timeout, |ch| ch)
            .await?;
        let mut client = pdpb::pd_client::PdClient::new(ch.clone())
            .max_decoding_message_size(self.max_decoding_message_size);
        let keyspace_client = keyspacepb::keyspace_client::KeyspaceClient::new(ch.clone())
            .max_decoding_message_size(self.max_decoding_message_size);
        let resource_manager_client =
            resource_manager::resource_manager_client::ResourceManagerClient::new(ch.clone())
                .max_decoding_message_size(self.max_decoding_message_size);
        let meta_storage_client = meta_storagepb::meta_storage_client::MetaStorageClient::new(ch)
            .max_decoding_message_size(self.max_decoding_message_size);
        let mut req = tonic::Request::new(pdpb::GetMembersRequest::default());
        req.set_timeout(timeout);
        let resp: pdpb::GetMembersResponse = client.get_members(req).await?.into_inner();
        if let Some(err) = resp
            .header
            .as_ref()
            .and_then(|header| header.error.as_ref())
        {
            return Err(Error::PdClientError(format!(
                "failed to get PD members: {}",
                err.message
            )));
        }
        if resp.leader.is_none() {
            return Err(Error::PdClientError(
                "unexpected no PD leader in GetMembers response".to_owned(),
            ));
        }
        Ok(ConnectedPdClients {
            client,
            keyspace_client,
            resource_manager_client,
            meta_storage_client,
            members: resp,
        })
    }

    async fn try_connect(
        &self,
        addr: &str,
        cluster_id: u64,
        timeout: Duration,
    ) -> Result<ConnectedPdClients> {
        let connected = self.connect(addr, timeout).await?;
        Connection::validate_cluster_id(addr, &connected.members, cluster_id)?;
        Ok(connected)
    }

    fn validate_cluster_id(
        addr: &str,
        members: &pdpb::GetMembersResponse,
        cluster_id: u64,
    ) -> Result<()> {
        let new_cluster_id = members.header.as_ref().unwrap().cluster_id;
        if new_cluster_id != cluster_id {
            Err(internal_err!(
                "{} no longer belongs to cluster {}, it is in {}",
                addr,
                cluster_id,
                new_cluster_id
            ))
        } else {
            Ok(())
        }
    }

    /// Attempts to connect to the PD cluster leader.
    ///
    /// Iterates over known members to find a responsive node, then connects
    /// to the reported leader. Returns an error if no leader is present or
    /// reachable.
    async fn try_connect_leader(
        &self,
        previous: &pdpb::GetMembersResponse,
        timeout: Duration,
    ) -> Result<ConnectedPdClients> {
        let previous_leader = previous
            .leader
            .as_ref()
            .ok_or_else(|| Error::PdClientError("PD cluster has no leader".to_owned()))?;

        let members = &previous.members;
        let cluster_id = previous.header.as_ref().unwrap().cluster_id;

        // Probe all known member client URLs concurrently so a hung PD node does not multiply
        // reconnect latency by `members.len() * timeout` (matches Go `pd/client`'s single
        // `option.Timeout` bound per attempt regardless of PD cluster size).
        let urls: Vec<&str> = members
            .iter()
            .filter(|m| *m != previous_leader)
            .chain(Some(previous_leader))
            .flat_map(|m| m.client_urls.iter().map(String::as_str))
            .collect();

        let mut probes: FuturesUnordered<_> = urls
            .iter()
            .map(|&ep| async move { (ep, self.try_connect(ep, cluster_id, timeout).await) })
            .collect();

        let mut resp = None;
        while let Some((ep, res)) = probes.next().await {
            match res {
                Ok(connected) => {
                    // Fast path: if this responding endpoint is already the current leader,
                    // reuse the established connection immediately without a second RPC.
                    if connected
                        .members
                        .leader
                        .as_ref()
                        .is_some_and(|l| l.client_urls.iter().any(|u| u == ep))
                    {
                        return Ok(connected);
                    }
                    resp = Some(connected.members);
                    break;
                }
                Err(e) => {
                    error!(endpoint = ep, error:? = e; "failed to connect to PD endpoint");
                }
            }
        }
        drop(probes);

        // Then try to connect to the reported PD cluster leader.
        if let Some(resp) = resp {
            let leader = resp.leader.as_ref().ok_or_else(|| {
                Error::PdClientError("no leader found in GetMembersResponse".to_owned())
            })?;

            let mut leader_probes: FuturesUnordered<_> = leader
                .client_urls
                .iter()
                .map(|ep| async move { self.try_connect(ep.as_str(), cluster_id, timeout).await })
                .collect();
            while let Some(res) = leader_probes.next().await {
                if let Ok(connected) = res {
                    return Ok(connected);
                }
            }
        }

        let endpoints: Vec<&str> = members
            .iter()
            .flat_map(|m| m.client_urls.iter().map(String::as_str))
            .collect();
        Err(Error::PdClientError(format!(
            "failed to connect to PD endpoints [{}]",
            endpoints.join(", ")
        )))
    }
}

#[derive(Debug)]
struct ConnectedPdClients {
    client: pdpb::pd_client::PdClient<Channel>,
    keyspace_client: keyspacepb::keyspace_client::KeyspaceClient<Channel>,
    resource_manager_client:
        resource_manager::resource_manager_client::ResourceManagerClient<Channel>,
    meta_storage_client: meta_storagepb::meta_storage_client::MetaStorageClient<Channel>,
    members: pdpb::GetMembersResponse,
}

type GrpcResult<T> = std::result::Result<T, tonic::Status>;

#[async_trait]
trait PdMessage: Sized {
    type Client: Send;
    type Response: PdResponse;

    async fn rpc(req: Request<Self>, client: &mut Self::Client) -> GrpcResult<Self::Response>;

    async fn send(self, client: &mut Self::Client, timeout: Duration) -> Result<Self::Response> {
        let mut req = self.into_request();
        req.set_timeout(timeout);
        let response = Self::rpc(req, client).await?;

        if let Some(err) = response.header().and_then(|h| h.error.as_ref()) {
            // go: client-go error.PDError.Error L2
            let message = if err.message.is_empty() {
                format!("PD error: {:?}", err.r#type())
            } else {
                err.message.clone()
            };
            Err(Error::PdClientError(message))
        } else {
            Ok(response)
        }
    }
}

#[async_trait]
impl PdMessage for pdpb::GetRegionRequest {
    type Client = pdpb::pd_client::PdClient<Channel>;
    type Response = pdpb::GetRegionResponse;

    async fn rpc(req: Request<Self>, client: &mut Self::Client) -> GrpcResult<Self::Response> {
        Ok(client.get_region(req).await?.into_inner())
    }
}

struct GetPrevRegionRequest(pdpb::GetRegionRequest);

#[async_trait]
impl PdMessage for GetPrevRegionRequest {
    type Client = pdpb::pd_client::PdClient<Channel>;
    type Response = pdpb::GetRegionResponse;

    async fn rpc(req: Request<Self>, client: &mut Self::Client) -> GrpcResult<Self::Response> {
        let req = req.map(|GetPrevRegionRequest(inner)| inner);
        Ok(client.get_prev_region(req).await?.into_inner())
    }
}

#[async_trait]
impl PdMessage for pdpb::GetRegionByIdRequest {
    type Client = pdpb::pd_client::PdClient<Channel>;
    type Response = pdpb::GetRegionResponse;

    async fn rpc(req: Request<Self>, client: &mut Self::Client) -> GrpcResult<Self::Response> {
        Ok(client.get_region_by_id(req).await?.into_inner())
    }
}

#[async_trait]
impl PdMessage for pdpb::ScanRegionsRequest {
    type Client = pdpb::pd_client::PdClient<Channel>;
    type Response = pdpb::ScanRegionsResponse;

    async fn rpc(req: Request<Self>, client: &mut Self::Client) -> GrpcResult<Self::Response> {
        Ok(client.scan_regions(req).await?.into_inner())
    }
}

#[async_trait]
impl PdMessage for pdpb::BatchScanRegionsRequest {
    type Client = pdpb::pd_client::PdClient<Channel>;
    type Response = pdpb::BatchScanRegionsResponse;

    async fn rpc(req: Request<Self>, client: &mut Self::Client) -> GrpcResult<Self::Response> {
        Ok(client.batch_scan_regions(req).await?.into_inner())
    }
}

#[async_trait]
impl PdMessage for pdpb::GetStoreRequest {
    type Client = pdpb::pd_client::PdClient<Channel>;
    type Response = pdpb::GetStoreResponse;

    async fn rpc(req: Request<Self>, client: &mut Self::Client) -> GrpcResult<Self::Response> {
        Ok(client.get_store(req).await?.into_inner())
    }
}

#[async_trait]
impl PdMessage for pdpb::GetAllStoresRequest {
    type Client = pdpb::pd_client::PdClient<Channel>;
    type Response = pdpb::GetAllStoresResponse;

    async fn rpc(req: Request<Self>, client: &mut Self::Client) -> GrpcResult<Self::Response> {
        Ok(client.get_all_stores(req).await?.into_inner())
    }
}

#[async_trait]
impl PdMessage for pdpb::GetMembersRequest {
    type Client = pdpb::pd_client::PdClient<Channel>;
    type Response = pdpb::GetMembersResponse;

    async fn rpc(req: Request<Self>, client: &mut Self::Client) -> GrpcResult<Self::Response> {
        Ok(client.get_members(req).await?.into_inner())
    }
}

#[async_trait]
impl PdMessage for pdpb::UpdateGcSafePointRequest {
    type Client = pdpb::pd_client::PdClient<Channel>;
    type Response = pdpb::UpdateGcSafePointResponse;

    async fn rpc(req: Request<Self>, client: &mut Self::Client) -> GrpcResult<Self::Response> {
        Ok(client.update_gc_safe_point(req).await?.into_inner())
    }
}

#[async_trait]
impl PdMessage for pdpb::GetExternalTimestampRequest {
    type Client = pdpb::pd_client::PdClient<Channel>;
    type Response = pdpb::GetExternalTimestampResponse;

    async fn rpc(req: Request<Self>, client: &mut Self::Client) -> GrpcResult<Self::Response> {
        Ok(client.get_external_timestamp(req).await?.into_inner())
    }
}

#[async_trait]
impl PdMessage for keyspacepb::LoadKeyspaceRequest {
    type Client = keyspacepb::keyspace_client::KeyspaceClient<Channel>;
    type Response = keyspacepb::LoadKeyspaceResponse;

    async fn rpc(req: Request<Self>, client: &mut Self::Client) -> GrpcResult<Self::Response> {
        Ok(client.load_keyspace(req).await?.into_inner())
    }
}

trait PdResponse {
    fn header(&self) -> Option<&pdpb::ResponseHeader>;
}

impl PdResponse for pdpb::GetStoreResponse {
    fn header(&self) -> Option<&pdpb::ResponseHeader> {
        self.header.as_ref()
    }
}

impl PdResponse for pdpb::GetRegionResponse {
    fn header(&self) -> Option<&pdpb::ResponseHeader> {
        self.header.as_ref()
    }
}

impl PdResponse for pdpb::ScanRegionsResponse {
    fn header(&self) -> Option<&pdpb::ResponseHeader> {
        self.header.as_ref()
    }
}

impl PdResponse for pdpb::BatchScanRegionsResponse {
    fn header(&self) -> Option<&pdpb::ResponseHeader> {
        self.header.as_ref()
    }
}

impl PdResponse for pdpb::GetAllStoresResponse {
    fn header(&self) -> Option<&pdpb::ResponseHeader> {
        self.header.as_ref()
    }
}

impl PdResponse for pdpb::GetMembersResponse {
    fn header(&self) -> Option<&pdpb::ResponseHeader> {
        self.header.as_ref()
    }
}

impl PdResponse for pdpb::UpdateGcSafePointResponse {
    fn header(&self) -> Option<&pdpb::ResponseHeader> {
        self.header.as_ref()
    }
}

impl PdResponse for pdpb::GetExternalTimestampResponse {
    fn header(&self) -> Option<&pdpb::ResponseHeader> {
        self.header.as_ref()
    }
}

impl PdResponse for keyspacepb::LoadKeyspaceResponse {
    fn header(&self) -> Option<&pdpb::ResponseHeader> {
        self.header.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_hung_pd_connection_honors_timeout_and_sanitizes_error() {
        // Accept TCP connections and never reply (simulating a SIGSTOPped PD server).
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let accept = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
            }
        });

        let conn = Connection::new(Arc::new(SecurityManager::default()));
        let member = pdpb::Member {
            name: "pd-0".to_owned(),
            member_id: 1,
            client_urls: vec![endpoint.clone()],
            ..Default::default()
        };
        let previous = pdpb::GetMembersResponse {
            header: Some(pdpb::ResponseHeader {
                cluster_id: 42,
                ..Default::default()
            }),
            members: vec![member.clone()],
            leader: Some(member),
            ..Default::default()
        };

        let start = Instant::now();
        let err = conn
            .try_connect_leader(&previous, Duration::from_millis(150))
            .await
            .expect_err("hung PD must fail");
        let elapsed = start.elapsed();
        assert!(
            elapsed < Duration::from_secs(2),
            "try_connect_leader must honor the 150 ms timeout instead of hanging, took {elapsed:?}"
        );
        assert!(err.is_pd_rpc_error(), "expected PD RPC error, got {err:?}");
        let msg = err.to_string();
        assert!(
            msg.contains(&endpoint),
            "expected endpoint URL in error message, got: {msg}"
        );
        assert!(
            !msg.contains(".rs:") && !msg.contains("Member {"),
            "error message must not leak source paths or protobuf Member struct: {msg}"
        );

        accept.abort();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_connect_cluster_with_retry_exhausts_and_logs_pd_warn() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;
        use tokio::io::AsyncWriteExt;

        // Simulate a plaintext-vs-TLS mismatch server: accepts TCP, writes a non-HTTP/2 TLS alert
        // byte sequence, and immediately closes the connection.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let accepted = Arc::new(AtomicUsize::new(0));
        let accepted_task = accepted.clone();
        let server = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                accepted_task.fetch_add(1, Ordering::SeqCst);
                let _ = stream
                    .write_all(&[0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 0x28])
                    .await;
                let _ = stream.shutdown().await;
            }
        });

        let conn = Connection::new(Arc::new(SecurityManager::default()));

        // Static invalid input (duplicated endpoint) fails fast without retrying.
        let Err(dup_err) = conn
            .connect_cluster_with_retry(
                &[endpoint.clone(), endpoint.clone()],
                Duration::from_millis(200),
                5,
                Duration::from_secs(10),
            )
            .await
        else {
            panic!("duplicated endpoint must fail fast");
        };
        assert!(matches!(dup_err, Error::PdClientError(_)));
        assert!(dup_err.to_string().contains("duplicated PD endpoint"));
        assert!(!dup_err.to_string().contains(".rs:"));
        assert_eq!(accepted.load(Ordering::SeqCst), 0);

        // Mismatched PD retries `max_retries` times at `retry_interval`, emitting Go's warn log.
        let log_start = crate::util::log::test_logger::checkpoint();
        let start = Instant::now();
        let Err(err) = conn
            .connect_cluster_with_retry(
                std::slice::from_ref(&endpoint),
                Duration::from_millis(300),
                3,
                Duration::from_millis(60),
            )
            .await
        else {
            panic!("mismatched PD must fail after exhausting retries");
        };
        let elapsed = start.elapsed();
        assert!(
            elapsed >= Duration::from_millis(100),
            "expected at least 2 retry intervals (120ms nominal), took {elapsed:?}"
        );
        assert!(
            accepted.load(Ordering::SeqCst) >= 3,
            "expected at least 3 TCP connection attempts across 3 retries, got {}",
            accepted.load(Ordering::SeqCst)
        );
        assert!(matches!(err, Error::PdClientError(_)));

        let records = crate::util::log::test_logger::since(log_start);
        let pd_warns: Vec<_> = records
            .iter()
            .filter(|r| {
                r.level == log::Level::Warn
                    && r.message == "[pd] failed to get cluster id"
                    && r.kv("url") == Some(endpoint.as_str())
            })
            .collect();
        assert_eq!(
            pd_warns.len(),
            3,
            "expected 3 '[pd] failed to get cluster id' warnings, got {:?}",
            records
        );

        server.abort();
    }

    #[tokio::test]
    async fn test_init_retry_recovers_after_transient_failures() {
        let attempts = std::sync::atomic::AtomicUsize::new(0);
        let val = init_retry(5, Duration::from_millis(10), || {
            let n = attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async move {
                if n < 2 {
                    Err(Error::PdClientError(
                        "transient TLS/startup error".to_owned(),
                    ))
                } else {
                    Ok(77u64)
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(val, 77);
        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn test_try_connect_leader_probes_3_hung_pds_concurrently_within_single_timeout() {
        let mut endpoints = Vec::new();
        let mut tasks = Vec::new();
        for _ in 0..3 {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            endpoints.push(format!("http://{}", listener.local_addr().unwrap()));
            tasks.push(tokio::spawn(async move {
                let mut held = Vec::new();
                while let Ok((stream, _)) = listener.accept().await {
                    held.push(stream);
                }
            }));
        }

        let members: Vec<pdpb::Member> = endpoints
            .iter()
            .enumerate()
            .map(|(idx, ep)| pdpb::Member {
                name: format!("pd-{idx}"),
                member_id: (idx + 1) as u64,
                client_urls: vec![ep.clone()],
                ..Default::default()
            })
            .collect();
        let previous = pdpb::GetMembersResponse {
            header: Some(pdpb::ResponseHeader {
                cluster_id: 99,
                ..Default::default()
            }),
            leader: Some(members[0].clone()),
            members,
            ..Default::default()
        };

        let conn = Connection::new(Arc::new(SecurityManager::default()));
        let start = Instant::now();
        let err = conn
            .try_connect_leader(&previous, Duration::from_millis(250))
            .await
            .expect_err("all 3 hung PDs must fail");
        let elapsed = start.elapsed();
        assert!(
            elapsed < Duration::from_millis(600),
            "3 hung PDs must be probed concurrently within ~1 timeout (250ms), not 3x (750ms); took {elapsed:?}"
        );
        let msg = err.to_string();
        for ep in &endpoints {
            assert!(msg.contains(ep), "missing endpoint {ep} in {msg}");
        }
        for t in tasks {
            t.abort();
        }
    }
}
