// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
use core::ops::Range;

use std::str::FromStr;
use std::sync::Arc;

use log::debug;

use crate::backoff::DEFAULT_REGION_BACKOFF;
use crate::common::Error;
use crate::config::Config;
use crate::pd::PdClient;
use crate::pd::PdRpcClient;
use crate::proto::kvrpcpb::{RawScanRequest, RawScanResponse};
use crate::proto::metapb;
use crate::raw::lowering::*;
use crate::request::CollectSingle;
use crate::request::EncodeKeyspace;
use crate::request::KeyMode;
use crate::request::Keyspace;
use crate::request::Plan;
use crate::request::TruncateKeyspace;
use crate::request::{plan, Collect};
use crate::store::{HasRegionError, RegionStore};
use crate::Backoff;
use crate::BoundRange;
use crate::ColumnFamily;
use crate::Key;
use crate::KvPair;
use crate::Result;
use crate::Value;

const MAX_RAW_KV_SCAN_LIMIT: u32 = 10240;

/// The TiKV raw `Client` is used to interact with TiKV using raw requests.
///
/// Raw requests don't need a wrapping transaction.
/// Each request is immediately processed once executed.
///
/// The returned results of raw request methods are [`Future`](std::future::Future)s that must be
/// awaited to execute.
pub struct Client<PdC: PdClient = PdRpcClient> {
    rpc: Arc<PdC>,
    cf: Option<ColumnFamily>,
    backoff: Backoff,
    /// Whether to use the [`atomic mode`](Client::with_atomic_for_cas).
    atomic: bool,
    keyspace: Keyspace,
}

impl Clone for Client {
    fn clone(&self) -> Self {
        Self {
            rpc: self.rpc.clone(),
            cf: self.cf.clone(),
            backoff: self.backoff.clone(),
            atomic: self.atomic,
            keyspace: self.keyspace,
        }
    }
}

impl Client<PdRpcClient> {
    // go: client-go rawkv.NewClient L3
    /// Create a raw [`Client`] and connect to the TiKV cluster.
    ///
    /// Because TiKV is managed by a [PD](https://github.com/pingcap/pd/) cluster, the endpoints for
    /// PD must be provided, not the TiKV nodes. It's important to include more than one PD endpoint
    /// (include all endpoints, if possible), this helps avoid having a single point of failure.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::RawClient;
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// let client = RawClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// # });
    /// ```
    pub async fn new<S: Into<String>>(pd_endpoints: Vec<S>) -> Result<Self> {
        Self::new_with_config(pd_endpoints, Config::default()).await
    }

    // go: client-go rawkv.NewClientWithOpts L3
    /// Create a raw [`Client`] with a custom configuration, and connect to the TiKV cluster.
    ///
    /// Because TiKV is managed by a [PD](https://github.com/pingcap/pd/) cluster, the endpoints for
    /// PD must be provided, not the TiKV nodes. It's important to include more than one PD endpoint
    /// (include all endpoints, if possible), this helps avoid having a single point of failure.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, RawClient};
    /// # use futures::prelude::*;
    /// # use std::time::Duration;
    /// # futures::executor::block_on(async {
    /// let client = RawClient::new_with_config(
    ///     vec!["192.168.0.100"],
    ///     Config::default().with_timeout(Duration::from_secs(60)),
    /// )
    /// .await
    /// .unwrap();
    /// # });
    /// ```
    pub async fn new_with_config<S: Into<String>>(
        pd_endpoints: Vec<S>,
        config: Config,
    ) -> Result<Self> {
        let enable_codec = config.keyspace.is_some();
        let pd_endpoints: Vec<String> = pd_endpoints.into_iter().map(Into::into).collect();
        let rpc =
            Arc::new(PdRpcClient::connect(&pd_endpoints, config.clone(), enable_codec).await?);
        let keyspace = match config.keyspace {
            Some(name) => {
                // go: client-go locate.GetKeyspaceID L3
                let keyspace = rpc.load_keyspace(&name).await?;
                Keyspace::Enable {
                    keyspace_id: keyspace.id,
                }
            }
            None => Keyspace::Disable,
        };
        Ok(Client {
            rpc,
            cf: None,
            backoff: DEFAULT_REGION_BACKOFF,
            atomic: false,
            keyspace,
        })
    }

    /// Dynamically update this client's per-store in-flight request limit (`tidb_store_limit`).
    ///
    /// Values `<= 0` disable the limit (default: `0`).
    pub fn set_store_limit(&self, limit: i64) {
        self.rpc.set_store_limit(limit);
    }

    /// Return this client's current per-store in-flight request limit (`<= 0` means unlimited).
    pub fn store_limit(&self) -> i64 {
        self.rpc.store_limit()
    }

    // go: client-go rawkv.Client.SetColumnFamily L3
    // go: client-go rawkv.SetColumnFamily L3
    /// Create a new client which is a clone of `self`, but which uses an explicit column family for
    /// all requests.
    ///
    /// This function returns a new `Client`; requests created with the new client will use the
    /// supplied column family. The original `Client` can still be used (without the new
    /// column family).
    ///
    /// By default, raw clients use the `Default` column family.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, RawClient, ColumnFamily};
    /// # use futures::prelude::*;
    /// # use std::convert::TryInto;
    /// # futures::executor::block_on(async {
    /// let client = RawClient::new(vec!["192.168.0.100"])
    ///     .await
    ///     .unwrap()
    ///     .with_cf(ColumnFamily::Write);
    /// // Fetch a value at "foo" from the Write CF.
    /// let get_request = client.get("foo".to_owned());
    /// # });
    /// ```
    #[must_use]
    pub fn with_cf(&self, cf: ColumnFamily) -> Self {
        Client {
            rpc: self.rpc.clone(),
            cf: Some(cf),
            backoff: self.backoff.clone(),
            atomic: self.atomic,
            keyspace: self.keyspace,
        }
    }

    /// Set the [`Backoff`] strategy for retrying requests.
    /// The default strategy is [`DEFAULT_REGION_BACKOFF`](crate::backoff::DEFAULT_REGION_BACKOFF).
    /// See [`Backoff`] for more information.
    /// # Examples
    /// ```rust,no_run
    /// # use tikv_client::{Config, RawClient, ColumnFamily};
    /// # use tikv_client::backoff::DEFAULT_REGION_BACKOFF;
    /// # use futures::prelude::*;
    /// # use std::convert::TryInto;
    /// # futures::executor::block_on(async {
    /// let client = RawClient::new(vec!["192.168.0.100"])
    ///     .await
    ///     .unwrap()
    ///     .with_backoff(DEFAULT_REGION_BACKOFF);
    /// // Fetch a value at "foo" from the Write CF.
    /// let get_request = client.get("foo".to_owned());
    /// # });
    /// ```
    #[must_use]
    pub fn with_backoff(&self, backoff: Backoff) -> Self {
        Client {
            rpc: self.rpc.clone(),
            cf: self.cf.clone(),
            backoff,
            atomic: self.atomic,
            keyspace: self.keyspace,
        }
    }

    // go: client-go rawkv.Client.SetAtomicForCAS L3
    /// Set to use the atomic mode.
    ///
    /// The only reason of using atomic mode is the
    /// [`compare_and_swap`](Client::compare_and_swap) operation. To guarantee
    /// the atomicity of CAS, write operations like [`put`](Client::put) or
    /// [`delete`](Client::delete) in atomic mode are more expensive. Some
    /// operations are not supported in the mode.
    #[must_use]
    pub fn with_atomic_for_cas(&self) -> Self {
        Client {
            rpc: self.rpc.clone(),
            cf: self.cf.clone(),
            backoff: self.backoff.clone(),
            atomic: true,
            keyspace: self.keyspace,
        }
    }
}

impl<PdC: PdClient> Client<PdC> {
    // go: client-go rawkv.Client.Get L2
    /// Create a new 'get' request.
    ///
    /// Once resolved this request will result in the fetching of the value associated with the
    /// given key.
    ///
    /// Retuning `Ok(None)` indicates the key does not exist in TiKV.
    ///
    /// # Examples
    /// ```rust,no_run
    /// # use tikv_client::{Value, Config, RawClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = RawClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let key = "TiKV".to_owned();
    /// let req = client.get(key);
    /// let result: Option<Value> = req.await.unwrap();
    /// # });
    /// ```
    pub async fn get(&self, key: impl Into<Key>) -> Result<Option<Value>> {
        debug!("invoking raw get request");
        let key = key.into().encode_keyspace(self.keyspace, KeyMode::Raw);
        let request = new_raw_get_request(key, self.cf.clone());
        let plan = crate::request::PlanBuilder::new(self.rpc.clone(), self.keyspace, request)
            .retry_multi_region(self.backoff.clone())
            .merge(CollectSingle)
            .post_process_default()
            .plan();
        plan.execute().await
    }

    // go: client-go rawkv.Client.BatchGet L3
    /// Create a new 'batch get' request.
    ///
    /// Once resolved this request will result in the fetching of the values associated with the
    /// given keys.
    ///
    /// Non-existent entries will not appear in the result. The order of the keys is not retained in the result.
    ///
    /// # Examples
    /// ```rust,no_run
    /// # use tikv_client::{KvPair, Config, RawClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = RawClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let keys = vec!["TiKV".to_owned(), "TiDB".to_owned()];
    /// let req = client.batch_get(keys);
    /// let result: Vec<KvPair> = req.await.unwrap();
    /// # });
    /// ```
    pub async fn batch_get(
        &self,
        keys: impl IntoIterator<Item = impl Into<Key>>,
    ) -> Result<Vec<KvPair>> {
        debug!("invoking raw batch_get request");
        let keys = keys
            .into_iter()
            .map(|k| k.into().encode_keyspace(self.keyspace, KeyMode::Raw));
        let request = new_raw_batch_get_request(keys, self.cf.clone());
        let plan = crate::request::PlanBuilder::new(self.rpc.clone(), self.keyspace, request)
            .retry_multi_region(self.backoff.clone())
            .merge(Collect)
            .plan();
        plan.execute().await.map(|r| {
            r.into_iter()
                .map(|pair| pair.truncate_keyspace(self.keyspace))
                .collect()
        })
    }

    // go: client-go rawkv.Client.GetKeyTTL L2
    /// Create a new 'get key ttl' request.
    ///
    /// Once resolved this request will result in the fetching of the alive time left for the
    /// given key.
    ///
    /// Retuning `Ok(None)` indicates the key does not exist in TiKV.
    ///
    /// # Examples
    /// # use tikv_client::{Value, Config, RawClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = RawClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let key = "TiKV".to_owned();
    /// let req = client.get_key_ttl_secs(key);
    /// let result: Option<Value> = req.await.unwrap();
    /// # });
    pub async fn get_key_ttl_secs(&self, key: impl Into<Key>) -> Result<Option<u64>> {
        debug!("invoking raw get_key_ttl_secs request");
        let key = key.into().encode_keyspace(self.keyspace, KeyMode::Raw);
        let request = new_raw_get_key_ttl_request(key, self.cf.clone());
        let plan = crate::request::PlanBuilder::new(self.rpc.clone(), self.keyspace, request)
            .retry_multi_region(self.backoff.clone())
            .merge(CollectSingle)
            .post_process_default()
            .plan();
        plan.execute().await
    }

    // go: client-go rawkv.Client.Put L2
    /// Create a new 'put' request.
    ///
    /// Once resolved this request will result in the setting of the value associated with the given key.
    ///
    /// # Examples
    /// ```rust,no_run
    /// # use tikv_client::{Key, Value, Config, RawClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = RawClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let key = "TiKV".to_owned();
    /// let val = "TiKV".to_owned();
    /// let req = client.put(key, val);
    /// let result: () = req.await.unwrap();
    /// # });
    /// ```
    pub async fn put(&self, key: impl Into<Key>, value: impl Into<Value>) -> Result<()> {
        self.put_with_ttl(key, value, 0).await
    }

    // go: client-go rawkv.Client.PutWithTTL L3
    pub async fn put_with_ttl(
        &self,
        key: impl Into<Key>,
        value: impl Into<Value>,
        ttl_secs: u64,
    ) -> Result<()> {
        debug!("invoking raw put request");
        let key = key.into().encode_keyspace(self.keyspace, KeyMode::Raw);
        let request =
            new_raw_put_request(key, value.into(), self.cf.clone(), ttl_secs, self.atomic);
        let plan = crate::request::PlanBuilder::new(self.rpc.clone(), self.keyspace, request)
            .retry_multi_region(self.backoff.clone())
            .merge(CollectSingle)
            .extract_error()
            .plan();
        plan.execute().await?;
        Ok(())
    }

    // go: client-go rawkv.Client.BatchPut L2
    /// Create a new 'batch put' request.
    ///
    /// Once resolved this request will result in the setting of the values associated with the given keys.
    ///
    /// # Examples
    /// ```rust,no_run
    /// # use tikv_client::{Result, KvPair, Key, Value, Config, RawClient, IntoOwnedRange};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = RawClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let kvpair1 = ("PD".to_owned(), "Go".to_owned());
    /// let kvpair2 = ("TiKV".to_owned(), "Rust".to_owned());
    /// let iterable = vec![kvpair1, kvpair2];
    /// let req = client.batch_put(iterable);
    /// let result: () = req.await.unwrap();
    /// # });
    /// ```
    pub async fn batch_put(
        &self,
        pairs: impl IntoIterator<Item = impl Into<KvPair>>,
    ) -> Result<()> {
        self.batch_put_with_ttl(pairs, std::iter::repeat(0)).await
    }

    // go: client-go rawkv.Client.BatchPutWithTTL L3
    pub async fn batch_put_with_ttl(
        &self,
        pairs: impl IntoIterator<Item = impl Into<KvPair>>,
        ttls: impl IntoIterator<Item = u64>,
    ) -> Result<()> {
        debug!("invoking raw batch_put request");
        let pairs = pairs
            .into_iter()
            .map(|pair| pair.into().encode_keyspace(self.keyspace, KeyMode::Raw));
        let request =
            new_raw_batch_put_request(pairs, ttls.into_iter(), self.cf.clone(), self.atomic);
        let plan = crate::request::PlanBuilder::new(self.rpc.clone(), self.keyspace, request)
            .retry_multi_region(self.backoff.clone())
            .extract_error()
            .plan();
        plan.execute().await?;
        Ok(())
    }

    // go: client-go rawkv.Client.Delete L2
    /// Create a new 'delete' request.
    ///
    /// Once resolved this request will result in the deletion of the given key.
    ///
    /// It does not return an error if the key does not exist in TiKV.
    ///
    /// # Examples
    /// ```rust,no_run
    /// # use tikv_client::{Key, Config, RawClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = RawClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let key = "TiKV".to_owned();
    /// let req = client.delete(key);
    /// let result: () = req.await.unwrap();
    /// # });
    /// ```
    pub async fn delete(&self, key: impl Into<Key>) -> Result<()> {
        debug!("invoking raw delete request");
        let key = key.into().encode_keyspace(self.keyspace, KeyMode::Raw);
        let request = new_raw_delete_request(key, self.cf.clone(), self.atomic);
        let plan = crate::request::PlanBuilder::new(self.rpc.clone(), self.keyspace, request)
            .retry_multi_region(self.backoff.clone())
            .merge(CollectSingle)
            .extract_error()
            .plan();
        plan.execute().await?;
        Ok(())
    }

    // go: client-go rawkv.Client.BatchDelete L3
    /// Create a new 'batch delete' request.
    ///
    /// Once resolved this request will result in the deletion of the given keys.
    ///
    /// It does not return an error if some of the keys do not exist and will delete the others.
    ///
    /// # Examples
    /// ```rust,no_run
    /// # use tikv_client::{Config, RawClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = RawClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let keys = vec!["TiKV".to_owned(), "TiDB".to_owned()];
    /// let req = client.batch_delete(keys);
    /// let result: () = req.await.unwrap();
    /// # });
    /// ```
    pub async fn batch_delete(&self, keys: impl IntoIterator<Item = impl Into<Key>>) -> Result<()> {
        debug!("invoking raw batch_delete request");
        self.assert_non_atomic()?;
        let keys = keys
            .into_iter()
            .map(|k| k.into().encode_keyspace(self.keyspace, KeyMode::Raw));
        let request = new_raw_batch_delete_request(keys, self.cf.clone());
        let plan = crate::request::PlanBuilder::new(self.rpc.clone(), self.keyspace, request)
            .retry_multi_region(self.backoff.clone())
            .extract_error()
            .plan();
        plan.execute().await?;
        Ok(())
    }

    // go: client-go rawkv.Client.DeleteRange L3
    /// Create a new 'delete range' request.
    ///
    /// Once resolved this request will result in the deletion of all keys lying in the given range.
    ///
    /// # Examples
    /// ```rust,no_run
    /// # use tikv_client::{Key, Config, RawClient, IntoOwnedRange};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = RawClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let inclusive_range = "TiKV"..="TiDB";
    /// let req = client.delete_range(inclusive_range.into_owned());
    /// let result: () = req.await.unwrap();
    /// # });
    /// ```
    pub async fn delete_range(&self, range: impl Into<BoundRange>) -> Result<()> {
        debug!("invoking raw delete_range request");
        self.assert_non_atomic()?;
        let range = range.into().encode_keyspace(self.keyspace, KeyMode::Raw);
        let (start_key, end_key) = range.clone().into_keys();
        if is_empty_range(&start_key, end_key.as_ref()) {
            return Ok(());
        }
        let request = new_raw_delete_range_request(range, self.cf.clone());
        let plan = crate::request::PlanBuilder::new(self.rpc.clone(), self.keyspace, request)
            .retry_multi_region(self.backoff.clone())
            .extract_error()
            .plan();
        plan.execute().await?;
        Ok(())
    }

    // go: client-go rawkv.Client.Scan L3
    /// Create a new 'scan' request.
    ///
    /// Once resolved this request will result in a `Vec` of key-value pairs that lies in the specified range.
    ///
    /// If the number of eligible key-value pairs are greater than `limit`,
    /// only the first `limit` pairs are returned, ordered by the key.
    ///
    ///
    /// # Examples
    /// ```rust,no_run
    /// # use tikv_client::{KvPair, Config, RawClient, IntoOwnedRange};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = RawClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let inclusive_range = "TiKV"..="TiDB";
    /// let req = client.scan(inclusive_range.into_owned(), 2);
    /// let result: Vec<KvPair> = req.await.unwrap();
    /// # });
    /// ```
    pub async fn scan(&self, range: impl Into<BoundRange>, limit: u32) -> Result<Vec<KvPair>> {
        debug!("invoking raw scan request");
        self.scan_inner(range.into(), limit, false, false).await
    }

    // go: client-go rawkv.Client.ReverseScan L3
    /// Create a new 'scan' request but scans in "reverse" direction.
    ///
    /// Once resolved this request will result in a `Vec` of key-value pairs that lies in the specified range.
    ///
    /// If the number of eligible key-value pairs are greater than `limit`,
    /// only the first `limit` pairs are returned, ordered by the key.
    ///
    ///
    /// Reverse Scan queries continuous kv pairs in range [startKey, endKey),
    /// from startKey(lowerBound) to endKey(upperBound) in reverse order, up to limit pairs.
    /// The returned keys are in reversed lexicographical order.
    /// If you want to include the endKey or exclude the startKey, push a '\0' to the key.
    /// It doesn't support Scanning from "", because locating the last Region is not yet implemented.
    /// # Examples
    /// ```rust,no_run
    /// # use tikv_client::{KvPair, Config, RawClient, IntoOwnedRange};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = RawClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let inclusive_range = "TiKV"..="TiDB";
    /// let req = client.scan_reverse(inclusive_range.into_owned(), 2);
    /// let result: Vec<KvPair> = req.await.unwrap();
    /// # });
    /// ```
    pub async fn scan_reverse(
        &self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<Vec<KvPair>> {
        debug!("invoking raw reverse scan request");
        self.scan_inner(range.into(), limit, false, true).await
    }

    // go: client-go rawkv.ScanKeyOnly L2
    /// Create a new 'scan' request that only returns the keys.
    ///
    /// Once resolved this request will result in a `Vec` of keys that lies in the specified range.
    ///
    /// If the number of eligible keys are greater than `limit`,
    /// only the first `limit` pairs are returned, ordered by the key.
    ///
    ///
    /// # Examples
    /// ```rust,no_run
    /// # use tikv_client::{Key, Config, RawClient, IntoOwnedRange};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = RawClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let inclusive_range = "TiKV"..="TiDB";
    /// let req = client.scan_keys(inclusive_range.into_owned(), 2);
    /// let result: Vec<Key> = req.await.unwrap();
    /// # });
    /// ```
    pub async fn scan_keys(&self, range: impl Into<BoundRange>, limit: u32) -> Result<Vec<Key>> {
        debug!("invoking raw scan_keys request");
        Ok(self
            .scan_inner(range, limit, true, false)
            .await?
            .into_iter()
            .map(KvPair::into_key)
            .collect())
    }

    /// Create a new 'scan' request that only returns the keys in reverse order.
    ///
    /// Once resolved this request will result in a `Vec` of keys that lies in the specified range.
    ///
    /// If the number of eligible keys are greater than `limit`,
    /// only the first `limit` pairs are returned, ordered by the key.
    ///
    ///
    /// # Examples
    /// ```rust,no_run
    /// # use tikv_client::{Key, Config, RawClient, IntoOwnedRange};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = RawClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let inclusive_range = "TiKV"..="TiDB";
    /// let req = client.scan_keys(inclusive_range.into_owned(), 2);
    /// let result: Vec<Key> = req.await.unwrap();
    /// # });
    /// ```
    pub async fn scan_keys_reverse(
        &self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<Vec<Key>> {
        debug!("invoking raw scan_keys_reverse request");
        Ok(self
            .scan_inner(range, limit, true, true)
            .await?
            .into_iter()
            .map(KvPair::into_key)
            .collect())
    }

    /// Create a new 'batch scan' request.
    ///
    /// Once resolved this request will result in a set of scanners over the given keys.
    ///
    /// **Warning**: This method is experimental. The `each_limit` parameter does not work as expected.
    /// It does not limit the number of results returned of each range,
    /// instead it limits the number of results in each region of each range.
    /// As a result, you may get **more than** `each_limit` key-value pairs for each range.
    /// But you should not miss any entries.
    ///
    /// # Examples
    /// ```rust,no_run
    /// # use tikv_client::{Key, Config, RawClient, IntoOwnedRange};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = RawClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let inclusive_range1 = "TiDB"..="TiKV";
    /// let inclusive_range2 = "TiKV"..="TiSpark";
    /// let iterable = vec![inclusive_range1.into_owned(), inclusive_range2.into_owned()];
    /// let req = client.batch_scan(iterable, 2);
    /// let result = req.await;
    /// # });
    /// ```
    pub async fn batch_scan(
        &self,
        ranges: impl IntoIterator<Item = impl Into<BoundRange>>,
        each_limit: u32,
    ) -> Result<Vec<KvPair>> {
        debug!("invoking raw batch_scan request");
        self.batch_scan_inner(ranges, each_limit, false).await
    }

    /// Create a new 'batch scan' request that only returns the keys.
    ///
    /// Once resolved this request will result in a set of scanners over the given keys.
    ///
    /// **Warning**: This method is experimental.
    /// The `each_limit` parameter does not limit the number of results returned of each range,
    /// instead it limits the number of results in each region of each range.
    /// As a result, you may get **more than** `each_limit` key-value pairs for each range,
    /// but you should not miss any entries.
    ///
    /// # Examples
    /// ```rust,no_run
    /// # use tikv_client::{Key, Config, RawClient, IntoOwnedRange};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = RawClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let inclusive_range1 = "TiDB"..="TiKV";
    /// let inclusive_range2 = "TiKV"..="TiSpark";
    /// let iterable = vec![inclusive_range1.into_owned(), inclusive_range2.into_owned()];
    /// let req = client.batch_scan(iterable, 2);
    /// let result = req.await;
    /// # });
    /// ```
    pub async fn batch_scan_keys(
        &self,
        ranges: impl IntoIterator<Item = impl Into<BoundRange>>,
        each_limit: u32,
    ) -> Result<Vec<Key>> {
        debug!("invoking raw batch_scan_keys request");
        Ok(self
            .batch_scan_inner(ranges, each_limit, true)
            .await?
            .into_iter()
            .map(KvPair::into_key)
            .collect())
    }

    // go: client-go rawkv.Client.CompareAndSwap L2
    /// Create a new *atomic* 'compare and set' request.
    ///
    /// Once resolved this request will result in an atomic `compare and set'
    /// operation for the given key.
    ///
    /// If the value retrived is equal to `current_value`, `new_value` is
    /// written.
    ///
    /// # Return Value
    ///
    /// A tuple is returned if successful: the previous value and whether the
    /// value is swapped
    pub async fn compare_and_swap(
        &self,
        key: impl Into<Key>,
        previous_value: impl Into<Option<Value>>,
        new_value: impl Into<Value>,
    ) -> Result<(Option<Value>, bool)> {
        debug!("invoking raw compare_and_swap request");
        self.assert_atomic()?;
        let key = key.into().encode_keyspace(self.keyspace, KeyMode::Raw);
        let req = new_cas_request(
            key,
            new_value.into(),
            previous_value.into(),
            self.cf.clone(),
        );
        let plan = crate::request::PlanBuilder::new(self.rpc.clone(), self.keyspace, req)
            // CAS is not replay-safe once the outcome is unknown: if the first attempt
            // applied, a retry would compare against the swapped-in value and report
            // `succeed = false` for a write that HAPPENED. Terminal on first sight —
            // and the outcome is unknown BOTH when the server says so
            // (errorpb.UndeterminedResult) and when the dispatch fails after the
            // request may have been sent (a gRPC error), so both are terminal here.
            .retry_multi_region_terminal_on_ambiguous_outcome(self.backoff.clone())
            .merge(CollectSingle)
            .post_process_default()
            .plan();
        plan.execute().await
    }

    pub async fn coprocessor(
        &self,
        copr_name: impl Into<String>,
        copr_version_req: impl Into<String>,
        ranges: impl IntoIterator<Item = impl Into<BoundRange>>,
        request_builder: impl Fn(metapb::Region, Vec<Range<Key>>) -> Vec<u8> + Send + Sync + 'static,
    ) -> Result<Vec<(Vec<Range<Key>>, Vec<u8>)>> {
        let copr_version_req = copr_version_req.into();
        semver::VersionReq::from_str(&copr_version_req)?;
        let ranges = ranges
            .into_iter()
            .map(|range| range.into().encode_keyspace(self.keyspace, KeyMode::Raw));
        let keyspace = self.keyspace;
        let request_builder = move |region, ranges: Vec<Range<Key>>| {
            request_builder(
                region,
                ranges
                    .into_iter()
                    .map(|range| range.truncate_keyspace(keyspace))
                    .collect(),
            )
        };
        let req = new_raw_coprocessor_request(
            copr_name.into(),
            copr_version_req,
            ranges,
            request_builder,
        );
        let plan = crate::request::PlanBuilder::new(self.rpc.clone(), self.keyspace, req)
            .preserve_shard()
            .retry_multi_region(self.backoff.clone())
            .post_process_default()
            .plan();
        Ok(plan
            .execute()
            .await?
            .into_iter()
            .map(|(ranges, data)| (ranges.truncate_keyspace(keyspace), data))
            .collect())
    }

    async fn scan_inner(
        &self,
        range: impl Into<BoundRange>,
        limit: u32,
        key_only: bool,
        reverse: bool,
    ) -> Result<Vec<KvPair>> {
        if limit > MAX_RAW_KV_SCAN_LIMIT {
            return Err(Error::MaxScanLimitExceeded {
                limit,
                max_limit: MAX_RAW_KV_SCAN_LIMIT,
            });
        }
        let range = range.into().encode_keyspace(self.keyspace, KeyMode::Raw);
        let (start_key, end_key) = range.into_keys();
        if is_empty_range(&start_key, end_key.as_ref()) {
            return Ok(Vec::new());
        }

        let backoff = self.backoff.clone();
        let mut result = Vec::new();
        let mut current_limit = limit;
        let mut current_start = start_key.clone();
        let mut current_end = end_key.clone();

        while current_limit > 0 {
            let scan_args = ScanInnerArgs {
                start_key: current_start.clone(),
                end_key: current_end.clone(),
                limit: current_limit,
                key_only,
                reverse,
                backoff: backoff.clone(),
            };
            let (res, next_key) = self.retryable_scan(scan_args).await?;

            let mut kvs = res
                .map(|r| r.kvs.into_iter().map(Into::into).collect::<Vec<KvPair>>())
                .unwrap_or(Vec::new());

            if !kvs.is_empty() {
                current_limit = current_limit.saturating_sub(kvs.len() as u32);
                result.append(&mut kvs);
            }
            if next_key.is_empty() {
                break;
            }
            if reverse {
                if next_key <= start_key {
                    break;
                }
                current_end = Some(next_key);
            } else {
                if end_key
                    .as_ref()
                    .is_some_and(|ek| !ek.is_empty() && ek <= &next_key)
                {
                    break;
                }
                current_start = next_key;
            }
        }

        // limit is a soft limit, so we need check the number of results
        result.truncate(limit as usize);

        // truncate the prefix of keys
        let result = result.truncate_keyspace(self.keyspace);

        Ok(result)
    }

    // go: client-go rawkv.Client.sendReq L2
    async fn retryable_scan(
        &self,
        mut scan_args: ScanInnerArgs,
    ) -> Result<(Option<RawScanResponse>, Key)> {
        let start_key = scan_args.start_key;
        let end_key = scan_args.end_key;
        let reverse = scan_args.reverse;
        let mut attempt = 0usize;
        loop {
            let region = if reverse {
                let empty = Key::EMPTY;
                let lookup_end = end_key.as_ref().unwrap_or(&empty);
                self.rpc.clone().region_for_end_key(lookup_end).await?
            } else {
                self.rpc.clone().region_for_key(&start_key).await?
            };
            let ver_id = region.ver_id();
            let store = match self.rpc.clone().map_region_to_store(region.clone()).await {
                Ok(store) => store,
                Err(err) => {
                    if let Ok(store_id) = region.get_store_id() {
                        if plan::is_grpc_error(&err) {
                            plan::check_store_liveness(&self.rpc, store_id).await;
                        }
                        self.rpc.invalidate_store_cache(store_id).await;
                    }
                    self.rpc.invalidate_region_cache(ver_id).await;
                    let kind = if plan::is_grpc_error(&err) {
                        crate::metrics::BackoffType::TikvRpc
                    } else {
                        crate::metrics::BackoffType::RegionMiss
                    };
                    backoff_or_last(&mut scan_args.backoff, kind, err).await?;
                    attempt += 1;
                    continue;
                }
            };
            let mut request = new_raw_scan_request(
                (start_key.clone(), end_key.clone()).into(),
                scan_args.limit,
                scan_args.key_only,
                reverse,
                self.cf.clone(),
            );
            if attempt > 0 {
                request
                    .context
                    .get_or_insert_with(Default::default)
                    .is_retry_request = true;
            }
            let resp = self.do_store_scan(store.clone(), request).await;
            match resp {
                Ok(mut r) => {
                    if let Some(err) = r.region_error() {
                        // Shared region-error retry policy (`plan::retry_on_region_error`): charges
                        // `self.backoff` on every non-`EpochNotMatch::Updated` retry (skipping only
                        // the sleep for resolved-in-place errors such as `NotLeader(Some(..))` /
                        // `DataIsNotReady`), so persistent in-place errors cannot spin unbounded,
                        // and terminal region errors return immediately.
                        if let Err(exhausted_err) = plan::retry_on_region_error(
                            self.rpc.clone(),
                            &mut scan_args.backoff,
                            err,
                            store.clone(),
                            false,
                            || {},
                        )
                        .await
                        {
                            return Err(match exhausted_err {
                                Error::BackoffExhausted { last, .. } => *last,
                                other => other,
                            });
                        }
                        attempt += 1;
                        continue;
                    }
                    let next_key = if reverse {
                        region.start_key()
                    } else {
                        region.end_key()
                    };
                    return Ok((Some(r), next_key));
                }
                Err(err) if plan::is_grpc_error(&err) => {
                    match plan::grpc_error_action(&err) {
                        plan::GrpcErrorAction::TryNextPeerAndInvalidate => {
                            if let Ok(store_id) = region.get_store_id() {
                                plan::check_store_liveness(&self.rpc, store_id).await;
                                self.rpc.invalidate_store_cache(store_id).await;
                            }
                            self.rpc.invalidate_region_cache(ver_id).await;
                            backoff_or_last(
                                &mut scan_args.backoff,
                                crate::metrics::BackoffType::TikvRpc,
                                err,
                            )
                            .await?;
                        }
                        plan::GrpcErrorAction::TryNextPeer => {
                            self.rpc.invalidate_region_cache(ver_id).await;
                            backoff_or_last(
                                &mut scan_args.backoff,
                                crate::metrics::BackoffType::TikvRpc,
                                err,
                            )
                            .await?;
                        }
                        plan::GrpcErrorAction::Return => return Err(err),
                    }
                    attempt += 1;
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
    }

    async fn do_store_scan(
        &self,
        store: RegionStore,
        scan_request: RawScanRequest,
    ) -> Result<RawScanResponse> {
        crate::request::PlanBuilder::new(self.rpc.clone(), self.keyspace, scan_request)
            .single_region_with_store(store.clone())
            .await?
            .plan()
            .execute()
            .await
    }

    async fn batch_scan_inner(
        &self,
        ranges: impl IntoIterator<Item = impl Into<BoundRange>>,
        each_limit: u32,
        key_only: bool,
    ) -> Result<Vec<KvPair>> {
        if each_limit > MAX_RAW_KV_SCAN_LIMIT {
            return Err(Error::MaxScanLimitExceeded {
                limit: each_limit,
                max_limit: MAX_RAW_KV_SCAN_LIMIT,
            });
        }

        let ranges = ranges
            .into_iter()
            .map(|range| range.into().encode_keyspace(self.keyspace, KeyMode::Raw));

        let request = new_raw_batch_scan_request(ranges, each_limit, key_only, self.cf.clone());
        let plan = crate::request::PlanBuilder::new(self.rpc.clone(), self.keyspace, request)
            .retry_multi_region(self.backoff.clone())
            .merge(Collect)
            .plan();
        plan.execute().await.map(|r| {
            r.into_iter()
                .map(|pair| pair.truncate_keyspace(self.keyspace))
                .collect()
        })
    }

    fn assert_non_atomic(&self) -> Result<()> {
        if !self.atomic {
            Ok(())
        } else {
            Err(Error::UnsupportedMode)
        }
    }

    fn assert_atomic(&self) -> Result<()> {
        if self.atomic {
            Ok(())
        } else {
            Err(Error::UnsupportedMode)
        }
    }
}

fn is_empty_range(start: &Key, end: Option<&Key>) -> bool {
    end.is_some_and(|e| !e.is_empty() && start >= e)
}

async fn backoff_or_last(
    backoff: &mut Backoff,
    kind: crate::metrics::BackoffType,
    err: Error,
) -> Result<()> {
    if let Err(exhausted_err) = backoff.backoff(kind, err).await {
        return Err(match exhausted_err {
            Error::BackoffExhausted { last, .. } => *last,
            other => other,
        });
    }
    Ok(())
}

#[derive(Clone)]
struct ScanInnerArgs {
    start_key: Key,
    end_key: Option<Key>,
    limit: u32,
    key_only: bool,
    reverse: bool,
    backoff: Backoff,
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use super::*;
    use crate::mock::MockKvClient;
    use crate::mock::MockPdClient;
    use crate::proto::kvrpcpb;
    use crate::Result;

    #[rstest::rstest]
    #[case::forward(false)]
    #[case::reverse(true)]
    #[tokio::test]
    async fn scan_with_keyspace_stops_after_final_region(#[case] reverse: bool) -> Result<()> {
        let request_count = Arc::new(AtomicUsize::new(0));
        let dispatched = request_count.clone();
        let keyspace = Keyspace::Enable { keyspace_id: 0 };
        // An open-ended keyspace scan has an encoded upper bound, but the final
        // region has an empty end key.
        let encoded_key: Vec<u8> = Key::from(vec![251])
            .encode_keyspace(keyspace, KeyMode::Raw)
            .into();
        let mut final_region = MockPdClient::region3();
        Arc::make_mut(&mut final_region.region).start_key.clear();
        let final_region_end = final_region.clone();
        let pd_client = Arc::new(
            MockPdClient::new(MockKvClient::with_dispatch_hook(move |req: &dyn Any| {
                let req = req.downcast_ref::<kvrpcpb::RawScanRequest>().unwrap();
                assert_eq!(
                    dispatched.fetch_add(1, Ordering::SeqCst),
                    0,
                    "scan issued another request"
                );
                assert_eq!(req.reverse, reverse);
                if reverse {
                    assert!(!req.start_key.is_empty());
                    assert_eq!(req.end_key, encoded_key);
                } else {
                    assert_eq!(req.start_key, encoded_key);
                    assert!(!req.end_key.is_empty());
                }
                Ok(Box::new(kvrpcpb::RawScanResponse {
                    kvs: vec![kvrpcpb::KvPair {
                        key: encoded_key.clone(),
                        value: vec![42],
                        ..Default::default()
                    }],
                    ..Default::default()
                }) as Box<dyn Any>)
            }))
            .with_region_for_key_hook(move |_| Ok(final_region.clone()))
            .with_region_for_end_key_hook(move |_| Ok(final_region_end.clone())),
        );
        let client = Client {
            rpc: pd_client,
            cf: None,
            backoff: DEFAULT_REGION_BACKOFF,
            atomic: false,
            keyspace,
        };

        let pairs = if reverse {
            client.scan_reverse(vec![251].., 2).await?
        } else {
            client.scan(vec![251].., 2).await?
        };
        assert_eq!(pairs, vec![KvPair(vec![251].into(), vec![42])]);
        assert_eq!(request_count.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[tokio::test]
    async fn raw_scan_exhaustion_preserves_region_error() {
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |_: &dyn Any| {
                Ok(Box::new(kvrpcpb::RawScanResponse {
                    region_error: Some(Box::new(crate::proto::errorpb::Error {
                        message: "raw-scan-not-leader".to_owned(),
                        not_leader: Some(crate::proto::errorpb::NotLeader::default()),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let client = Client {
            rpc: pd_client,
            cf: None,
            backoff: DEFAULT_REGION_BACKOFF,
            atomic: false,
            keyspace: Keyspace::Disable,
        };

        let start = crate::util::log::test_logger::checkpoint();
        let err = client
            .retryable_scan(ScanInnerArgs {
                start_key: Key::from(vec![1]),
                end_key: Some(Key::from(vec![2])),
                limit: 10,
                key_only: false,
                reverse: false,
                backoff: Backoff::time_budget(2).start(),
            })
            .await
            .unwrap_err();
        assert!(
            matches!(&err, Error::RegionError(re) if re.message == "raw-scan-not-leader"),
            "expected original RegionError preserved on exhaustion, got {err:?}"
        );
        let records = crate::util::log::test_logger::since(start);
        assert!(records.iter().any(|r| {
            r.level == log::Level::Warn
                && r.message
                    .starts_with("regionScheduling backoffer.maxSleep 2ms is exceeded, errors:")
                && r.message.contains("raw-scan-not-leader")
        }));
    }

    #[tokio::test]
    async fn test_batch_put_with_ttl() -> Result<()> {
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.downcast_ref::<kvrpcpb::RawBatchPutRequest>().is_some() {
                    let resp = kvrpcpb::RawBatchPutResponse {
                        ..Default::default()
                    };
                    Ok(Box::new(resp) as Box<dyn Any>)
                } else {
                    unreachable!()
                }
            },
        )));
        let client = Client {
            rpc: pd_client,
            cf: Some(ColumnFamily::Default),
            backoff: DEFAULT_REGION_BACKOFF,
            atomic: false,
            keyspace: Keyspace::Enable { keyspace_id: 0 },
        };
        let pairs = vec![
            KvPair(vec![11].into(), vec![12]),
            KvPair(vec![11].into(), vec![12]),
        ];
        let ttls = vec![0, 0];
        assert!(client.batch_put_with_ttl(pairs, ttls).await.is_ok());
        Ok(())
    }

    #[tokio::test]
    async fn test_raw_coprocessor() -> Result<()> {
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(req) = req.downcast_ref::<kvrpcpb::RawCoprocessorRequest>() {
                    assert_eq!(req.copr_name, "example");
                    assert_eq!(req.copr_version_req, "0.1.0");
                    let resp = kvrpcpb::RawCoprocessorResponse {
                        data: req.data.clone(),
                        ..Default::default()
                    };
                    Ok(Box::new(resp) as Box<dyn Any>)
                } else {
                    unreachable!()
                }
            },
        )));
        let client = Client {
            rpc: pd_client,
            cf: Some(ColumnFamily::Default),
            backoff: DEFAULT_REGION_BACKOFF,
            atomic: false,
            keyspace: Keyspace::Enable { keyspace_id: 0 },
        };
        let resps = client
            .coprocessor(
                "example",
                "0.1.0",
                vec![vec![5]..vec![15], vec![20]..vec![]],
                |region, ranges| format!("{:?}:{:?}", region.id, ranges).into_bytes(),
            )
            .await?;
        let resps: Vec<_> = resps
            .into_iter()
            .map(|(ranges, data)| (ranges, String::from_utf8(data).unwrap()))
            .collect();
        assert_eq!(
            resps,
            vec![(
                vec![
                    Key::from(vec![5])..Key::from(vec![15]),
                    Key::from(vec![20])..Key::from(vec![])
                ],
                "2:[Key(05)..Key(0F), Key(14)..Key()]".to_string(),
            ),]
        );
        Ok(())
    }

    #[tokio::test]
    async fn raw_scan_reverse_multi_region_steps_backward_and_respects_limit() -> Result<()> {
        use std::sync::Mutex;

        // MockPdClient has 3 regions:
        // R1: [0]..[10], R2: [10]..[250, 250], R3: [250, 250]..[]
        let seen_regions = Arc::new(Mutex::new(Vec::<u64>::new()));
        let seen_hook = seen_regions.clone();
        let store_data: Vec<(Vec<u8>, Vec<u8>)> = vec![
            (vec![2], b"v2".to_vec()),
            (vec![8], b"v8".to_vec()),
            (vec![15], b"v15".to_vec()),
            (vec![20], b"v20".to_vec()),
            (vec![250, 251], b"v251".to_vec()),
            (vec![251], b"v251b".to_vec()),
        ];
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                let req = req.downcast_ref::<kvrpcpb::RawScanRequest>().unwrap();
                assert!(req.reverse);
                let region_id = req.context.as_ref().unwrap().region_id;
                seen_hook.lock().unwrap().push(region_id);
                let (r_start, r_end): (&[u8], &[u8]) = match region_id {
                    1 => (&[], &[10]),
                    2 => (&[10], &[250, 250]),
                    3 => (&[250, 250], &[]),
                    other => panic!("unexpected region_id {other}"),
                };
                // Reverse scan returns keys in [max(r_start, req.end_key), min(r_end, req.start_key))
                // in descending order up to req.limit.
                let lower = if req.end_key.as_slice() > r_start {
                    req.end_key.as_slice()
                } else {
                    r_start
                };
                let upper = match (r_end.is_empty(), req.start_key.is_empty()) {
                    (true, true) => None,
                    (true, false) => Some(req.start_key.as_slice()),
                    (false, true) => Some(r_end),
                    (false, false) => Some(r_end.min(req.start_key.as_slice())),
                };
                let kvs: Vec<kvrpcpb::KvPair> = store_data
                    .iter()
                    .rev()
                    .filter(|(k, _)| {
                        k.as_slice() >= lower && upper.is_none_or(|u| k.as_slice() < u)
                    })
                    .take(req.limit as usize)
                    .map(|(k, v)| kvrpcpb::KvPair {
                        key: k.clone(),
                        value: if req.key_only { vec![] } else { v.clone() },
                        ..Default::default()
                    })
                    .collect();
                Ok(Box::new(kvrpcpb::RawScanResponse {
                    kvs,
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));

        let client = Client {
            rpc: pd_client,
            cf: None,
            backoff: DEFAULT_REGION_BACKOFF,
            atomic: false,
            keyspace: Keyspace::Disable,
        };

        // 1. Open-ended reverse scan across all 3 regions returns strictly descending global order.
        let all = client.scan_reverse(vec![1].., 10).await?;
        let keys: Vec<Vec<u8>> = all.into_iter().map(|p| p.0.into()).collect();
        assert_eq!(
            keys,
            vec![
                vec![251],
                vec![250, 251],
                vec![20],
                vec![15],
                vec![8],
                vec![2]
            ]
        );
        assert_eq!(*seen_regions.lock().unwrap(), vec![3, 2, 1]);

        // 2. Limit filling in R3 stops early without touching R2 or R1.
        seen_regions.lock().unwrap().clear();
        let top2 = client.scan_keys_reverse(vec![1].., 2).await?;
        let top2_bytes: Vec<Vec<u8>> = top2.into_iter().map(Into::into).collect();
        assert_eq!(top2_bytes, vec![vec![251], vec![250, 251]]);
        assert_eq!(*seen_regions.lock().unwrap(), vec![3]);

        // 3. Bounded reverse scan [15, 251) stops at R2 without touching R1.
        seen_regions.lock().unwrap().clear();
        let bounded = client.scan_keys_reverse(vec![15]..vec![251], 10).await?;
        let bounded_bytes: Vec<Vec<u8>> = bounded.into_iter().map(Into::into).collect();
        assert_eq!(bounded_bytes, vec![vec![250, 251], vec![20], vec![15]]);
        assert_eq!(*seen_regions.lock().unwrap(), vec![3, 2]);
        Ok(())
    }

    #[tokio::test]
    async fn raw_scan_retries_grpc_error_uses_client_backoff_and_routes_region_backoff() {
        use std::sync::Mutex;

        // 1. Transient gRPC Unavailable triggers retry with is_retry_request = true and succeeds.
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_hook = attempts.clone();
        let retry_flags = Arc::new(Mutex::new(Vec::<bool>::new()));
        let retry_hook = retry_flags.clone();
        let pd_grpc = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                let req = req.downcast_ref::<kvrpcpb::RawScanRequest>().unwrap();
                retry_hook
                    .lock()
                    .unwrap()
                    .push(req.context.as_ref().is_some_and(|c| c.is_retry_request));
                if attempts_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Err(Error::GrpcAPI(tonic::Status::unavailable("store down")));
                }
                Ok(Box::new(kvrpcpb::RawScanResponse {
                    kvs: vec![kvrpcpb::KvPair {
                        key: vec![1],
                        value: b"ok".to_vec(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let client_retry = Client {
            rpc: pd_grpc,
            cf: None,
            backoff: Backoff::no_jitter_backoff(1, 5, 3),
            atomic: false,
            keyspace: Keyspace::Disable,
        };
        let res = client_retry.scan(vec![1]..vec![5], 1).await.unwrap();
        assert_eq!(res, vec![KvPair(vec![1].into(), b"ok".to_vec())]);
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert_eq!(*retry_flags.lock().unwrap(), vec![false, true]);

        // 2. `self.backoff` is honored (`Backoff::no_backoff()` aborts after 1 attempt instead of
        //    silently using DEFAULT_STORE_BACKOFF).
        let no_retry_calls = Arc::new(AtomicUsize::new(0));
        let no_retry_hook = no_retry_calls.clone();
        let pd_no_retry = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |_: &dyn Any| {
                no_retry_hook.fetch_add(1, Ordering::SeqCst);
                Err(Error::GrpcAPI(tonic::Status::unavailable("down")))
            },
        )));
        let client_no_retry = Client {
            rpc: pd_no_retry,
            cf: None,
            backoff: Backoff::no_backoff(),
            atomic: false,
            keyspace: Keyspace::Disable,
        };
        assert!(client_no_retry.scan(vec![1]..vec![5], 1).await.is_err());
        assert_eq!(no_retry_calls.load(Ordering::SeqCst), 1);

        // 3. Region-error backoff routing: `ReadIndexNotReady` charges `regionScheduling` (not
        //    `regionMiss`), `ServerIsBusy` charges `serverBusy` (excluded from `time_budget(2)`),
        //    and terminal `RaftEntryTooLarge` fails immediately with 0 retries.
        let sched_pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |_: &dyn Any| {
                Ok(Box::new(kvrpcpb::RawScanResponse {
                    region_error: Some(Box::new(crate::proto::errorpb::Error {
                        message: "read-index-not-ready".to_owned(),
                        read_index_not_ready: Some(
                            crate::proto::errorpb::ReadIndexNotReady::default(),
                        ),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let sched_client = Client {
            rpc: sched_pd,
            cf: None,
            backoff: Backoff::time_budget(2).start(),
            atomic: false,
            keyspace: Keyspace::Disable,
        };
        let log_start = crate::util::log::test_logger::checkpoint();
        assert!(sched_client.scan(vec![1]..vec![5], 1).await.is_err());
        let records = crate::util::log::test_logger::since(log_start);
        assert!(
            records
                .iter()
                .any(|r| r.message.starts_with("regionScheduling backoffer.maxSleep")),
            "expected regionScheduling backoff log, got: {records:?}"
        );

        let busy_calls = Arc::new(AtomicUsize::new(0));
        let busy_hook = busy_calls.clone();
        let busy_pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |_: &dyn Any| {
                if busy_hook.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Ok(Box::new(kvrpcpb::RawScanResponse {
                        region_error: Some(Box::new(crate::proto::errorpb::Error {
                            message: "busy".to_owned(),
                            server_is_busy: Some(crate::proto::errorpb::ServerIsBusy::default()),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }) as Box<dyn Any>);
                }
                Ok(Box::new(kvrpcpb::RawScanResponse {
                    kvs: vec![kvrpcpb::KvPair {
                        key: vec![1],
                        value: b"after-busy".to_vec(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let busy_client = Client {
            rpc: busy_pd,
            cf: None,
            backoff: Backoff::time_budget(1).start(),
            atomic: false,
            keyspace: Keyspace::Disable,
        };
        assert_eq!(
            busy_client.scan(vec![1]..vec![5], 1).await.unwrap(),
            vec![KvPair(vec![1].into(), b"after-busy".to_vec())]
        );
        assert_eq!(busy_calls.load(Ordering::SeqCst), 2);

        let term_calls = Arc::new(AtomicUsize::new(0));
        let term_hook = term_calls.clone();
        let term_pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |_: &dyn Any| {
                term_hook.fetch_add(1, Ordering::SeqCst);
                Ok(Box::new(kvrpcpb::RawScanResponse {
                    region_error: Some(Box::new(crate::proto::errorpb::Error {
                        message: "too large".to_owned(),
                        raft_entry_too_large: Some(
                            crate::proto::errorpb::RaftEntryTooLarge::default(),
                        ),
                        ..Default::default()
                    })),
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let term_client = Client {
            rpc: term_pd,
            cf: None,
            backoff: Backoff::no_jitter_backoff(1, 5, 5),
            atomic: false,
            keyspace: Keyspace::Disable,
        };
        assert!(term_client.scan(vec![1]..vec![5], 1).await.is_err());
        assert_eq!(term_calls.load(Ordering::SeqCst), 1);

        // 4. Resolved-in-place region errors (`DataIsNotReady`, `NotLeader { leader: Some(..) }`)
        //    still charge `self.backoff` (skipping only the sleep), so persistent in-place errors
        //    terminate once the client backoff exhausts instead of spinning in a 0 ms loop.
        for (name, region_error) in [
            (
                "data-is-not-ready",
                crate::proto::errorpb::Error {
                    message: "data is not ready".to_owned(),
                    data_is_not_ready: Some(crate::proto::errorpb::DataIsNotReady::default()),
                    ..Default::default()
                },
            ),
            (
                "not-leader-same-peer",
                crate::proto::errorpb::Error {
                    message: "not leader".to_owned(),
                    not_leader: Some(crate::proto::errorpb::NotLeader {
                        region_id: 1,
                        leader: Some(crate::proto::metapb::Peer {
                            id: 1,
                            store_id: 41,
                            ..Default::default()
                        }),
                    }),
                    ..Default::default()
                },
            ),
        ] {
            const MAX_CALLS: usize = 64;
            for (backoff, expected_calls) in [
                (Backoff::no_backoff(), 1usize),
                (Backoff::no_jitter_backoff(1, 5, 3), 4usize),
            ] {
                let calls = Arc::new(AtomicUsize::new(0));
                let calls_hook = calls.clone();
                let region_error = region_error.clone();
                let pd = Arc::new(
                    MockPdClient::new(MockKvClient::with_dispatch_hook(move |_: &dyn Any| {
                        // The mock dispatch never yields, so a runtime timeout cannot fire if
                        // the retry loop regresses into an unbounded 0 ms spin. Cap the call
                        // count instead and fail with a clear message.
                        let n = calls_hook.fetch_add(1, Ordering::SeqCst) + 1;
                        assert!(
                            n <= MAX_CALLS,
                            "{name}: retryable_scan spun without exhausting backoff ({n} calls)"
                        );
                        Ok(Box::new(kvrpcpb::RawScanResponse {
                            region_error: Some(Box::new(region_error.clone())),
                            ..Default::default()
                        }) as Box<dyn Any>)
                    }))
                    // Leader hint names the same peer every time (stale hint / election ping-pong).
                    .with_update_leader_hook(|_, _| Ok(())),
                );
                let client = Client {
                    rpc: pd,
                    cf: None,
                    backoff,
                    atomic: false,
                    keyspace: Keyspace::Disable,
                };
                let res = client.scan(vec![1]..vec![5], 1).await;
                assert!(
                    res.is_err(),
                    "{name}: expected error after backoff exhaustion"
                );
                assert_eq!(
                    calls.load(Ordering::SeqCst),
                    expected_calls,
                    "{name}: unexpected attempt count"
                );
            }
        }
    }

    #[tokio::test]
    async fn raw_scan_and_delete_range_skip_empty_or_inverted_bounds() -> Result<()> {
        let rpc_calls = Arc::new(AtomicUsize::new(0));
        let calls_hook = rpc_calls.clone();
        let pd = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |_: &dyn Any| {
                calls_hook.fetch_add(1, Ordering::SeqCst);
                panic!("must not dispatch RPC for empty or inverted range");
            },
        )));
        for keyspace in [Keyspace::Disable, Keyspace::Enable { keyspace_id: 0 }] {
            let client = Client {
                rpc: pd.clone(),
                cf: None,
                backoff: DEFAULT_REGION_BACKOFF,
                atomic: false,
                keyspace,
            };
            assert!(client
                .scan(b"b".to_vec()..b"a".to_vec(), 10)
                .await?
                .is_empty());
            assert!(client
                .scan(b"a".to_vec()..b"a".to_vec(), 10)
                .await?
                .is_empty());
            assert!(client
                .scan_reverse(b"b".to_vec()..b"a".to_vec(), 10)
                .await?
                .is_empty());
            assert!(client
                .scan_reverse(b"a".to_vec()..b"a".to_vec(), 10)
                .await?
                .is_empty());
            client.delete_range(b"b".to_vec()..b"a".to_vec()).await?;
            client.delete_range(b"a".to_vec()..b"a".to_vec()).await?;
        }
        assert_eq!(rpc_calls.load(Ordering::SeqCst), 0);
        Ok(())
    }
}
