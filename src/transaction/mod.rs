// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.

//! Transactional related functionality.
//!
//! Using the [`TransactionClient`](client::Client) you can utilize TiKV's transactional interface.
//!
//! This interface offers SQL-like transactions on top of the raw interface.
//!
//! **Warning:** It is not advisable to use both raw and transactional functionality in the same keyspace.

pub use crate::request::ReplicaRead;
pub use crate::request::ReplicaReadType;
pub use client::Client;
pub use client::ProtoLockInfo;
pub use coprocessor::DEFAULT_COPROCESSOR_TIMEOUT;
pub use coprocessor::REQ_TYPE_ANALYZE;
pub use coprocessor::REQ_TYPE_CHECKSUM;
pub use coprocessor::REQ_TYPE_DAG;
pub(crate) use lock::expand_shared_lock;
pub(crate) use lock::low_resolution_timestamp;
pub(crate) use lock::resolve_locks_for_read;
pub(crate) use lock::resolve_locks_impl;
pub(crate) use lock::resolve_locks_with_expiry;
pub(crate) use lock::HasLocks;
pub(crate) use lock::LockBackoff;
pub(crate) use lock::PartialBatchGet;
pub use lock::ReadLockHints;
pub use snapshot::Snapshot;
pub use sync_client::SyncTransactionClient;
pub use sync_snapshot::SyncSnapshot;
pub use sync_transaction::SyncTransaction;
pub use transaction::CheckLevel;
#[doc(hidden)]
pub use transaction::HeartbeatOption;
pub use transaction::KVScanner;
pub use transaction::Mutation;
pub use transaction::PageStatus;
pub use transaction::ScanOptions;
pub use transaction::Scanner;
pub use transaction::SchemaValidator;
pub use transaction::Transaction;
pub use transaction::TransactionOptions;

mod buffer;
mod client;
mod copr_sender;
pub(crate) mod coprocessor;
pub use copr_sender::CopRpcContext;
pub use copr_sender::CopSendOptions;
pub use copr_sender::CopSendResult;
pub use copr_sender::CopSender;
pub use copr_sender::CopStaleRead;
pub use copr_sender::RegionLocation;
mod diag;
pub use diag::DiagClient;
pub use diag::DEFAULT_GRPC_CONNECT_TIMEOUT;
mod lock;
mod lost_replies;
pub(crate) use lost_replies::LostReplies;
pub mod lowering;
mod requests;
pub(crate) use lock::reject_shared_locks;
pub use lock::LockResolver;
pub use lock::LockResolverState;
pub use lock::ResolveLocksContext;
pub use lock::ResolveLocksOptions;
pub use lock::ResolvingLock;
pub(crate) use lock::ResolvingLocksGuard;
pub(crate) use requests::new_store_safe_ts_request;
pub(crate) use requests::BATCH_GET_SIZE;
mod snapshot;
mod sync_client;
mod sync_snapshot;
mod sync_transaction;
#[allow(clippy::module_inception)]
mod transaction;
