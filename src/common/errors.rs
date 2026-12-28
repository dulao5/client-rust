// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.

use std::result;

use thiserror::Error;

use crate::proto::kvrpcpb;
use crate::region::RegionVerId;
use crate::BoundRange;

/// Protobuf-generated region-level error returned by TiKV.
///
/// This type is generated from TiKV's protobuf definitions and may change in a
/// future release even if the wire format is compatible.
#[doc(inline)]
pub use crate::proto::errorpb::Error as ProtoRegionError;

/// Protobuf-generated per-key error returned by TiKV.
///
/// This type is generated from TiKV's protobuf definitions and may change in a
/// future release even if the wire format is compatible.
#[doc(inline)]
pub use crate::proto::kvrpcpb::KeyError as ProtoKeyError;

/// An error originating from the TiKV client or dependencies.
#[derive(Debug, Error)]
#[allow(clippy::large_enum_variant)]
pub enum Error {
    /// Feature is not implemented.
    #[error("Unimplemented feature")]
    Unimplemented,
    /// Duplicate key insertion happens.
    #[error("Duplicate key insertion")]
    DuplicateKeyInsertion,
    /// Failed to resolve a lock
    #[error("Failed to resolve lock")]
    ResolveLockError(Vec<kvrpcpb::LockInfo>),
    /// Will raise this error when using a pessimistic txn only operation on an optimistic txn
    #[error("Invalid operation for this type of transaction")]
    InvalidTransactionType,
    /// It's not allowed to perform operations in a transaction after it has been committed or rolled back.
    #[error("Cannot read or write data after any attempt to commit or roll back the transaction")]
    OperationAfterCommitError,
    /// We tried to use 1pc for a transaction, but it didn't work. Probably should have used 2pc.
    #[error("1PC transaction could not be committed.")]
    OnePcFailure,
    /// An operation requires a primary key, but the transaction was empty.
    #[error("transaction has no primary key")]
    NoPrimaryKey,
    /// For raw client, operation is not supported in atomic/non-atomic mode.
    #[error(
        "The operation is not supported in current mode, please consider using RawClient with or without atomic mode"
    )]
    UnsupportedMode,
    #[error("There is no current_regions in the EpochNotMatch error")]
    NoCurrentRegions,
    #[error("The specified entry is not found in the region cache")]
    EntryNotFoundInRegionCache,
    /// Wraps a `std::io::Error`.
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    /// Wraps a `std::io::Error`.
    #[error("tokio channel error: {0}")]
    Channel(#[from] tokio::sync::oneshot::error::RecvError),
    /// Wraps a `grpcio::Error`.
    #[error("gRPC error: {0}")]
    Grpc(#[from] tonic::transport::Error),
    /// Wraps a `reqwest::Error`.
    /// Wraps a `grpcio::Error`.
    #[error("gRPC api error: {0}")]
    GrpcAPI(#[from] tonic::Status),
    /// Wraps a `grpcio::Error`.
    #[error("url error: {0}")]
    Url(#[from] tonic::codegen::http::uri::InvalidUri),
    /// Represents that a futures oneshot channel was cancelled.
    #[error("A futures oneshot channel was canceled. {0}")]
    Canceled(#[from] futures::channel::oneshot::Canceled),
    /// Errors caused by changes of region information
    #[error("Region error: {0:?}")]
    RegionError(Box<ProtoRegionError>),
    // go: client-go error.ErrPDServerTimeout.Error L3
    /// A read's retry budget ([`Backoff::time_budget`](crate::Backoff::time_budget)) ran out.
    /// `kind` is the kind of error it slept on longest, which client-go turns into the error
    /// it returns (`longestSleepCfg`, config/retry/backoff.go:175-180; see
    /// [`BackoffType::go_config`](crate::metrics::BackoffType::go_config)); `last` is the
    /// error the last attempt met.
    #[error("{} backoff budget exceeded, last error: {last}", kind.go_config())]
    BackoffExhausted {
        kind: crate::metrics::BackoffType,
        last: Box<Error>,
    },
    // go: client-go error.IsErrorUndetermined L2
    /// Whether the transaction is committed or not is undetermined
    #[error("Whether the transaction is committed or not is undetermined")]
    UndeterminedError(Box<Error>),
    // go: client-go error.ErrAssertionFailed.Error L3
    // go: client-go error.ErrDeadlock.Error L3
    // go: client-go error.ErrKeyExist.Error L3
    // go: client-go error.ErrRetryable.Error L3
    // go: client-go error.ErrWriteConflict.Error L3
    // go: client-go txnlock.primaryMismatch.Error L2
    /// Wraps a per-key error returned by TiKV.
    #[error("{0:?}")]
    KeyError(Box<ProtoKeyError>),
    /// Errors the server reported about the request itself — one per affected key,
    /// or one per failed raw operation.
    ///
    /// Elements are [`Error::KeyError`] for transactional endpoints (from a
    /// `kvrpcpb::KeyError` field) or [`Error::KvError`] for raw endpoints (from a
    /// string `error` field). Match both if you handle raw and transactional
    /// requests through one path.
    ///
    /// Which of this and [`Error::MultipleRegionErrors`] you receive is decided by
    /// *what the server reported*, never by how the request's plan happened to be
    /// composed — matching on one of them is therefore sufficient to handle that
    /// class of failure.
    #[error("Multiple key errors: {0:?}")]
    MultipleKeyErrors(Vec<Error>),
    /// Multiple region errors returned by TiKV. Every element is a
    /// [`Error::RegionError`]. See [`Error::MultipleKeyErrors`].
    #[error("Multiple region errors: {0:?}")]
    MultipleRegionErrors(Vec<Error>),
    /// Invalid ColumnFamily
    #[error("Unsupported column family {}", _0)]
    ColumnFamilyError(String),
    /// Can't join tokio tasks
    #[error("Failed to join tokio tasks")]
    JoinError(#[from] tokio::task::JoinError),
    /// No region is found for the given key.
    #[error("Region is not found for key: {:?}", key)]
    RegionForKeyNotFound { key: Vec<u8> },
    #[error("Region is not found for range: {:?}", range)]
    RegionForRangeNotFound { range: BoundRange },
    /// No region is found for the given id. note: distinguish it with the RegionNotFound error in errorpb.
    #[error("Region {} is not found in the response", region_id)]
    RegionNotFoundInResponse { region_id: u64 },
    /// No leader is found for the given id.
    #[error("Leader of region {} is not found", region.id)]
    LeaderNotFound { region: RegionVerId },
    /// Scan limit exceeds the maximum
    #[error("Limit {} exceeds max scan limit {}", limit, max_limit)]
    MaxScanLimitExceeded { limit: u32, max_limit: u32 },
    #[error("Invalid Semver string: {0:?}")]
    InvalidSemver(#[from] semver::Error),
    /// A string error returned by TiKV server
    #[error("Kv error. {}", message)]
    KvError { message: String },
    #[error("{}", message)]
    InternalError { message: String },
    /// The server returned a response that violates a protocol invariant. Acting on such
    /// a response could corrupt transaction state, so the operation is aborted instead.
    #[error("protocol violation: {}", message)]
    ProtocolViolation { message: String },
    #[error("{0}")]
    StringError(String),
    // go: client-go error.NewErrPDServerTimeout L3
    /// A PD client transport, connection, or TSO failure (no source-location prefix).
    #[error("{0}")]
    PdClientError(String),
    #[error("PessimisticLock error: {:?}", inner)]
    PessimisticLockError {
        inner: Box<Error>,
        success_keys: Vec<Vec<u8>>,
    },
    #[error("Keyspace not found: {0}")]
    KeyspaceNotFound(String),
    // go: client-go txnlock.txnNotFoundErr.Error L2
    #[error("Transaction not found error: {:?}", _0)]
    TxnNotFound(kvrpcpb::TxnNotFound),
    /// Attempted to create or use the sync client (including calling its methods) from within a Tokio async runtime context
    #[error(
        "Nested Tokio runtime detected: cannot use SyncTransactionClient from within an async context. \
Use the async TransactionClient instead, or create and use SyncTransactionClient outside of any Tokio runtime.{0}"
    )]
    NestedRuntimeError(String),
    // go: client-go oracle.ErrFutureTSRead.Error L1
    /// Read timestamp is ahead of the latest TSO allocated by PD (client-go `oracle.ErrFutureTSRead`).
    #[error(
        "cannot set read timestamp to a future time, readTS: {read_ts}, currentTS: {current_ts}"
    )]
    FutureTsRead { read_ts: u64, current_ts: u64 },
    // go: client-go oracle.ErrLatestStaleRead.Error L1
    /// `u64::MAX` cannot be used as a stale read timestamp (client-go `oracle.ErrLatestStaleRead`).
    #[error("cannot set read ts to max uint64 for stale read")]
    LatestStaleRead,
    /// Read timestamp is outside the valid signed 64-bit TSO range (`MaxInt64 <= readTS < MaxUint64`).
    #[error("MaxInt64 <= readTS < MaxUint64, readTS={read_ts}")]
    ReadTsOutOfRange { read_ts: u64 },
    // go: pd/client errs.ErrClientGetResourceGroup.Error L2
    /// PD failed to find or fetch the requested resource group (`pd/client`
    /// `ErrClientGetResourceGroup` / `NewResourceGroupNotExistErr`).
    #[error("{message}")]
    ResourceGroupError { name: String, message: String },
    // go: pd/client errs.ErrClientResourceGroupConfigUnavailable L1
    /// The settings of the resource group have no request units (`RU_PER_SEC`).
    #[error("[PD:client:ErrClientResourceGroupConfigUnavailable]resource group config is unavailable, {0}")]
    ResourceGroupConfigUnavailable(String),
    // go: pd/client errs.ErrClientResourceGroupThrottled L1
    /// The resource group has no tokens left, and it would take too long until they come. The
    /// request is not tried again.
    #[error(
        "[PD:client:ErrClientResourceGroupThrottled]exceeded resource group quota limitation, estimated wait time {}, ltb state is {rate:.2}:{tokens:.2}",
        crate::util::log::format_go_duration(*wait)
    )]
    ResourceGroupThrottled {
        wait: std::time::Duration,
        /// Tokens per second.
        rate: f64,
        /// What would be left after the request; negative.
        tokens: f64,
    },
    // go: client-go error.ErrTokenLimit.Error L1
    /// Per-store in-flight request limit (`tidb_store_limit`) was reached for `store_id`.
    #[error("Store token is up to the limit, store id = {store_id}.")]
    TokenLimit { store_id: u64 },
    // go: client-go error.ErrTiDBShuttingDown L1
    /// A request could not be sent and is not tried again, because the process is going down
    /// ([`store_shutting_down`](crate::store_shutting_down)).
    #[error("tidb server shutting down")]
    ShuttingDown,
}

impl Error {
    /// The error itself, or for [`Error::BackoffExhausted`] the last error met before the
    /// budget ran out: what decides how the failure is classified (e.g. whether a commit's
    /// outcome is unknown), independently of how it is reported.
    pub fn root(&self) -> &Error {
        match self {
            Error::BackoffExhausted { last, .. } => last.root(),
            e => e,
        }
    }

    // go: client-go locate.RegionCache.loadRegion L2
    /// Whether to ask PD again after a wait, [`BackoffType::PdRpc`](crate::metrics::BackoffType::PdRpc):
    /// PD could not be reached or failed, or it has no region for a key, which happens for a
    /// moment when regions split or merge.
    pub(crate) fn is_pd_rpc_error(&self) -> bool {
        matches!(
            self,
            Error::Grpc(_)
                | Error::GrpcAPI(_)
                | Error::Io(_)
                | Error::PdClientError(_)
                | Error::RegionForKeyNotFound { .. }
        )
    }
}

impl From<ProtoRegionError> for Error {
    fn from(e: ProtoRegionError) -> Error {
        Error::RegionError(Box::new(e))
    }
}

impl From<ProtoKeyError> for Error {
    fn from(e: ProtoKeyError) -> Error {
        Error::KeyError(Box::new(e))
    }
}

impl From<Box<ProtoKeyError>> for Error {
    fn from(e: Box<ProtoKeyError>) -> Error {
        Error::KeyError(e)
    }
}

/// A result holding an [`Error`](enum@Error).
pub type Result<T> = result::Result<T, Error>;

#[doc(hidden)]
#[macro_export]
macro_rules! internal_err {
    ($e:expr) => ({
        $crate::Error::InternalError {
            message: format!("[{}:{}]: {}", file!(), line!(),  $e)
        }
    });
    ($f:tt, $($arg:expr),+) => ({
        internal_err!(format!($f, $($arg),+))
    });
}
