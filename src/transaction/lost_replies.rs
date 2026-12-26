// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Which keys of a commit-point request may have been written without us knowing.

use std::any::Any;
use std::collections::HashSet;
use std::sync::Mutex;
use std::sync::PoisonError;

use crate::proto::kvrpcpb;
use crate::Result;

/// The keys of the `Commit` or `Prewrite` requests whose reply was lost, until TiKV answers a
/// later request for them.
///
/// client-go keeps the RPC error in the batch's `RegionRequestSender`, so that a region error of
/// a later attempt does not hide it (`GetRPCError`; commit.go:114, prewrite.go:270-283). Keeping
/// the keys gives the same answer when a retry splits the batch over new regions.
#[derive(Debug, Default)]
pub(crate) struct LostReplies(Mutex<HashSet<Vec<u8>>>);

impl LostReplies {
    // go: client-go locate.RegionRequestSender.GetRPCError L2
    /// Whether TiKV may have applied a request that it was not heard to answer.
    pub(crate) fn any(&self) -> bool {
        !self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }

    // go: client-go locate.RegionRequestSender.SetRPCError L2
    /// Records what became of one attempt to send `request`.
    pub(crate) fn record(&self, request: &dyn Any, result: &Result<Box<dyn Any>>) {
        let mut lost = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        match result {
            Err(e) if crate::request::plan::is_grpc_error(e) => lost.extend(keys(request).cloned()),
            Ok(response) if !lost.is_empty() && settles(response.as_ref()) => {
                for key in keys(request) {
                    lost.remove(key);
                }
            }
            _ => {}
        }
    }
}

fn keys(request: &dyn Any) -> Box<dyn Iterator<Item = &Vec<u8>> + '_> {
    if let Some(commit) = request.downcast_ref::<kvrpcpb::CommitRequest>() {
        Box::new(commit.keys.iter())
    } else if let Some(prewrite) = request.downcast_ref::<kvrpcpb::PrewriteRequest>() {
        Box::new(prewrite.mutations.iter().map(|m| &m.key))
    } else {
        Box::new(std::iter::empty())
    }
}

/// Whether the response tells what became of the earlier attempts as well. A `Commit` that TiKV
/// evaluated does, also with a key error (commit.go:151-154). A `Prewrite` does only if it
/// succeeded (prewrite.go, `sender.SetRPCError(nil)`): the lost attempt may have committed the
/// transaction and its locks may be gone by now, which looks like a conflict.
fn settles(response: &dyn Any) -> bool {
    if let Some(commit) = response.downcast_ref::<kvrpcpb::CommitResponse>() {
        commit.region_error.is_none()
    } else if let Some(prewrite) = response.downcast_ref::<kvrpcpb::PrewriteResponse>() {
        prewrite.region_error.is_none() && prewrite.errors.is_empty()
    } else {
        false
    }
}
