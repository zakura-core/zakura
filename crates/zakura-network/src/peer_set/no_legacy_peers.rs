//! The peer set a node without the legacy TCP stack hands to its callers.

use std::task::{Context, Poll};

use futures::future;
use tower::Service;

use crate::{BoxError, Request, Response};

/// The error [`NoLegacyPeers`] returns for every request.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("no legacy peers: network.p2p_stack = \"zakura\" runs no legacy TCP peer set")]
pub(crate) struct NoLegacyPeersError;

/// A peer set for a `zakura`-only node, which has no legacy TCP peers.
///
/// It is always ready, and it fails every request at once with [`NoLegacyPeersError`]. A
/// caller then learns at once that no peer will answer, instead of waiting out its deadline
/// for a peer that never connects. Native services carry the same jobs over v2.
///
/// Readiness never fails, because some callers end their task on a readiness error.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct NoLegacyPeers;

impl Service<Request> for NoLegacyPeers {
    type Response = Response;
    type Error = BoxError;
    type Future = future::Ready<Result<Response, BoxError>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), BoxError>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _request: Request) -> Self::Future {
        future::ready(Err(NoLegacyPeersError.into()))
    }
}
