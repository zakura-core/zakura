//! Batch message types.

use tokio::sync::{oneshot, OwnedSemaphorePermit};

use super::error::ServiceError;
use crate::primitives::Hold;

/// Message sent to the batch worker.
#[derive(Debug)]
pub(crate) enum Message<Request, Fut> {
    /// A batch item request.
    Item {
        request: Request,
        tx: Tx<Fut>,
        span: tracing::Span,
        /// The hold of the [`retaining`](crate::primitives::retaining) future that sent
        /// `request`, which the batch that verifies `request` keeps until it ends.
        retained: Option<Hold>,
        _permit: OwnedSemaphorePermit,
    },

    /// An explicit request to flush the pending batch.
    Flush {
        span: tracing::Span,
        _permit: OwnedSemaphorePermit,
    },
}

/// Response sender
pub(crate) type Tx<Fut> = oneshot::Sender<Result<Fut, ServiceError>>;

/// Response receiver
pub(crate) type Rx<Fut> = oneshot::Receiver<Result<Fut, ServiceError>>;
