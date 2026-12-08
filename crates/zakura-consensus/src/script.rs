use std::{future::Future, ops::Deref, pin::Pin, sync::Arc};

use tracing::Instrument;

use zakura_chain::{transaction::Transaction, transparent};
use zakura_script::CachedFfiTransaction;

use crate::{primitives::spawn_fifo_and_convert, BoxError};

#[cfg(test)]
mod tests;

/// Asynchronous script verification.
///
/// The verifier asynchronously requests the UTXO a transaction attempts
/// to use as an input, and verifies the script as soon as it becomes
/// available.  This allows script verification to be performed
/// asynchronously, rather than requiring that the entire chain up to
/// the previous block is ready.
///
/// The asynchronous script verification design is documented in [RFC4].
///
/// [RFC4]: https://zebra.zfnd.org/dev/rfcs/0004-asynchronous-script-verification.html
#[derive(Debug, Clone, Default, Copy, PartialEq, Eq)]
pub struct Verifier;

/// A script verification request.
#[derive(Debug)]
pub struct Request<T = Arc<Transaction>> {
    /// A cached transaction, in the format required by the script verifier FFI interface.
    pub cached_ffi_transaction: Arc<CachedFfiTransaction<T>>,
    /// The index of an input in `cached_ffi_transaction`, used for verifying this request
    ///
    /// Coinbase inputs are rejected by the script verifier, because they do not spend a UTXO.
    pub input_index: usize,
}

impl<T: Deref<Target = Transaction> + Send + Sync + 'static> tower::Service<Request<T>>
    for Verifier
{
    type Response = ();
    type Error = BoxError;
    type Future =
        Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: Request<T>) -> Self::Future {
        use futures_util::FutureExt;

        let Request {
            cached_ffi_transaction,
            input_index,
        } = req;

        let span = tracing::trace_span!("script");
        async move {
            let input = cached_ffi_transaction
                .inputs()
                .get(input_index)
                .ok_or_else(|| {
                    format!("cached_ffi_transaction missing input at index {input_index}")
                })?;

            match input {
                transparent::Input::PrevOut { outpoint, .. } => {
                    let outpoint = *outpoint;

                    // Script verification is CPU-bound so run in Rayon thread
                    spawn_fifo_and_convert(move || cached_ffi_transaction.is_valid(input_index))
                        .await?;
                    tracing::trace!(?outpoint, "script verification succeeded");

                    Ok(())
                }
                transparent::Input::Coinbase { .. } => Err("unexpected coinbase input".into()),
            }
        }
        .instrument(span)
        .boxed()
    }
}

/// A request to verify the post-quantum (PQ) input at `pq_input_index` of a transaction's
/// transparent bundle, with the rules that `zcash_primitives` defines.
#[derive(Debug)]
pub struct PqRequest<T = Arc<Transaction>> {
    /// A cached transaction, prepared with the PQ coins its PQ inputs spend.
    pub cached_ffi_transaction: Arc<CachedFfiTransaction<T>>,
    /// The index of the PQ input to verify, among the transaction's PQ inputs.
    pub pq_input_index: usize,
}

impl<T: Deref<Target = Transaction> + Send + Sync + 'static> tower::Service<PqRequest<T>>
    for Verifier
{
    type Response = ();
    type Error = BoxError;
    type Future =
        Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: PqRequest<T>) -> Self::Future {
        use futures_util::FutureExt;

        let PqRequest {
            cached_ffi_transaction,
            pq_input_index,
        } = req;

        let span = tracing::trace_span!("pq_script");
        async move {
            spawn_fifo_and_convert(move || cached_ffi_transaction.is_valid_pq(pq_input_index))
                .await?;
            tracing::trace!(pq_input_index, "post-quantum input verification succeeded");
            Ok(())
        }
        .instrument(span)
        .boxed()
    }
}
