//! Bound the speculative reads, verification tasks and unmerged results per block.

use futures::stream::{FuturesOrdered, StreamExt};
use std::future::Future;
use tokio::task::JoinSet;
use tokio_util::task::AbortOnDropHandle;

use super::BatchOutput;

/// Allow a parent read and a compute task in the original pipeline.
const ORDERED_LIMIT: usize = 2;
/// Keep room for a delayed parent read while other chunks parse, read and verify.
pub(super) const CHUNK_LIMIT: usize = 4;
/// Two extra slots let a private receiver start parsing while earlier jobs finish.
pub(super) const SIX_CHUNKS: usize = 6;

pub(super) enum Batches {
    Ordered(FuturesOrdered<AbortOnDropHandle<Option<BatchOutput>>>),
    Chunks(JoinSet<Option<BatchOutput>>),
}

impl Batches {
    pub(super) fn new(chunks: bool) -> Self {
        if chunks {
            Self::Chunks(JoinSet::new())
        } else {
            Self::Ordered(FuturesOrdered::new())
        }
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::Ordered(tasks) => tasks.len(),
            Self::Chunks(tasks) => tasks.len(),
        }
    }

    pub(super) fn has_room(&self, finishing: bool, six_chunks: bool) -> bool {
        let limit = match self {
            // The original pipeline submits its last batch before draining outstanding work.
            Self::Ordered(_) => ORDERED_LIMIT + usize::from(finishing),
            Self::Chunks(_) if six_chunks => SIX_CHUNKS,
            Self::Chunks(_) => CHUNK_LIMIT,
        };
        self.len() < limit
    }

    pub(super) fn push(
        &mut self,
        task: impl Future<Output = Option<BatchOutput>> + Send + 'static,
    ) {
        match self {
            Self::Ordered(tasks) => tasks.push_back(AbortOnDropHandle::new(tokio::spawn(task))),
            Self::Chunks(tasks) => {
                tasks.spawn(task);
            }
        }
    }

    /// A panic or a failed parse forces whole-block fallback.
    pub(super) async fn join(&mut self) -> Option<BatchOutput> {
        match self {
            Self::Ordered(tasks) => tasks.next().await,
            Self::Chunks(tasks) => tasks.join_next().await,
        }?
        .ok()?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn handoff_drains_ready_batch_and_cancels_unfinished_read() {
        for chunks in [false, true] {
            let mut pending = Batches::new(chunks);
            let (sent, ready) = oneshot::channel();
            pending.push(async move {
                let _ = sent.send(());
                Some(BatchOutput {
                    ordinals: Vec::new(),
                    txs: Vec::new(),
                    parent_utxos: None,
                    checked: Vec::new(),
                })
            });
            let (mut stalled, wait) = oneshot::channel::<()>();
            pending.push(async move {
                let _ = wait.await;
                None
            });
            ready.await.unwrap();
            assert!(matches!(pending.join().now_or_never(), Some(Some(_))));
            assert!(pending.join().now_or_never().is_none());
            drop(pending);
            tokio::time::timeout(std::time::Duration::from_secs(1), stalled.closed())
                .await
                .expect("the parent read outlived its batch");
        }
    }
}
