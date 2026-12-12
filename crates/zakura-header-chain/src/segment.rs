//! Synchronous verification of a single candidate suffix. Compare candidate
//! scores only from the same trusted frontier. A caller handling multiple
//! forks owns retention, selection, persistence and the local finality pin.

use crate::{
    validate_contextual_difficulty_and_time, validate_future_time,
    validation::validate_trusted_anchor_observables, AdjustedDifficulty, ChainScore, Frontier,
    SettledUpgradeManifest, SuffixWork, MAX_POW_ADJUSTMENT_BLOCK_SPAN,
};
use chrono::{DateTime, Utc};
use std::collections::VecDeque;
use zakura_chain::{
    block::{Header, Height},
    parameters::Network,
    work::difficulty::CompactDifficulty,
};

/// Why a segment could not extend the authenticated prefix.
#[derive(Debug, thiserror::Error)]
pub enum SegmentError {
    /// The context did not terminate at the expected anchor.
    #[error("missing or disconnected header history")]
    History,
    /// A context-independent check failed.
    #[error("invalid header at {0:?}: {1}")]
    Header(Height, &'static str),
    /// Difficulty or time disagreed with the preceding chain.
    #[error(transparent)]
    Context(#[from] crate::ContextualValidationError),
    /// The candidate conflicts with an immutable release checkpoint.
    #[error("settled network checkpoint mismatch")]
    Pin,
    /// Exact work must fit in 256 bits.
    #[error("invalid cumulative header work")]
    Work,
}

/// Validated rolling difficulty context and work above an explicit trusted anchor.
#[derive(Clone, Debug)]
pub struct Segment {
    network: Network,
    pin: Option<Frontier>,
    tip: Frontier,
    context: VecDeque<(CompactDifficulty, DateTime<Utc>)>,
    work: SuffixWork,
}

impl Segment {
    /// Verify the anchor and its backward-linked difficulty history, supplied
    /// oldest first. The anchor identity must come from trusted local state.
    pub fn start(
        network: Network,
        anchor: Frontier,
        history: &[Header],
    ) -> Result<Self, SegmentError> {
        let count = MAX_POW_ADJUSTMENT_BLOCK_SPAN.min(
            usize::try_from(anchor.height.0)
                .map_err(|_| SegmentError::History)?
                .saturating_add(1),
        );
        if history.len() != count {
            return Err(SegmentError::History);
        }
        let pin = SettledUpgradeManifest::for_release()
            .map_err(|_| SegmentError::Pin)?
            .pin_for_network(&network)
            .map(|p| p.activation);
        let mut expected = anchor.hash;
        let mut context = VecDeque::with_capacity(count);
        for (offset, header) in history.iter().rev().enumerate() {
            let height = Height(
                anchor
                    .height
                    .0
                    .checked_sub(u32::try_from(offset).map_err(|_| SegmentError::History)?)
                    .ok_or(SegmentError::History)?,
            );
            let hash = validate_trusted_anchor_observables(header, &network, height)
                .map_err(|why| SegmentError::Header(height, why))?;
            if hash != expected {
                return Err(SegmentError::History);
            }
            if pin.is_some_and(|p| p.height == height && p.hash != hash) {
                return Err(SegmentError::Pin);
            }
            expected = header.previous_block_hash;
            context.push_back((header.difficulty_threshold, header.time));
        }
        Ok(Self {
            network,
            pin,
            tip: anchor,
            context,
            work: SuffixWork::zero(),
        })
    }

    /// Append one child, leaving the segment unchanged on any failure.
    pub fn append(
        &mut self,
        header: &Header,
        now: DateTime<Utc>,
    ) -> Result<Frontier, SegmentError> {
        let height = (self.tip.height + 1).ok_or(SegmentError::History)?;
        if header.previous_block_hash != self.tip.hash {
            return Err(SegmentError::History);
        }
        let hash = validate_trusted_anchor_observables(header, &self.network, height)
            .map_err(|why| SegmentError::Header(height, why))?;
        if self
            .pin
            .is_some_and(|p| p.height == height && p.hash != hash)
        {
            return Err(SegmentError::Pin);
        }
        validate_future_time(header, now, height, hash)
            .map_err(|_| SegmentError::Header(height, "future time"))?;
        let adjustment = AdjustedDifficulty::new_from_header_time(
            header.time,
            self.tip.height,
            &self.network,
            self.context.iter().copied(),
        )
        .map_err(|_| SegmentError::History)?;
        validate_contextual_difficulty_and_time(header.difficulty_threshold, adjustment)?;
        let work = header
            .difficulty_threshold
            .to_work()
            .ok_or(SegmentError::Work)?;
        self.work = self.work.checked_add(work).ok_or(SegmentError::Work)?;
        self.tip = Frontier::new(height, hash);
        self.context
            .push_front((header.difficulty_threshold, header.time));
        self.context.truncate(MAX_POW_ADJUSTMENT_BLOCK_SPAN);
        Ok(self.tip)
    }

    /// Last authenticated header.
    pub fn tip(&self) -> Frontier {
        self.tip
    }

    /// Work and deterministic tie breaker relative to the starting frontier.
    pub fn score(&self) -> ChainScore {
        ChainScore::new(self.work, self.tip.hash)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zakura_chain::serialization::ZcashDeserialize;
    use zakura_test::vectors::CONTINUOUS_MAINNET_BLOCKS;

    #[test]
    fn real_mainnet_work_and_failed_extensions() {
        let mut headers = CONTINUOUS_MAINNET_BLOCKS
            .values()
            .map(|bytes| Header::zcash_deserialize(*bytes).unwrap());
        let genesis = headers.next().unwrap();
        let anchor = Frontier::new(Height(0), genesis.hash());
        let mut segment = Segment::start(Network::Mainnet, anchor, &[genesis]).unwrap();
        let initial = segment.score();
        let now = Utc::now();
        for header in headers {
            let before = segment.tip();
            let mut invalid = header.clone();
            invalid.merkle_root.0[0] ^= 1;
            assert!(segment.append(&invalid, now).is_err());
            assert_eq!(segment.tip(), before);
            assert_eq!(segment.append(&header, now).unwrap().hash, header.hash());
            assert!(segment.append(&header, now).is_err());
        }
        assert!(segment.score() > initial);
    }
}
