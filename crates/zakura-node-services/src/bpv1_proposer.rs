//! Narrow RPC-to-BPv1 mining template and solved-block publication hook
//! (`decision-1`, `decision-9`).
//!
//! Lives in `zakura-node-services` (below both `zakura-network` and `zakura-rpc`)
//! so `zakura-rpc` embeds BPv1 coinbase commitments during `getblocktemplate`
//! and triggers BPv1 solved-block publication beside `CommitMined` without
//! depending on BPv1's internal state machines.

use std::{fmt, sync::Arc};

use zakura_chain::{
    block::{self, Block, Height},
    transaction::UnminedTxId,
};

/// Exact null-data push payload length for a BPv1 coinbase commitment
/// (`ASCII("BP") || 0x01 || C`, 35 bytes -> 37-byte `OP_RETURN` script ->
/// 46-byte serialized transparent output; decision-25).
pub const BPV1_COMMITMENT_NULL_DATA_LEN: usize = 35;

/// Why BPv1 did not publish a solved block. The block still goes out
/// through existing relay.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum Bpv1PublishSkip {
    /// The block has no transactions.
    NoCoinbase,
    /// The coinbase holds no single BPv1 commitment: a pool-built or
    /// pre-NU7 block, or a template built while BPv1 had no peers.
    NoCommitment,
    /// The header, transaction count, or body did not serialize.
    Serialize,
    /// No prepared encoding holds the body, and this node issued no recent
    /// template with the block's commitment, so it cannot be this node's.
    NotPrepared,
    /// Encoding the body again on demand failed.
    EncodeFailed,
    /// The coinbase is not a form BPv1 receivers accept, such as v5.
    CoinbaseDecode,
    /// The header did not parse.
    HeaderDecode,
    /// No prepared commitment matches both the coinbase's `C` and the
    /// header's block commitments.
    CommitmentMismatch,
}

impl Bpv1PublishSkip {
    /// The metric and trace label.
    pub fn label(self) -> &'static str {
        match self {
            Self::NoCoinbase => "no_coinbase",
            Self::NoCommitment => "no_commitment",
            Self::Serialize => "serialize",
            Self::NotPrepared => "not_prepared",
            Self::EncodeFailed => "encode_failed",
            Self::CoinbaseDecode => "coinbase_decode",
            Self::HeaderDecode => "header_decode",
            Self::CommitmentMismatch => "commitment_mismatch",
        }
    }
}

/// Narrow proposer hook connecting `zakura-rpc` (`getblocktemplate`,
/// `submitblock`, and trusted block submission) to BPv1's [`ProposerState`].
pub trait Bpv1ProposerHook: Send + Sync + fmt::Debug {
    /// Cheap pre-check indicating whether a template at `height` is eligible
    /// for a BPv1 commitment (post-NU7 and at least one live BPv1 session).
    ///
    /// Used by `zakura-rpc` to avoid serializing mempool transactions or
    /// reserving the 46-byte coinbase commitment output when BPv1 is inactive.
    fn should_prepare_template(&self, height: Height) -> bool {
        let _ = height;
        true
    }

    /// Prepares (or reuses by body identity, `opt-8`) a BPv1 encoding for a
    /// post-NU7 mining template and returns the 35-byte `OP_RETURN` null-data
    /// push payload (`ASCII("BP") || 0x01 || C`) to embed in a zero-value
    /// transparent coinbase output.
    ///
    /// The commitment keeps `light_client_root`, which the block's
    /// `HeaderMeta` carries once it is solved.
    ///
    /// `after_coinbase` holds the IDs of the template's transactions after the
    /// coinbase, in block order, and `body_after_coinbase` their serialization.
    /// The proposer builds the coinbase's Merkle paths from the IDs, so a solve
    /// of the template skips hashing its transactions.
    ///
    /// Returns `None` when:
    /// - `height` is below NU7 (`decision-9`),
    /// - no eligible BPv1 peers are connected, or
    /// - encoding fails.
    ///
    /// Implementations must NEVER index an unsolved template as a servable block.
    fn prepare_template_commitment(
        &self,
        light_client_root: [u8; 32],
        height: Height,
        after_coinbase: &[UnminedTxId],
        body_after_coinbase: &[u8],
    ) -> Option<[u8; BPV1_COMMITMENT_NULL_DATA_LEN]>;

    /// Returns the payload [`Self::prepare_template_commitment`] would return
    /// for an empty template at `height`, without registering the body.
    ///
    /// An empty body's `C` does not depend on the parent. A long poll uses
    /// this payload to precompute the next empty block's coinbase before the
    /// new tip, and so its light-client root, is known. The new-tip template
    /// registers the body once it knows that root. Registering it earlier
    /// would take a retained encoding or commitment from issued templates.
    ///
    /// Returns `None` in the cases [`Self::prepare_template_commitment`] does.
    fn empty_template_commitment(
        &self,
        height: Height,
    ) -> Option<[u8; BPV1_COMMITMENT_NULL_DATA_LEN]>;

    /// Publishes a solved block over BPv1 (`HeaderMeta` + `BlockDone` +
    /// interleaved seed parts) beside `CommitMined`, waiting on nothing in
    /// legacy broadcast.
    ///
    /// Returns `Ok` if the block's v6 coinbase held a valid commitment
    /// matching an encoding of the same body: a prepared one, or one encoded
    /// again on demand after eviction for a commitment this node issued.
    /// Otherwise returns why it skipped the block (e.g. pool-built coinbases),
    /// which existing relay then carries.
    fn publish_solved_block(
        &self,
        block: Arc<Block>,
        height: Height,
    ) -> Result<(), Bpv1PublishSkip>;

    /// Publishes a compact solution reconstructed from a server template. The caller must
    /// supply that template's exact serialized transaction list, including its count and coinbase.
    fn publish_prepared_server_block(
        &self,
        block: Arc<Block>,
        height: Height,
        _server_transactions: &[u8],
    ) -> Result<(), Bpv1PublishSkip> {
        self.publish_solved_block(block, height)
    }

    /// Stops BPv1 relay of a block that [`Self::publish_solved_block`]
    /// published before its local commit, because that commit failed.
    ///
    /// Drops the parts still queued to peers, and peers that connect later
    /// never hear of the block. Does nothing for a block this node did not
    /// propose.
    fn retire_failed_block(&self, hash: block::Hash);
}
