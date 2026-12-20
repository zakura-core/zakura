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
/// (`ASCII("BP") || version || C`, 35 bytes -> 37-byte `OP_RETURN` script ->
/// 46-byte serialized transparent output; decision-25).
pub const BPV1_COMMITMENT_NULL_DATA_LEN: usize = 35;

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
    /// push payload (`ASCII("BP") || version || C`) to embed in a zero-value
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

    /// The RPC serializer records one byte length for each ID in block order.
    /// Proposers without compact support can ignore those lengths.
    fn prepare_template_with_lengths(
        &self,
        light_client_root: [u8; 32],
        height: Height,
        after_coinbase: &[UnminedTxId],
        _lengths: &[u32],
        body_after_coinbase: &[u8],
    ) -> Option<[u8; BPV1_COMMITMENT_NULL_DATA_LEN]> {
        self.prepare_template_commitment(
            light_client_root,
            height,
            after_coinbase,
            body_after_coinbase,
        )
    }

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
    /// Returns `true` if the block's v6 coinbase held a valid commitment
    /// matching an encoding of the same body: a prepared one, or one encoded
    /// again after eviction for a commitment this node issued. Returns
    /// `false` otherwise (e.g. pool-built coinbases or another node's
    /// template), and existing relay carries the block.
    fn publish_solved_block(&self, block: Arc<Block>, height: Height) -> bool;

    /// Publishes a compact solution reconstructed from a server template. The caller must
    /// supply that template's exact serialized transaction list, including its count and coinbase.
    fn publish_prepared_server_block(
        &self,
        block: Arc<Block>,
        height: Height,
        _server_transactions: &[u8],
    ) -> bool {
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
