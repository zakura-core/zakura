//! Isolated Miner Mesh prototype. An offer carries only the metadata of a
//! candidate. The receiver still needs the admitted header and fresh binding
//! for each solve. Ordinary block validation follows reconstruction.

use std::sync::Arc;

use zakura_chain::{
    block::{self, Height},
    parameters::Network,
};

use super::{
    blocks::MetaEnvelope,
    commitment::verify_binding,
    commitment::{commit_hash, CoinbaseBinding, CommitmentFields, MetaForm},
    compact::Compact,
    memory::LeaseSized,
    service::parse_header,
    tree::PartTree,
    wire::MAX_ANNOUNCE_COINBASE_BYTES,
    NodeId, NODE_PROFILE, W2_PROFILE_ID,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Key {
    parent: block::Hash,
    proposer: NodeId,
    format: MetaForm,
    digest: [u8; 32],
}

impl Key {
    fn new(parent: block::Hash, fields: &CommitmentFields) -> Self {
        Self {
            parent,
            proposer: fields.proposer_node,
            format: MetaForm::of(fields.compact.as_ref(), fields.manifest.as_ref()),
            digest: commit_hash(fields),
        }
    }
}

/// The only bytes a sender needs to add to an acknowledged key at solve.
struct Reference {
    key: Key,
    header: Vec<u8>,
    binding: CoinbaseBinding,
}

/// Each gateway retains at most one checked candidate.
struct Candidate {
    key: Key,
    fields: CommitmentFields,
    tree: Arc<PartTree>,
}

impl LeaseSized for Candidate {
    fn lease_bytes(&self) -> u64 {
        let compact = self.fields.compact.as_ref().map_or(0, |c| c.0.len());
        let manifest = self.fields.manifest.as_ref().map_or(0, |m| m.encoded_len());
        (size_of::<Self>() + compact + manifest) as u64 + PartTree::max_bytes(&self.fields.coding)
    }
}

/// Keep a split announcement in its ordinary wire shape. The caller must
/// deliver the checked hints separately after admission before local lookup.
struct Resolved {
    announcement: MetaEnvelope,
    split_hints: Option<Compact>,
    tree: Arc<PartTree>,
}

impl Candidate {
    /// Check the offer before acknowledging it. A delegated gateway keeps the
    /// proposer's identity even when the gateway has a different transport ID.
    fn check(
        network: &Network,
        tip: block::Hash,
        key: Key,
        fields: CommitmentFields,
    ) -> Option<Self> {
        if key.parent != tip
            || fields.chain_id != network.genesis_hash().0
            || fields.profile_id != W2_PROFILE_ID
            || fields.coding.body_bytes > NODE_PROFILE.max_block_bytes
            || NODE_PROFILE
                .derive_coding(fields.coding.body_bytes, fields.coding.tx_count)
                .ok()?
                != fields.coding
        {
            return None;
        }
        let compact = fields.compact.as_ref()?;
        let tree = compact.checked_tree(&fields.coding, &fields.part_root)?;
        if let Some(manifest) = &fields.manifest {
            if !manifest.matches_compact(&fields.coding, compact) {
                return None;
            }
        }
        (Key::new(tip, &fields) == key).then_some(Self {
            key,
            fields,
            tree: Arc::new(tree),
        })
    }

    /// The caller supplies the hash and height from normal header admission.
    /// Reconstruct the ordinary envelope and check it against this exact solve.
    fn resolve(
        &self,
        network: &Network,
        admitted: (block::Hash, Height),
        reference: Reference,
    ) -> Option<Resolved> {
        if self.key.format == MetaForm::Split
            && reference.binding.coinbase.len() > MAX_ANNOUNCE_COINBASE_BYTES
        {
            return None;
        }
        let header = parse_header(&reference.header)?;
        if self.key != reference.key
            || header.hash() != admitted.0
            || header.previous_block_hash != self.key.parent
            || self.fields.chain_id != network.genesis_hash().0
        {
            return None;
        }
        NODE_PROFILE
            .validate_coding(
                &self.fields.coding,
                reference.header.len(),
                reference.binding.coinbase.len(),
            )
            .ok()?;
        let (_, digest) = verify_binding(
            network,
            admitted.1,
            &header,
            &reference.binding,
            self.fields.coding.tx_count,
            self.key.format,
        )
        .ok()?;
        if digest != self.key.digest {
            return None;
        }
        let mut announcement = MetaEnvelope {
            block_id: admitted.0,
            header_bytes: reference.header,
            binding: reference.binding,
            compact: self.fields.compact.clone(),
            manifest: self.fields.manifest.clone(),
            coding: self.fields.coding,
            part_root: self.fields.part_root,
            proposer_node: self.key.proposer,
        };
        let split_hints = if announcement.manifest.is_some() {
            announcement.compact.take()
        } else {
            None
        };
        Some(Resolved {
            announcement,
            split_hints,
            tree: self.tree.clone(),
        })
    }
}

mod c3;
mod tests;
pub(super) mod trial;
