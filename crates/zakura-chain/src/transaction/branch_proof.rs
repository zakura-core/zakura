//! Compact proof of the consensus branch used by a block's first transaction.
//! The caller must independently authenticate the block header and its height.

use super::{v7::V7Ref, zip244};
use crate::block::{merkle::hash_txid_pair, BlockRef};

/// Header preimage and opaque sibling hashes in protocol byte order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BranchProof {
    /// Version, group, branch, optional lock time, and expiry.
    pub coinbase_header: Vec<u8>,
    /// Children following the header digest in the transaction ID.
    pub txid_component_digests: Vec<[u8; 32]>,
    /// Right siblings of the leftmost transaction, leaf first.
    pub merkle_siblings: Vec<[u8; 32]>,
}

impl BranchProof {
    /// Extract evidence from a validated block with a v5, v6 or v7 coinbase.
    pub fn from_block(block: &BlockRef) -> Option<Self> {
        let coinbase = block.transaction_at(0)?;
        let (coinbase_header, txid_component_digests) = match V7Ref::of(coinbase) {
            Some(v7) => v7.proof_parts(),
            None => zip244::proof_parts(coinbase)?,
        };
        let mut level: Vec<_> = block.transactions().map(|tx| tx.hash().0).collect();
        let mut merkle_siblings = Vec::new();
        while level.len() > 1 {
            merkle_siblings.push(level[1]);
            let parents = level.len().div_ceil(2);
            for i in 0..parents {
                let left = level[2 * i];
                let right = level.get(2 * i + 1).copied().unwrap_or(left);
                level[i] = hash_txid_pair(&left, &right);
            }
            level.truncate(parents);
        }
        (level[0] == block.header().merkle_root.0).then_some(Self {
            coinbase_header,
            txid_component_digests,
            merkle_siblings,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parameters::Network;

    #[test]
    fn coinbase_proof_reconstructs_mined_roots() {
        let mut checked = 0;
        for block in Network::Mainnet
            .block_parsed_iter()
            .chain(Network::new_default_testnet().block_parsed_iter())
        {
            let Some(tx) = block.transaction_at(0).filter(|tx| tx.version() >= 5) else {
                continue;
            };
            let proof = BranchProof::from_block(&block).unwrap();
            let mut h = zip244::hasher(if tx.version() == 7 {
                b"ZTxIdHeadersH_v7"
            } else {
                b"ZTxIdHeadersHash"
            });
            h.update(&proof.coinbase_header);
            let mut domain = *b"ZcashTxHash_0000";
            domain[12..].copy_from_slice(&proof.coinbase_header[8..12]);
            let mut root = zip244::hasher(&domain);
            root.update(h.finalize().as_bytes());
            for child in proof.txid_component_digests {
                root.update(&child);
            }
            let id = zip244::finalize_node_hash(root);
            assert_eq!(id, tx.hash().0);
            assert_eq!(
                proof
                    .merkle_siblings
                    .iter()
                    .fold(id, |left, right| hash_txid_pair(&left, right)),
                block.header.merkle_root.0
            );
            checked += 1;
        }
        assert!(checked > 0);
    }
}
