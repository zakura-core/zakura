//! Read transaction effects from already validated, finalized blocks.
//!
//! A v5 or v6 transaction ID commits to all recovery leaves, but excludes
//! authorization data. Only release leaves after checking the ordered IDs
//! against the finalized header. This is not a transaction validator.
use super::*;
use crate::{
    block::merkle,
    recovery_tree::{layout, Ironwood, Orchard, RecoveryLeaves, RecoveryPool, Sapling},
    serialization::{CompactSizeMessage, SerializationError, ZcashDeserialize},
};

const INVALID: SerializationError = SerializationError::Parse("malformed finalized transaction");

/// A row is bounded by the archive offsets. Never reserve space for a count
/// until the entire corresponding array fits in the row.
struct Cursor<'a> {
    data: &'a [u8],
    at: usize,
}

impl<'a> Cursor<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], SerializationError> {
        let end = self.at.checked_add(len).ok_or(INVALID)?;
        let bytes = self.data.get(self.at..end).ok_or(INVALID)?;
        self.at = end;
        Ok(bytes)
    }

    fn records<const WIDTH: usize>(
        &mut self,
        count: usize,
    ) -> Result<&'a [[u8; WIDTH]], SerializationError> {
        let bytes = self.take(count.checked_mul(WIDTH).ok_or(INVALID)?)?;
        Ok(bytes.as_chunks::<WIDTH>().0)
    }

    fn count(&mut self) -> Result<usize, SerializationError> {
        let mut rest = &self.data[self.at..];
        let count = CompactSizeMessage::zcash_deserialize_from_slice(&mut rest)?;
        self.at = self.data.len() - rest.len();
        Ok(count.into())
    }

    // The three routines below feed serialized fields into the same ZIP-244
    // personalizations and final combiner as the typed transaction path.
    // Hash the exact bytes from which the recovery leaves are taken.
    fn transparent(&mut self) -> Result<[u8; 32], SerializationError> {
        let input_count = self.count()?;
        let mut prevouts = hasher(ZCASH_PREVOUTS_HASH_PERSONALIZATION);
        let mut sequence = hasher(ZCASH_SEQUENCE_HASH_PERSONALIZATION);
        for _ in 0..input_count {
            prevouts.update(self.take(36)?);
            let size = self.count()?;
            self.take(size)?;
            sequence.update(self.take(4)?);
        }
        let output_count = self.count()?;
        let start = self.at;
        for _ in 0..output_count {
            self.take(8)?;
            let size = self.count()?;
            self.take(size)?;
        }
        if input_count + output_count == 0 {
            return Ok(*EMPTY_TRANSPARENT_TXID_HASH);
        }
        let outputs = hasher(ZCASH_OUTPUTS_HASH_PERSONALIZATION)
            .update(&self.data[start..self.at])
            .finalize();
        Ok(hash_transparent_txid_from_digests(
            true,
            &prevouts.finalize(),
            &sequence.finalize(),
            &outputs,
        ))
    }

    fn sapling(
        &mut self,
        version: Zip244Version,
        leaves: &mut RecoveryLeaves,
    ) -> Result<[u8; 32], SerializationError> {
        let spend_count = self.count()?;
        let spends = self.records::<{ layout::SPEND }>(spend_count)?;
        let output_count = self.count()?;
        let outputs = self.records::<{ layout::OUTPUT }>(output_count)?;
        if spend_count + output_count == 0 {
            return Ok(*EMPTY_SAPLING_TXID_HASH);
        }
        let balance = self.take(8)?;
        let mut digest = hasher(ZCASH_SAPLING_HASH_PERSONALIZATION);
        if spend_count > 0 {
            let anchor = self.take(32)?;
            let mut compact = hasher(ZCASH_SAPLING_SPENDS_COMPACT_HASH_PERSONALIZATION);
            let mut noncompact = hasher(version.sapling_spends_noncompact_personalization());
            for spend in spends {
                compact.update(&spend[32..64]);
                noncompact.update(&spend[..32]);
                if version.sapling_spends_txid_includes_anchor() {
                    noncompact.update(anchor);
                }
                noncompact.update(&spend[64..]);
            }
            digest.update(
                hasher(ZCASH_SAPLING_SPENDS_HASH_PERSONALIZATION)
                    .update(compact.finalize().as_bytes())
                    .update(noncompact.finalize().as_bytes())
                    .finalize()
                    .as_bytes(),
            );
        } else {
            digest.update(EMPTY_SAPLING_SPENDS_HASH);
        }
        if output_count > 0 {
            let mut compact = hasher(ZCASH_SAPLING_OUTPUTS_COMPACT_HASH_PERSONALIZATION);
            let mut memos = hasher(ZCASH_SAPLING_OUTPUTS_MEMOS_HASH_PERSONALIZATION);
            let mut noncompact = hasher(ZCASH_SAPLING_OUTPUTS_NONCOMPACT_HASH_PERSONALIZATION);
            leaves.sapling.reserve(output_count);
            for output in outputs {
                leaves.sapling.push(output[32..148].try_into()?);
                compact.update(&output[32..148]);
                memos.update(&output[148..660]);
                noncompact.update(&output[..32]).update(&output[660..]);
            }
            digest.update(
                hasher(ZCASH_SAPLING_OUTPUTS_HASH_PERSONALIZATION)
                    .update(compact.finalize().as_bytes())
                    .update(memos.finalize().as_bytes())
                    .update(noncompact.finalize().as_bytes())
                    .finalize()
                    .as_bytes(),
            );
        } else {
            digest.update(EMPTY_SAPLING_OUTPUTS_HASH);
        }
        digest.update(balance);
        self.take(layout::sapling_authorization(spend_count, output_count))?;
        Ok(finalize_node_hash(digest))
    }

    fn actions(
        &mut self,
        format: BundleCommitmentFormat,
        leaves: &mut RecoveryLeaves,
    ) -> Result<[u8; 32], SerializationError> {
        let count = self.count()?;
        if count == 0 {
            return Ok(*format.empty_txid_hash());
        }
        let actions = self.records::<{ layout::ACTION }>(count)?;
        let personalizations = format.personalizations();
        let mut compact = hasher(personalizations.actions_compact);
        let mut memos = hasher(personalizations.actions_memos);
        let mut noncompact = hasher(personalizations.actions_noncompact);
        let is_ironwood = matches!(format, BundleCommitmentFormat::IronwoodV6);
        if is_ironwood {
            leaves.ironwood.reserve(count);
        } else {
            leaves.orchard.reserve(count);
        }
        for action in actions {
            if is_ironwood {
                // Ironwood uses the commitment and rho (the action nullifier).
                let mut leaf = [0; 64];
                leaf[..32].copy_from_slice(&action[96..128]);
                leaf[32..].copy_from_slice(&action[32..64]);
                leaves.ironwood.push(leaf);
            } else {
                leaves
                    .orchard
                    .push(crate::recovery_tree::Orchard::leaf_bytes(
                        action[96..128].try_into()?,
                        action[32..64].try_into()?,
                        action[128..160].try_into()?,
                        &action[160..212],
                    ));
            }
            compact.update(&action[32..64]).update(&action[96..212]);
            memos.update(&action[212..724]);
            noncompact
                .update(&action[..32])
                .update(&action[64..96])
                .update(&action[724..]);
        }
        let mut digest = hasher(personalizations.bundle);
        digest
            .update(compact.finalize().as_bytes())
            .update(memos.finalize().as_bytes())
            .update(noncompact.finalize().as_bytes());
        // Flags and value balance precede the shared anchor.
        let tail = self.take(layout::ACTION_TAIL)?;
        digest.update(if format.includes_anchor_in_txid_digest() {
            tail
        } else {
            &tail[..9]
        });
        let proof = self.count()?;
        self.take(layout::action_authorization(count, proof))?;
        Ok(finalize_node_hash(digest))
    }
}

impl<'a> FromIterator<&'a Transaction> for RecoveryLeaves {
    fn from_iter<I: IntoIterator<Item = &'a Transaction>>(transactions: I) -> Self {
        let mut leaves = Self::default();
        for tx in transactions {
            leaves.append_transaction(tx);
        }
        leaves
    }
}

impl RecoveryLeaves {
    /// Extract all three pools from exactly one finalized block. The caller must
    /// supply the Merkle root from an independently authenticated header.
    /// Rows may omit authorization data by zero-filling it in place for v5/v6.
    /// No partial leaves escape on a malformed row or a mismatched root.
    pub fn from_finalized_block<'a>(
        root: merkle::Root,
        rows: impl Iterator<Item = &'a [u8]>,
    ) -> Result<Self, SerializationError> {
        let mut leaves = Self::default();
        let mut ids = Vec::new();
        for row in rows {
            ids.push(leaves.read_effects(row)?);
        }
        Self::check_ids(root, ids)?;
        Ok(leaves)
    }

    /// Check complete transactions against the authenticated header before
    /// returning their leaves, including when selective archive reads fail.
    pub fn from_finalized_transactions(
        root: merkle::Root,
        transactions: &[Transaction],
    ) -> Result<Self, SerializationError> {
        Self::check_ids(root, transactions.iter().map(Transaction::hash).collect())?;
        Ok(transactions.iter().collect())
    }

    fn append_transaction(&mut self, tx: &Transaction) {
        self.sapling.extend(Sapling::leaves(tx));
        self.orchard.extend(Orchard::leaves(tx));
        self.ironwood.extend(Ironwood::leaves(tx));
    }

    fn check_ids(root: merkle::Root, ids: Vec<Hash>) -> Result<(), SerializationError> {
        // Merkle padding repeats the last ID at an odd level. A repeated
        // transaction must not turn that padding into another set of leaves.
        if ids.is_empty()
            || (ids.len() > 1
                && ids.iter().collect::<std::collections::HashSet<_>>().len() != ids.len())
        {
            return Err(SerializationError::Parse(
                "empty block or repeated transaction ID",
            ));
        }
        if ids.into_iter().collect::<merkle::Root>() != root {
            return Err(SerializationError::Parse(
                "finalized transaction Merkle root mismatch",
            ));
        }
        Ok(())
    }

    fn read_effects(&mut self, bytes: &[u8]) -> Result<Hash, SerializationError> {
        let mut row = Cursor { data: bytes, at: 0 };
        let version = match u32::from_le_bytes(row.take(4)?.try_into()?) {
            0x80000005 => Zip244Version::V5,
            0x80000006 => Zip244Version::V6,
            _ => {
                // Other formats have no holes. Use the ordinary decoder.
                let mut rest = bytes;
                let tx = Transaction::zcash_deserialize_from_slice(&mut rest)?;
                if !rest.is_empty() {
                    return Err(INVALID);
                }
                self.append_transaction(&tx);
                return Ok(tx.hash());
            }
        };
        if row.take(4)? != version.version_group_id().to_le_bytes() {
            return Err(INVALID);
        }
        let branch = u32::from_le_bytes(row.take(4)?.try_into()?);
        row.take(layout::HEADER - row.at)?;
        let header = hasher(ZCASH_HEADERS_HASH_PERSONALIZATION)
            .update(&bytes[..row.at])
            .finalize();
        let transparent = row.transparent()?;
        let sapling = row.sapling(version, self)?;
        let orchard = row.actions(version.orchard_format(), self)?;
        let ironwood = version
            .has_ironwood()
            .then(|| row.actions(BundleCommitmentFormat::IronwoodV6, self))
            .transpose()?;
        if row.at != bytes.len() {
            return Err(INVALID);
        }
        Ok(Hash(
            combine_txid_digests(
                branch,
                &header,
                &transparent,
                &sapling,
                &orchard,
                ironwood.as_ref(),
            )
            .as_bytes()
            .try_into()?,
        ))
    }
}
