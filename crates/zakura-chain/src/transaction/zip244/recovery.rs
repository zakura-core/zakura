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

    fn word(&mut self) -> Result<u32, SerializationError> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into()?))
    }

    fn transparent(&mut self) -> Result<[u8; 32], SerializationError> {
        // Two canonical zero counts mean no transparent bundle. Avoid
        // initializing the input hashers for fully shielded transactions.
        if self.data[self.at..].starts_with(&[0, 0]) {
            self.at += 2;
            return Ok(*EMPTY_TRANSPARENT_TXID_HASH);
        }
        let input_count = self.count()?;
        let mut inputs = TransparentInputs::new();
        for _ in 0..input_count {
            let prevout = self.take(36)?;
            let size = self.count()?;
            self.take(size)?;
            inputs.input(
                |h| {
                    h.update(prevout);
                },
                self.word()?,
            );
        }
        let output_count = self.count()?;
        let start = self.at;
        for _ in 0..output_count {
            self.take(8)?;
            let size = self.count()?;
            self.take(size)?;
        }
        let outputs = output_hasher()
            .update(&self.data[start..self.at])
            .finalize();
        let [prevouts, sequence, outputs] = inputs.finish(outputs);
        Ok(hash_transparent_txid_from_digests(
            true, &prevouts, &sequence, &outputs,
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
        let balance = self.take(8)?.try_into()?;
        let spends = if spends.is_empty() {
            None
        } else {
            let anchor = self.take(32)?.try_into()?;
            Some(spend_digest(
                version,
                anchor,
                spends.iter().map(|bytes| {
                    let mut fields = bytes.as_slice();
                    SpendFields {
                        cv: *field(&mut fields),
                        nullifier: *field(&mut fields),
                        rk: *field(&mut fields),
                    }
                }),
            ))
        };
        leaves.sapling.reserve(output_count);
        let outputs = (!outputs.is_empty()).then(|| {
            output_digest(outputs.iter().map(|bytes| {
                let note = NoteFields::from_output(bytes);
                leaves
                    .sapling
                    .push(compact_note(&note.commitment, &note.key, note.ciphertext));
                note
            }))
        });
        self.take(layout::sapling_authorization(spend_count, output_count))?;
        Ok(sapling_digest(spends, outputs, balance))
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
        let is_ironwood = matches!(format, BundleCommitmentFormat::IronwoodV6);
        if is_ironwood {
            leaves.ironwood.reserve(count);
        } else {
            leaves.orchard.reserve(count);
        }
        let digests = action_digests(
            format,
            actions.iter().map(|bytes| {
                let action = ActionFields::from_action(bytes);
                let note = &action.note;
                if is_ironwood {
                    leaves
                        .ironwood
                        .push(Ironwood::leaf_bytes(&note.commitment, &action.nullifier));
                } else {
                    leaves.orchard.push(Orchard::leaf_bytes(
                        &note.commitment,
                        &action.nullifier,
                        &note.key,
                        note.ciphertext,
                    ));
                }
                action
            }),
        );
        let flags = self.take(1)?[0];
        let balance = self.take(8)?.try_into()?;
        let anchor = self.take(32)?.try_into()?;
        let proof = self.count()?;
        self.take(layout::action_authorization(count, proof))?;
        Ok(bundle_digest(format, digests, flags, balance, anchor))
    }
}

// The cursor bounds-checks whole records before exposing them. Pin the
// widths here so a change to the wire layout cannot silently drop a field.
const _: () = {
    assert!(layout::SPEND == 3 * 32);
    assert!(layout::OUTPUT == 3 * 32 + 580 + 80);
    assert!(layout::ACTION == layout::OUTPUT + 2 * 32);
};

fn field<'a, const N: usize>(bytes: &mut &'a [u8]) -> &'a [u8; N] {
    let (value, rest) = bytes
        .split_first_chunk()
        .expect("field fits the fixed-size record");
    *bytes = rest;
    value
}

impl<'a> NoteFields<'a> {
    fn from_output(bytes: &'a [u8; layout::OUTPUT]) -> Self {
        let mut fields = bytes.as_slice();
        Self::from_parts(*field(&mut fields), fields)
    }

    fn from_parts(cv: [u8; 32], mut fields: &'a [u8]) -> Self {
        Self {
            cv,
            commitment: *field(&mut fields),
            key: *field(&mut fields),
            ciphertext: field(&mut fields),
            outgoing: field(&mut fields),
        }
    }
}

impl<'a> ActionFields<'a> {
    fn from_action(bytes: &'a [u8; layout::ACTION]) -> Self {
        let mut fields = bytes.as_slice();
        let cv = *field(&mut fields);
        Self {
            nullifier: *field(&mut fields),
            rk: *field(&mut fields),
            note: NoteFields::from_parts(cv, fields),
        }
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
        let branch = row.word()?;
        let header = header_digest(version, branch, row.word()?, row.word()?);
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
