//! Recovery consumes the same checked fields as transaction decoding. It can discard
//! proofs and signatures without joining them to their outputs and actions.

use super::{header_field, ShieldedTransaction};
use crate::{
    recovery_tree::{ciphertext_leaf, Ironwood, Orchard, RecoveryLeaves, RecoveryPool, Sapling},
    serialization::{SerializationError, ZcashDeserialize, ZcashReader},
    shielded_pool::ShieldedPool,
    transaction::Transaction,
};

impl RecoveryLeaves {
    /// Appends the selected leaves from exactly one stored transaction, in wire order.
    /// An invalid transaction leaves all three vectors unchanged. Even the unselected
    /// bundles go through their normal decoding checks.
    pub fn read_transaction(
        &mut self,
        mut bytes: &[u8],
        pools: &[ShieldedPool],
    ) -> Result<(), SerializationError> {
        let version = [5, 6]
            .into_iter()
            .find(|&v| bytes.starts_with(&header_field(true, v).to_le_bytes()));
        let Some(version) = version else {
            // Other transaction formats use their existing decoders.
            let tx = Transaction::zcash_deserialize_from_slice(&mut bytes)?;
            check_end(bytes)?;
            if pools.contains(&ShieldedPool::Sapling) {
                self.sapling.extend(Sapling::leaves(&tx));
            }
            if pools.contains(&ShieldedPool::Orchard) {
                self.orchard.extend(Orchard::leaves(&tx));
            }
            if pools.contains(&ShieldedPool::Ironwood) {
                self.ironwood.extend(Ironwood::leaves(&tx));
            }
            return Ok(());
        };

        // The matched header is four bytes. Keep the remaining-length checks on every vector.
        let mut rest = &bytes[4..];
        let parts = ShieldedTransaction::read(&mut ZcashReader::from_slice(&mut rest), version)?;
        check_end(rest)?;
        if let Some(bundle) = parts
            .sapling
            .filter(|_| pools.contains(&ShieldedPool::Sapling))
        {
            self.sapling
                .extend(bundle.output_prefixes.iter().map(|output| {
                    ciphertext_leaf(
                        output.cm_u.to_bytes(),
                        (&output.ephemeral_key).into(),
                        &output.enc_ciphertext.0,
                    )
                }));
        }
        if let Some(bundle) = parts
            .orchard
            .filter(|_| pools.contains(&ShieldedPool::Orchard))
        {
            self.orchard
                .extend(bundle.actions.iter().map(Orchard::action_leaf));
        }
        if let Some(bundle) = parts
            .ironwood
            .filter(|_| pools.contains(&ShieldedPool::Ironwood))
        {
            self.ironwood
                .extend(bundle.actions.iter().map(Ironwood::action_leaf));
        }
        Ok(())
    }
}

fn check_end(rest: &[u8]) -> Result<(), SerializationError> {
    if rest.is_empty() {
        Ok(())
    } else {
        Err(SerializationError::Parse(
            "trailing bytes after stored transaction",
        ))
    }
}
