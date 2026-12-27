//! Transaction ID computation. Contains code for generating the Transaction ID
//! from the transaction.

use super::{Hash, Transaction};
use crate::serialization::{sha256d, ZcashSerialize};

/// A Transaction ID builder. It computes the transaction ID by hashing
/// different parts of the transaction, depending on the transaction version.
/// For V5 and V6 transactions, it follows [ZIP-244] and [ZIP-225].
///
/// [ZIP-244]: https://zips.z.cash/zip-0244
/// [ZIP-225]: https://zips.z.cash/zip-0225
pub(super) struct TxIdBuilder<'a> {
    trans: &'a Transaction,
}

impl<'a> TxIdBuilder<'a> {
    /// Return a new TxIdBuilder for the given transaction.
    pub fn new(trans: &'a Transaction) -> Self {
        TxIdBuilder { trans }
    }

    /// Compute the Transaction ID for the previously specified transaction, or return
    /// `None` if it has no encoding.
    pub(super) fn txid(self) -> Option<Hash> {
        // The v5 to v7 IDs hash parts of the transaction rather than its encoding, so
        // they would give an unencodable opaque payload shape the ID of another value.
        if !self.trans.opaque_payloads_are_encodable() {
            return None;
        }
        match self.trans {
            Transaction::V1 { .. }
            | Transaction::V2 { .. }
            | Transaction::V3 { .. }
            | Transaction::V4 { .. } => self.txid_v1_to_v4(),
            Transaction::V5 { .. } => self.txid_v5(),
            Transaction::V6 { .. } => self.txid_v6(),
            Transaction::V7Recovery(r) => Some(r.id),
            Transaction::V7Standard { .. } => Some(super::v7::V7Ref::of(self.trans)?.txid()),
        }
    }

    /// Compute the Transaction ID for transactions V1 to V4.
    /// In these cases it's simply the hash of the serialized transaction.
    fn txid_v1_to_v4(self) -> Option<Hash> {
        let mut hash_writer = sha256d::Writer::default();
        self.trans.zcash_serialize(&mut hash_writer).ok()?;
        Some(Hash(hash_writer.finish()))
    }

    /// Compute the Transaction ID for a V5 or V6 transaction.
    /// In this case it's the hash of a tree of hashes of specific parts of the
    /// transaction, as specified in ZIP-244 and ZIP-225.
    fn txid_v5(self) -> Option<Hash> {
        // Compute the v5/v6 ZIP-244 txid natively, directly from the parsed
        // transaction, avoiding the `librustzcash` reparse (see `super::zip244`).
        // Unsupported versions fall back to `librustzcash` below.
        if let Some(txid) = super::zip244::txid(self.trans) {
            return Some(txid);
        }

        let nu = self.trans.network_upgrade()?;

        Some(Hash(*self.trans.to_librustzcash(nu).ok()?.txid().as_ref()))
    }

    /// Passthrough to the ZIP-244 txid path for V6 transactions.
    fn txid_v6(self) -> Option<Hash> {
        self.txid_v5()
    }
}
