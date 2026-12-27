//! Helpers for post-quantum transactions built by hand and with Common.

use std::collections::HashMap;

use zakura_chain::{
    block::Height,
    transaction::{v7::V7Fields, Hash, Transaction},
    transparent::{OutPoint, PqOutput, Utxo},
};

/// The previous output of the shared spend's input at `index`.
pub(super) fn shared_outpoint(index: usize) -> OutPoint {
    OutPoint {
        hash: Hash([0x5a; 32]),
        index: u32::try_from(index).unwrap(),
    }
}

/// The unspent coins at the outpoints used by both shared spend builders.
pub(super) fn utxos_of(coins: &[PqOutput]) -> HashMap<OutPoint, Utxo> {
    coins
        .iter()
        .enumerate()
        .map(|(index, coin)| {
            (
                shared_outpoint(index),
                Utxo::new_pq(*coin, Height(1), false),
            )
        })
        .collect()
}

/// Returns the v7 fields that a test is about to change.
pub(super) fn v7_fields_mut(transaction: &mut Transaction) -> &mut V7Fields {
    let Transaction::V7Standard { v7_fields, .. } = transaction else {
        unreachable!("the fixtures are v7")
    };
    v7_fields
}
