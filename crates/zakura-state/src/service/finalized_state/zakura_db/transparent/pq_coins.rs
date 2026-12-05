//! Finalized post-quantum (PQ) coins read back with their kind.

use zakura_chain::{amount::Amount, block::Height, transaction, transparent};

use super::*;
use crate::{service::finalized_state::FinalizedState, Config};

fn pq_output() -> transparent::PqOutput {
    transparent::PqOutput {
        value: Amount::try_from(1_000u64).unwrap(),
        lock: transparent::PqLock {
            parameters: transparent::PqParameters::Bonsai,
            commitment: [3; 32],
        },
    }
}

#[test]
fn finalized_pq_coins_read_back_with_their_kind() {
    let _guard = zakura_test::init();

    let finalized = FinalizedState::new(
        &Config::ephemeral(),
        &zakura_chain::parameters::Network::Mainnet,
    )
    .unwrap();
    let db = finalized.db.db();
    let hash = transaction::Hash([4; 32]);
    let location = TransactionLocation::from_usize(Height(1), 1);
    let legacy = transparent::Utxo::new(
        transparent::Output::new(
            Amount::try_from(7u64).unwrap(),
            transparent::Script::new(&[0x51]),
        ),
        Height(1),
        false,
    );
    let pq = transparent::Utxo::new_pq(pq_output(), Height(1), false);

    let mut batch = DiskWriteBatch::new();
    batch.zs_insert(&db.cf_handle("tx_loc_by_hash").unwrap(), hash, location);
    for (index, utxo) in [(0, &legacy), (1, &pq)] {
        batch.zs_insert(
            &db.cf_handle("utxo_by_out_loc").unwrap(),
            OutputLocation::from_outpoint(location, &transparent::OutPoint { hash, index }),
            StoredCoin::of(utxo),
        );
    }
    db.write(batch).unwrap();

    let read = |index| {
        finalized
            .db
            .utxo(&transparent::OutPoint { hash, index })
            .expect("the coin is unspent")
            .utxo
    };
    assert_eq!(read(0), legacy);
    assert_eq!(read(1), pq);
    assert_eq!(read(1).pq_output(), Some(pq_output()));
}
