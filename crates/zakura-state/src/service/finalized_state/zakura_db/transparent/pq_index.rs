//! The post-quantum (PQ) key index: finalized PQ coins and the transactions that create or
//! spend them, by the lookup key of the coin's lock.
//!
//! It copies the transparent address index. The first output ever locked to a key stands for
//! the key in the location column families, as an address location does for an address.
//!
//! PQ key balances have a column family of their own, because a PQ lookup key is longer than
//! an address. PQ key locations share `utxo_loc_by_transparent_addr_loc` and
//! `tx_loc_by_transparent_addr_loc` with address locations. A key's location is the location
//! of a PQ output, and an address's location is the location of a legacy output, so no key
//! shares a location with an address. A PQ coin has no address, so the address index never
//! indexes one.
//!
//! # Correctness
//!
//! [`crate::constants::state_database_format_version_in_code()`] must be incremented
//! each time the database format (column, serialization, etc) changes.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    ops::RangeInclusive,
};

use zakura_chain::{
    amount::{self, Amount, Constraint, NonNegative},
    block::{BlockRef, Height},
    transaction::{self, Transaction},
    transparent,
};

use crate::{
    error::TransparentIndexesUnavailable,
    service::finalized_state::{
        disk_db::{DiskDb, DiskWriteBatch, ReadDisk, WriteDisk},
        disk_format::{
            transparent::{
                AddressBalanceLocation, AddressBalanceLocationInner, AddressLocation,
                AddressTransaction, AddressUnspentOutput, OutputLocation,
                PqKeyBalanceLocationUpdates,
            },
            TransactionLocation,
        },
        zakura_db::ZakuraDb,
    },
};

/// The name of the [balance](AddressBalanceLocation) by PQ lookup key column family.
pub const BALANCE_BY_PQ_KEY: &str = "balance_by_pq_key";

impl ZakuraDb {
    /// Returns the [`AddressBalanceLocation`] for a PQ lock's key, if it is in the finalized
    /// state.
    ///
    /// This raw lookup does not check [`Self::skips_transparent_indexes`].
    #[allow(clippy::unwrap_in_result)]
    pub(crate) fn pq_key_balance_location(
        &self,
        key: &transparent::PqLock,
    ) -> Option<AddressBalanceLocation> {
        let balance_by_pq_key = self.db.cf_handle(BALANCE_BY_PQ_KEY).unwrap();

        self.db.zs_get(&balance_by_pq_key, key)
    }

    /// Returns the balance and received balance for a PQ lock's key, if it is in the finalized
    /// state.
    ///
    /// # Errors
    ///
    /// Returns [`TransparentIndexesUnavailable`] if this database skips transparent indexes.
    pub fn pq_key_balance(
        &self,
        key: &transparent::PqLock,
    ) -> Result<Option<(Amount<NonNegative>, u64)>, TransparentIndexesUnavailable> {
        self.check_transparent_indexes_available()?;

        Ok(self
            .pq_key_balance_location(key)
            .map(|abl| (abl.balance(), abl.received())))
    }

    /// Returns the location of the first output locked to a PQ key, if it is in the finalized
    /// state. The address location column families use it in place of the key.
    ///
    /// This raw lookup does not check [`Self::skips_transparent_indexes`].
    pub(crate) fn pq_key_location(&self, key: &transparent::PqLock) -> Option<AddressLocation> {
        self.pq_key_balance_location(key)
            .map(|abl| abl.address_location())
    }

    /// Returns the unspent PQ outputs locked to `key`, if they are in the finalized state.
    ///
    /// # Errors
    ///
    /// Returns [`TransparentIndexesUnavailable`] if this database skips transparent indexes.
    pub fn pq_key_utxos(
        &self,
        key: &transparent::PqLock,
    ) -> Result<BTreeMap<OutputLocation, transparent::PqOutput>, TransparentIndexesUnavailable>
    {
        self.check_transparent_indexes_available()?;

        let Some(key_location) = self.pq_key_location(key) else {
            return Ok(BTreeMap::new());
        };

        // Ignore any outputs spent by blocks committed during this query
        Ok(self
            .address_utxo_locations(key_location)
            .iter()
            .filter_map(|key_out_loc| {
                let location = key_out_loc.unspent_output_location();
                let output = self
                    .utxo_by_location(location)?
                    .utxo
                    .pq_output()
                    .expect("the PQ key index only holds PQ coins");
                Some((location, output))
            })
            .collect())
    }

    /// Returns the transaction IDs that sent to or spent from `key`, in the finalized chain
    /// `query_height_range`.
    ///
    /// # Errors
    ///
    /// Returns [`TransparentIndexesUnavailable`] if this database skips transparent indexes.
    pub fn pq_key_tx_ids(
        &self,
        key: &transparent::PqLock,
        query_height_range: RangeInclusive<Height>,
    ) -> Result<BTreeMap<TransactionLocation, transaction::Hash>, TransparentIndexesUnavailable>
    {
        self.check_transparent_indexes_available()?;

        let Some(key_location) = self.pq_key_location(key) else {
            return Ok(BTreeMap::new());
        };

        // A key can't be spent from before its first output, so skip a key first used after
        // the end height.
        if key_location.height() > *query_height_range.end() {
            return Ok(BTreeMap::new());
        }

        Ok(self
            .address_transaction_locations(key_location, query_height_range)
            .iter()
            .map(|key_tx_loc| {
                let tx_loc = key_tx_loc.transaction_location();
                (
                    tx_loc,
                    self.tx_id_by_location(tx_loc)
                        .expect("transactions whose locations are stored must exist"),
                )
            })
            .collect())
    }

    /// Returns the finalized balances of the PQ keys that `new_outputs` and `spent_utxos`
    /// lock to, before the block that creates and spends them.
    ///
    /// Like the address balances of a block commit, the result holds full balances to insert
    /// once format upgrades finish, and balance changes to merge before then.
    pub(crate) fn pq_key_balances_before_block<'u>(
        &self,
        new_outputs: impl IntoIterator<Item = &'u transparent::Utxo>,
        spent_utxos: impl IntoIterator<Item = &'u transparent::Utxo>,
    ) -> PqKeyBalanceLocationUpdates {
        let changed_keys: HashSet<transparent::PqLock> = new_outputs
            .into_iter()
            .chain(spent_utxos)
            .filter_map(|utxo| utxo.pq_lock.as_deref().copied())
            .collect();

        if self.finished_format_upgrades() {
            PqKeyBalanceLocationUpdates::Insert(
                changed_keys
                    .into_iter()
                    .filter_map(|key| Some((key, self.pq_key_balance_location(&key)?)))
                    .collect(),
            )
        } else {
            PqKeyBalanceLocationUpdates::Merge(
                changed_keys
                    .into_iter()
                    .filter_map(|key| {
                        Some((key, self.pq_key_balance_location(&key)?.into_new_change()))
                    })
                    .collect(),
            )
        }
    }

    /// Returns the unspent PQ outputs locked to `keys` in the finalized chain.
    ///
    /// # Correctness
    ///
    /// Callers should apply the non-finalized UTXO changes for `keys` to the returned UTXOs,
    /// as for [`Self::partial_finalized_address_utxos`].
    ///
    /// # Errors
    ///
    /// Returns [`TransparentIndexesUnavailable`] if this database skips transparent indexes.
    pub fn partial_finalized_pq_utxos(
        &self,
        keys: &HashSet<transparent::PqLock>,
    ) -> Result<BTreeMap<OutputLocation, transparent::PqOutput>, TransparentIndexesUnavailable>
    {
        self.check_transparent_indexes_available()?;

        let mut utxos = BTreeMap::new();
        for key in keys {
            utxos.extend(self.pq_key_utxos(key)?);
        }

        Ok(utxos)
    }

    /// Returns the transaction IDs that sent to or spent from `keys`, in the finalized chain
    /// `query_height_range`.
    ///
    /// # Correctness
    ///
    /// Callers should combine the non-finalized transactions for `keys` with the returned
    /// transactions, as for [`Self::partial_finalized_transparent_tx_ids`].
    ///
    /// # Errors
    ///
    /// Returns [`TransparentIndexesUnavailable`] if this database skips transparent indexes.
    pub fn partial_finalized_pq_tx_ids(
        &self,
        keys: &HashSet<transparent::PqLock>,
        query_height_range: RangeInclusive<Height>,
    ) -> Result<BTreeMap<TransactionLocation, transaction::Hash>, TransparentIndexesUnavailable>
    {
        self.check_transparent_indexes_available()?;

        let mut tx_ids = BTreeMap::new();
        for key in keys {
            tx_ids.extend(self.pq_key_tx_ids(key, query_height_range.clone())?);
        }

        Ok(tx_ids)
    }

    /// Returns the total balance and received balance of `keys` in the finalized chain.
    ///
    /// # Correctness
    ///
    /// Callers should apply the non-finalized balance changes for `keys` to the returned
    /// balance, as for [`Self::partial_finalized_transparent_balance`].
    ///
    /// # Errors
    ///
    /// Returns [`TransparentIndexesUnavailable`] if this database skips transparent indexes.
    #[allow(clippy::unwrap_in_result)]
    pub fn partial_finalized_pq_key_balance(
        &self,
        keys: &HashSet<transparent::PqLock>,
    ) -> Result<(Amount<NonNegative>, u64), TransparentIndexesUnavailable> {
        self.check_transparent_indexes_available()?;

        let balance: amount::Result<(Amount<NonNegative>, u64)> = keys
            .iter()
            .filter_map(|key| {
                self.pq_key_balance_location(key)
                    .map(|abl| (abl.balance(), abl.received()))
            })
            .try_fold(
                (Amount::zero(), 0),
                |(a_balance, a_received): (Amount<NonNegative>, u64), (b_balance, b_received)| {
                    let received = a_received.saturating_add(b_received);
                    Ok(((a_balance + b_balance)?, received))
                },
            );

        Ok(balance.expect(
            "unexpected amount overflow: value balances are valid, so partial sum should be valid",
        ))
    }
}

impl DiskWriteBatch {
    /// Prepare a database batch with the PQ key index changes of the block at `height`, and
    /// return it without writing anything.
    ///
    /// The batch credits each PQ output's key, debits each PQ input's key through the coin it
    /// spends, and links each key to its unspent outputs and to the transactions that send to
    /// or spend from it. The links go in the address location column families. The transparent
    /// batch writes the coins themselves.
    ///
    /// The caller skips this batch when the database skips transparent indexes.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare_pq_key_index_batch(
        &mut self,
        db: &DiskDb,
        height: Height,
        block: &BlockRef,
        new_outputs_by_out_loc: &BTreeMap<OutputLocation, transparent::Utxo>,
        spent_utxos_by_outpoint: &HashMap<transparent::OutPoint, transparent::Utxo>,
        spent_utxos_by_out_loc: &BTreeMap<OutputLocation, transparent::Utxo>,
        mut key_balances: PqKeyBalanceLocationUpdates,
    ) {
        Self::prepare_pq_key_balance_updates(
            height,
            block.transactions(),
            spent_utxos_by_outpoint,
            &mut key_balances,
        );

        let key_location = |key: &transparent::PqLock| match &key_balances {
            PqKeyBalanceLocationUpdates::Merge(balance_changes) => balance_changes
                .get(key)
                .expect("the balance pass adds every key the block touches")
                .address_location(),
            PqKeyBalanceLocationUpdates::Insert(balances) => balances
                .get(key)
                .expect("the balance pass adds every key the block touches")
                .address_location(),
        };

        let utxo_loc_by_transparent_addr_loc =
            db.cf_handle("utxo_loc_by_transparent_addr_loc").unwrap();
        let tx_loc_by_transparent_addr_loc =
            db.cf_handle("tx_loc_by_transparent_addr_loc").unwrap();

        // Link each key to its new outputs, and to the transactions that create them. Insert
        // before the spends below delete, so a coin created and spent in this block ends up
        // deleted.
        for (output_location, utxo) in new_outputs_by_out_loc {
            let Some(key) = utxo.pq_lock.as_deref() else {
                continue;
            };
            let key_location = key_location(key);

            self.zs_insert(
                &utxo_loc_by_transparent_addr_loc,
                AddressUnspentOutput::new(key_location, *output_location),
                (),
            );
            self.zs_insert(
                &tx_loc_by_transparent_addr_loc,
                AddressTransaction::new(key_location, output_location.transaction_location()),
                (),
            );
        }

        // Unlink each key from its spent outputs.
        for (output_location, utxo) in spent_utxos_by_out_loc {
            let Some(key) = utxo.pq_lock.as_deref() else {
                continue;
            };

            self.zs_delete(
                &utxo_loc_by_transparent_addr_loc,
                AddressUnspentOutput::new(key_location(key), *output_location),
            );
        }

        // Link each key to the transactions that spend from it.
        for (tx_index, transaction) in block.transactions().enumerate() {
            let spending_tx_location = TransactionLocation::from_usize(height, tx_index);

            for input in transaction.pq_inputs() {
                let key = spent_pq_output(spent_utxos_by_outpoint, &input.outpoint).lock;

                self.zs_insert(
                    &tx_loc_by_transparent_addr_loc,
                    AddressTransaction::new(key_location(&key), spending_tx_location),
                    (),
                );
            }
        }

        let balance_by_pq_key = db.cf_handle(BALANCE_BY_PQ_KEY).unwrap();
        match key_balances {
            PqKeyBalanceLocationUpdates::Merge(balance_changes) => {
                for (key, balance_change) in balance_changes {
                    self.zs_merge(&balance_by_pq_key, key, balance_change);
                }
            }
            PqKeyBalanceLocationUpdates::Insert(balances) => {
                for (key, balance) in balances {
                    self.zs_insert(&balance_by_pq_key, key, balance);
                }
            }
        }
    }

    /// Update `key_balances` in memory for the PQ transfers in `transactions`, in block order,
    /// debiting each transaction's PQ inputs before crediting its PQ outputs.
    ///
    /// This copies [`Self::prepare_transparent_address_balance_updates`], so every
    /// intermediate per-key balance stays within the consensus range. PQ output `j` of a
    /// transaction with `n` legacy outputs is at output index `n + j`.
    fn prepare_pq_key_balance_updates<'t>(
        height: Height,
        transactions: impl Iterator<Item = &'t Transaction>,
        spent_utxos_by_outpoint: &HashMap<transparent::OutPoint, transparent::Utxo>,
        key_balances: &mut PqKeyBalanceLocationUpdates,
    ) {
        fn update_per_tx<
            't,
            C: Constraint + Copy + std::fmt::Debug,
            T: std::ops::DerefMut<Target = AddressBalanceLocationInner<C>>
                + From<AddressBalanceLocationInner<C>>,
        >(
            key_locs: &mut HashMap<transparent::PqLock, T>,
            height: Height,
            transactions: impl Iterator<Item = &'t Transaction>,
            spent_utxos_by_outpoint: &HashMap<transparent::OutPoint, transparent::Utxo>,
        ) {
            for (tx_index, transaction) in transactions.enumerate() {
                // Debit PQ inputs first.
                for input in transaction.pq_inputs() {
                    let spent = spent_pq_output(spent_utxos_by_outpoint, &input.outpoint);

                    key_locs
                        .get_mut(&spent.lock)
                        .expect("spent PQ coins must already have a key balance")
                        .spend_value(spent.value())
                        .expect("balance underflow already checked");
                }

                // Then credit PQ outputs, which follow the legacy outputs.
                let legacy_output_count = transaction.outputs().len();
                for (pq_index, output) in transaction.pq_outputs().iter().enumerate() {
                    let new_output_location = OutputLocation::from_usize(
                        height,
                        tx_index,
                        legacy_output_count + pq_index,
                    );

                    key_locs
                        .entry(output.lock)
                        .or_insert_with(|| {
                            AddressBalanceLocationInner::new(new_output_location).into()
                        })
                        .receive_value(output.value())
                        .expect("balance overflow already checked");
                }
            }
        }

        match key_balances {
            PqKeyBalanceLocationUpdates::Merge(balance_changes) => update_per_tx(
                balance_changes,
                height,
                transactions,
                spent_utxos_by_outpoint,
            ),
            PqKeyBalanceLocationUpdates::Insert(balances) => {
                update_per_tx(balances, height, transactions, spent_utxos_by_outpoint)
            }
        }
    }
}

/// Returns the PQ coin that the PQ input spending `outpoint` spends.
fn spent_pq_output(
    spent_utxos_by_outpoint: &HashMap<transparent::OutPoint, transparent::Utxo>,
    outpoint: &transparent::OutPoint,
) -> transparent::PqOutput {
    spent_utxos_by_outpoint
        .get(outpoint)
        .expect("spent outpoint must already be resolved")
        .pq_output()
        .expect("consensus refuses a PQ input that spends a legacy coin")
}
