//! Transparent address and post-quantum (PQ) key indexes for non-finalized blocks.

use std::{
    collections::HashMap,
    hash::{BuildHasher, BuildHasherDefault, Hash, Hasher, RandomState},
    sync::OnceLock,
};

use zakura_chain::{
    amount::{Amount, NegativeAllowed, NonNegative},
    block::BlockRef,
    parameters::Network,
    transparent,
};

use crate::{
    request::ContextuallyVerifiedBlock, OutputLocation, TransactionIndex, TransactionLocation,
};

/// The transparent transfers of one non-finalized block, built the first time they are read.
///
/// No contextual check reads the transfers, so committing a block doesn't wait for them. The
/// write task builds them after it publishes the block. A reader that comes first builds them
/// itself, so no reader can observe a block without its transfers.
#[derive(Debug, Default)]
pub(crate) struct DeferredTransparentTransfers(OnceLock<BlockTransparentTransfers>);

impl DeferredTransparentTransfers {
    /// Returns the transfers of `block`, building them if nothing has yet.
    ///
    /// Every call must supply a block with the same transactions.
    pub(crate) fn get_or_build(
        &self,
        block: &ContextuallyVerifiedBlock,
        network: &Network,
    ) -> &BlockTransparentTransfers {
        self.0
            .get_or_init(|| BlockTransparentTransfers::new(block, network))
    }

    /// Returns true if nothing has read or built the transfers.
    #[cfg(test)]
    pub(crate) fn is_deferred(&self) -> bool {
        self.0.get().is_none()
    }
}

/// The blocks of a chain determine its transfers, and comparing chains compares their blocks.
/// So transfers that nothing has built equal any others.
impl PartialEq for DeferredTransparentTransfers {
    fn eq(&self, other: &Self) -> bool {
        match (self.0.get(), other.0.get()) {
            (Some(transfers), Some(other)) => transfers == other,
            (None, _) | (_, None) => true,
        }
    }
}

impl Eq for DeferredTransparentTransfers {}

/// The transparent transfers of one non-finalized block, by address and by PQ key.
///
/// Built once for each block. Every chain containing the block shares it, so
/// finalizing or forking never copies another chain's address index. A reorg removes it with
/// its block.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct BlockTransparentTransfers {
    by_address: HashMap<AddressKey, AddressBlockTransfers, BuildHasherDefault<KeyHasher>>,

    /// The PQ coins the block creates and spends, by the lock of each coin.
    by_pq_key: HashMap<transparent::PqLock, AddressBlockTransfers>,
}

/// A transparent address with its hash, so a query over many blocks hashes it once.
///
/// The hash is keyed by a random per-process seed, so block contents can't choose
/// colliding addresses.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct AddressKey {
    hash: u64,
    address: transparent::Address,
}

impl AddressKey {
    /// Hashes `address` for lookups in any block's index.
    pub(crate) fn new(address: transparent::Address) -> Self {
        static SEED: OnceLock<RandomState> = OnceLock::new();
        Self {
            hash: SEED.get_or_init(RandomState::new).hash_one(address),
            address,
        }
    }
}

impl Hash for AddressKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

/// Passes an [`AddressKey`]'s precomputed hash through unchanged.
#[derive(Default)]
pub(crate) struct KeyHasher(u64);

impl Hasher for KeyHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, _bytes: &[u8]) {
        unreachable!("address keys only write their precomputed hash")
    }

    fn write_u64(&mut self, hash: u64) {
        self.0 = hash;
    }
}

/// One address's or one PQ key's transparent transfers in one block.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct AddressBlockTransfers {
    /// The block's change to the address balance.
    balance: Amount<NegativeAllowed>,

    /// The total value the block sent to the address.
    received: u64,

    /// The outputs the block sent to the address, in block order.
    created: Vec<OutputLocation>,

    /// The outputs sent to the address that the block spends, with the spending
    /// transaction's index, in block order.
    spent: Vec<(TransactionIndex, OutputLocation)>,
}

impl BlockTransparentTransfers {
    /// Indexes the transparent outputs `block` creates and spends, legacy outputs by address
    /// and PQ outputs by key.
    ///
    /// # Panics
    ///
    /// Outside tests, if `block.spent_outputs` omits an output a transparent input spends.
    /// Always, if it omits an output a PQ input spends.
    pub(crate) fn new(block: &ContextuallyVerifiedBlock, network: &Network) -> Self {
        let mut by_address: HashMap<_, AddressBlockTransfers, _> = HashMap::default();
        let mut by_pq_key: HashMap<_, AddressBlockTransfers> = HashMap::default();

        for (transaction_index, transaction) in block.block.view().transactions().enumerate() {
            let transaction_location =
                TransactionLocation::from_usize(block.height, transaction_index);

            // Debit inputs before crediting outputs, as the finalized index does, so a coin
            // respent to its own address or key never counts twice in the running balance.
            for outpoint in transaction
                .inputs()
                .iter()
                .filter_map(transparent::Input::outpoint)
            {
                // TODO: fix tests to supply correct spent outputs, then turn this into an expect()
                let Some(spent_output) = block.spent_outputs.get(&outpoint) else {
                    if !cfg!(test) {
                        panic!(
                            "unexpected missing spent output: all spent outputs must be indexed"
                        );
                    }
                    continue;
                };
                let Some(address) = spent_output.utxo.output.address(network) else {
                    continue;
                };
                let transfers = by_address.entry(AddressKey::new(address)).or_default();
                transfers.balance = (transfers.balance
                    - spent_output
                        .utxo
                        .output
                        .value()
                        .constrain()
                        .expect("NonNegative values are always valid NegativeAllowed values"))
                .expect("total UTXO value has already been checked");
                transfers.spent.push((
                    transaction_location.index,
                    OutputLocation::from_outpoint(
                        TransactionLocation::from_usize(
                            spent_output.utxo.height,
                            spent_output.tx_index_in_block,
                        ),
                        &outpoint,
                    ),
                ));
            }

            for (output_index, output) in transaction.outputs().iter().enumerate() {
                let Some(address) = output.address(network) else {
                    continue;
                };
                let transfers = by_address.entry(AddressKey::new(address)).or_default();
                transfers.receive(output.value());
                transfers.created.push(OutputLocation::from_usize(
                    block.height,
                    transaction_index,
                    output_index,
                ));
            }

            for input in transaction.pq_inputs() {
                let spent_output = block
                    .spent_outputs
                    .get(&input.outpoint)
                    .expect("contextual validation resolves the coin each PQ input spends");
                let spent = spent_output
                    .utxo
                    .pq_output()
                    .expect("contextual validation refuses a PQ input that spends a legacy coin");
                let transfers = by_pq_key.entry(spent.lock).or_default();
                transfers.spend(spent.value());
                transfers.spent.push((
                    transaction_location.index,
                    OutputLocation::from_outpoint(
                        TransactionLocation::from_usize(
                            spent_output.utxo.height,
                            spent_output.tx_index_in_block,
                        ),
                        &input.outpoint,
                    ),
                ));
            }

            // PQ output `j` follows the legacy outputs, at output index `n + j`.
            let legacy_output_count = transaction.outputs().len();
            for (pq_index, output) in transaction.pq_outputs().iter().enumerate() {
                let transfers = by_pq_key.entry(output.lock).or_default();
                transfers.receive(output.value());
                transfers.created.push(OutputLocation::from_usize(
                    block.height,
                    transaction_index,
                    legacy_output_count + pq_index,
                ));
            }
        }

        Self {
            by_address,
            by_pq_key,
        }
    }

    /// Returns `address`'s transfers in this block, if it has any.
    pub(crate) fn get(&self, address: &AddressKey) -> Option<&AddressBlockTransfers> {
        self.by_address.get(address)
    }

    /// Returns the transfers of the PQ coins locked to `key` in this block, if it has any.
    pub(crate) fn get_pq(&self, key: &transparent::PqLock) -> Option<&AddressBlockTransfers> {
        self.by_pq_key.get(key)
    }
}

impl AddressBlockTransfers {
    /// Adds a created output's `value` to the balance and the received total.
    ///
    /// The received total saturates at `u64::MAX`, as the finalized index does. Coins that
    /// one block respends to the same address or key count again each time, so the total
    /// is not bounded by the money supply.
    fn receive(&mut self, value: Amount<NonNegative>) {
        self.balance = (self.balance
            + value
                .constrain()
                .expect("NonNegative values are always valid NegativeAllowed values"))
        .expect("total UTXO value has already been checked");
        self.received = self.received.saturating_add(u64::from(value));
    }

    /// Subtracts a spent output's `value` from the balance.
    fn spend(&mut self, value: Amount<NonNegative>) {
        self.balance = (self.balance
            - value
                .constrain()
                .expect("NonNegative values are always valid NegativeAllowed values"))
        .expect("total UTXO value has already been checked");
    }

    /// Returns the block's change to the address balance.
    pub(crate) fn balance(&self) -> Amount<NegativeAllowed> {
        self.balance
    }

    /// Returns the total value the block sent to the address.
    pub(crate) fn received(&self) -> u64 {
        self.received
    }

    /// Returns the outputs `block` sent to the address, in block order.
    ///
    /// `block` must be the block this index was built from. Some of the outputs might be
    /// spent later in the chain.
    pub(crate) fn created<'a>(
        &'a self,
        block: &'a BlockRef,
    ) -> impl Iterator<Item = (OutputLocation, &'a transparent::Output)> + 'a {
        self.created.iter().map(move |location| {
            let transaction = block
                .transaction_at(location.transaction_index().as_usize())
                .expect("address index locations refer to the block's transactions");
            let output = usize::try_from(location.output_index().index())
                .ok()
                .and_then(|index| transaction.outputs().get(index))
                .expect("address index locations refer to the block's outputs");
            (*location, output)
        })
    }

    /// Returns the PQ outputs `block` locked to the key, in block order.
    ///
    /// `block` must be the block this index was built from, and these must be a PQ key's
    /// transfers. Some of the outputs might be spent later in the chain.
    pub(crate) fn created_pq<'a>(
        &'a self,
        block: &'a BlockRef,
    ) -> impl Iterator<Item = (OutputLocation, &'a transparent::PqOutput)> + 'a {
        self.created.iter().map(move |location| {
            let transaction = block
                .transaction_at(location.transaction_index().as_usize())
                .expect("PQ key index locations refer to the block's transactions");
            let output = usize::try_from(location.output_index().index())
                .ok()
                .and_then(|index| index.checked_sub(transaction.outputs().len()))
                .and_then(|pq_index| transaction.pq_outputs().get(pq_index))
                .expect("PQ key index locations refer to the block's PQ outputs");
            (*location, output)
        })
    }

    /// Returns the locations of the outputs the block sent to the address, in block order.
    #[cfg(test)]
    pub(crate) fn created_locations(&self) -> &[OutputLocation] {
        &self.created
    }

    /// Returns the outputs sent to the address that the block spends.
    pub(crate) fn spent(&self) -> impl Iterator<Item = &OutputLocation> {
        self.spent.iter().map(|(_, spent)| spent)
    }

    /// Returns the indexes of the block's transactions that send to or spend from the
    /// address. An index repeats when a transaction has several such transfers.
    pub(crate) fn transaction_indexes(&self) -> impl Iterator<Item = TransactionIndex> + '_ {
        self.created
            .iter()
            .map(OutputLocation::transaction_index)
            .chain(self.spent.iter().map(|(spending, _)| *spending))
    }
}

#[cfg(test)]
mod tests;
