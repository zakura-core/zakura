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

/// The name of the [balance](super::AddressBalanceLocation) by PQ lookup key column family.
pub const BALANCE_BY_PQ_KEY: &str = "balance_by_pq_key";
