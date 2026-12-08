//! Shared size checks before either mempool verifies a transaction.

use zakura_chain::transaction::UnminedTx;
use zakura_mempool::storage::NonStandardTransactionError;

/// Maximum serialized bytes outside PQ transparent unlocking-script payloads.
/// Script length prefixes and all other transaction fields count toward this limit.
const MAX_OTHER_BYTES: usize = 250_000;

pub(super) fn check(tx: &UnminedTx, total_limit: u64) -> Result<(), NonStandardTransactionError> {
    let pq_script_lengths = tx
        .transaction()
        .pq_inputs()
        .iter()
        .map(|input| input.unlock_script.as_raw_bytes().len());
    check_sizes(tx.size(), total_limit, pq_script_lengths)
}

fn check_sizes(
    size: usize,
    total_limit: u64,
    scripts: impl Iterator<Item = usize>,
) -> Result<(), NonStandardTransactionError> {
    let total = usize::try_from(total_limit).unwrap_or(usize::MAX);
    // The common cases do not need to walk the inputs.
    let limit = if size > total || size <= MAX_OTHER_BYTES {
        total
    } else {
        // These payloads are disjoint slices of the serialized transaction.
        MAX_OTHER_BYTES.saturating_add(scripts.sum()).min(total)
    };
    if size > limit {
        return Err(NonStandardTransactionError::TransactionTooLarge {
            actual_bytes: size,
            max_bytes: u64::try_from(limit)
                .expect("the effective limit is bounded by the configured u64"),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_pq_unlocking_bytes_can_exceed_the_ordinary_limit() {
        for scripts in [vec![], vec![1], vec![24_000, 26_000]] {
            let limit = MAX_OTHER_BYTES + scripts.iter().sum::<usize>();
            assert!(check_sizes(limit, 400_000, scripts.iter().copied()).is_ok());
            assert!(check_sizes(limit + 1, 400_000, scripts.iter().copied()).is_err());
        }
        for total in [200_000, 250_000, 400_000] {
            assert!(check_sizes(total, total.try_into().unwrap(), [160_000].into_iter()).is_ok());
            assert!(
                check_sizes(total + 1, total.try_into().unwrap(), [160_000].into_iter()).is_err()
            );
        }
    }
}
