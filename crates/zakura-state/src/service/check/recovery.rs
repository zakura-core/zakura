//! Checks for the spends of PQ shielded proofs, see `docs/design/pq-recovery-trees.md`.
//!
//! A PQ shielded proof shows that the notes it spends are in a recovery tree with a given root. The
//! checks here are the part that depends on the chain: that the root is one that the proof can use,
//! and that the notes are unspent. A tree without notes has no root, so no anchor matches it.
//!
//! Mempool and block validation check PQ shielded envelopes against their selected parent.

use std::{collections::HashSet, hash::Hash, sync::Arc};

use zakura_chain::{
    block::Height,
    ironwood, orchard,
    recovery_tree::{Ironwood, Node, Orchard, Sapling},
    sapling,
    shielded_pool::ShieldedPool,
    transaction::v7::{CheckedPqShielded, PqShieldedOperation},
};

use crate::{
    error::RecoverySpendError,
    service::{
        finalized_state::ZakuraDb,
        non_finalized_state::{Chain, ChainRecoveryPool},
        read::{
            chain_extending_finalized_tip, final_orchard_recovery_tree, recovery_tree, tip_height,
        },
    },
};

use super::nullifier;

/// The notes that a PQ shielded proof spends, and the root of the recovery tree that holds them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RecoverySpend {
    /// Notes of the Sapling pool.
    Sapling {
        /// The root of the Sapling recovery tree.
        anchor: Node<Sapling>,
        /// The nullifiers of the notes.
        nullifiers: Vec<sapling::Nullifier>,
    },

    /// Notes of the Orchard pool.
    Orchard {
        /// The root of the Orchard recovery tree.
        anchor: Node<Orchard>,
        /// The nullifiers of the notes.
        nullifiers: Vec<orchard::Nullifier>,
    },

    /// Notes of the Ironwood pool.
    Ironwood {
        /// The root of the Ironwood recovery tree.
        anchor: Node<Ironwood>,
        /// The nullifiers of the notes.
        nullifiers: Vec<ironwood::Nullifier>,
    },
}

/// Retry once with the latest best chain if finalization overtook the first read.
pub(crate) fn best_chain_recovery_spend(
    db: &ZakuraDb,
    mut latest: impl FnMut() -> Option<Arc<Chain>>,
    spend: &RecoverySpend,
) -> Result<(), RecoverySpendError> {
    let mut check = || recovery_spend(db, latest().as_ref(), spend);
    match check() {
        Err(RecoverySpendError::ChainChanged) => check(),
        result => result,
    }
}

/// Checks that `spend` could be in the next block of `chain`, or of the finalized chain if that is `None`.
///
/// A consensus rule must pass the chain that ends with the parent of the block, which can be another one
/// than the best chain.
///
/// This is not enough to accept a proof. The caller also has to verify it for a digest that it computes
/// from the transaction, check that nothing else in the same block spends the same notes, charge the value
/// balance, and add the nullifiers to the set of the pool. Section 5.1 of
/// `docs/design/pq-recovery-trees.md` has the whole list.
pub(crate) fn recovery_spend(
    db: &ZakuraDb,
    chain: Option<&Arc<Chain>>,
    spend: &RecoverySpend,
) -> Result<(), RecoverySpendError> {
    checked_spend(db, chain, spend).map(|_| ())
}

/// Return the independently frozen root for Sapling withdrawals. Check the
/// captured parent after the last read, including when a note was spent.
fn checked_spend(
    db: &ZakuraDb,
    chain: Option<&Arc<Chain>>,
    spend: &RecoverySpend,
) -> Result<Option<[u8; 32]>, RecoverySpendError> {
    let activation = db.network().recovery_activation_height();
    let (Some(tip), Some(activation)) = (tip_height(chain, db), activation) else {
        return Err(RecoverySpendError::NotActive);
    };
    if tip.next().is_ok_and(|next| next < activation) {
        return Err(RecoverySpendError::NotActive);
    }

    let result = check_anchor_and_notes(db, chain, spend, tip, activation);
    // Check after the last database read, even on error. A competing fork can become final
    // between the anchor and nullifier lookups. Its spends say nothing about this chain.
    let finalized = db.tip();
    let consistent = match chain {
        Some(chain) => chain_extending_finalized_tip(Some(chain), finalized).is_some(),
        None => finalized.map(|(height, _)| height) == Some(tip),
    };
    if !consistent {
        return Err(RecoverySpendError::ChainChanged);
    }
    result
}

/// Checks one pool against the captured chain and the live finalized database.
fn check_anchor_and_notes(
    db: &ZakuraDb,
    chain: Option<&Arc<Chain>>,
    spend: &RecoverySpend,
    tip: Height,
    activation: Height,
) -> Result<Option<[u8; 32]>, RecoverySpendError> {
    match spend {
        RecoverySpend::Sapling { anchor, nullifiers } => {
            // Without a pinned root the anchor check can replay the whole Sapling history, so
            // the lookups that can reject the spend cheaply come first.
            no_repeated_nullifiers(nullifiers)?;
            nullifier::sapling_notes_are_unspent(db, chain, nullifiers)?;
            let root = sapling_anchor(db, chain, tip, anchor)?;
            return Ok(Some(root));
        }
        RecoverySpend::Orchard { anchor, nullifiers } => {
            orchard_anchor(db, chain, tip, anchor)?;
            no_repeated_nullifiers(nullifiers)?;
            nullifier::orchard_notes_are_unspent(db, chain, nullifiers)?;
        }
        RecoverySpend::Ironwood { anchor, nullifiers } => {
            ironwood_anchor(db, chain, tip, anchor, activation)?;
            no_repeated_nullifiers(nullifiers)?;
            nullifier::ironwood_notes_are_unspent(db, chain, nullifiers)?;
        }
    }

    Ok(None)
}

/// Checks that `anchor` is the pinned or replayed final root of the Sapling recovery tree.
fn sapling_anchor(
    db: &ZakuraDb,
    chain: Option<&Arc<Chain>>,
    tip: Height,
    anchor: &Node<Sapling>,
) -> Result<[u8; 32], RecoverySpendError> {
    let pool = ShieldedPool::Sapling;

    let end = crate::service::read::recovery_tree::final_sapling_root(chain, db, tip)
        .ok_or(RecoverySpendError::TreeUnavailable { pool })?;
    end.root
        .filter(|root| *root == anchor.to_bytes())
        .ok_or(RecoverySpendError::UnknownAnchor { pool })
}

/// Checks that `anchor` is the root of the Orchard recovery tree at the end of the block before
/// activation, on the best chain. That is the only one that a proof can use.
fn orchard_anchor(
    db: &ZakuraDb,
    chain: Option<&Arc<Chain>>,
    tip: Height,
    anchor: &Node<Orchard>,
) -> Result<(), RecoverySpendError> {
    let pool = ShieldedPool::Orchard;
    // A pool that never opened before recovery cannot have a valid anchor on any node.
    if db
        .network()
        .recovery_tree_blocks(pool)
        .is_none_or(|blocks| blocks.is_empty())
    {
        return Err(RecoverySpendError::UnknownAnchor { pool });
    }
    let tree = final_orchard_recovery_tree(chain, db, tip)
        .ok_or(RecoverySpendError::TreeUnavailable { pool })?;
    if tree.root() != Some(*anchor) {
        return Err(RecoverySpendError::UnknownAnchor { pool });
    }
    Ok(())
}

/// Checks that `anchor` is the root of the Ironwood recovery tree at the end of the block preceding
/// `activation`, or of a later block of the selected chain.
fn ironwood_anchor(
    db: &ZakuraDb,
    chain: Option<&Arc<Chain>>,
    tip: Height,
    anchor: &Node<Ironwood>,
    activation: Height,
) -> Result<(), RecoverySpendError> {
    let pool = ShieldedPool::Ironwood;
    // The node must have the root of every block that the proof can refer to. Otherwise it can't
    // tell a wrong anchor from one that it does not know. The database has the trees of consecutive
    // blocks, and so has a chain. So it is enough to look at both ends of the two parts that hold the
    // blocks since the first valid one.
    let tree_at = |height| {
        recovery_tree::<Ironwood, _>(chain, db, height)
            .ok_or(RecoverySpendError::TreeUnavailable { pool })
    };
    let first = activation.previous().unwrap_or(Height::MIN);
    let first_tree = tree_at(first)?;
    tree_at(tip)?;

    // The database can already have blocks of another fork from the first block of `chain` on.
    let first_not_in_db = chain.map_or(Height::MAX, |chain| chain.non_finalized_root_height());
    // A node that follows the database of another one can have trees for its chain, although the other
    // node has stopped building them.
    if chain.is_some() && first < first_not_in_db {
        tree_at(first_not_in_db.previous().unwrap_or(Height::MIN))?;
    }

    // The block that a root is stored with is the first that ended with it, which can be before
    // activation even if the root is still current then.
    if first_tree.root() == Some(*anchor) {
        return Ok(());
    }
    let height_in_db = db
        .ironwood_recovery_anchor_height(anchor)
        .map_err(|error| {
            tracing::error!(%error, "can't look up the anchor of a recovery proof");
            RecoverySpendError::TreeUnavailable { pool }
        })?;
    let is_known = height_in_db.is_some_and(|height| height > first && height < first_not_in_db)
        || chain.is_some_and(|chain| chain_has_ironwood_recovery_root(chain, first, anchor));

    is_known
        .then_some(())
        .ok_or(RecoverySpendError::UnknownAnchor { pool })
}

/// Returns whether a block of `chain` after `first` ends with the Ironwood recovery root `anchor`.
///
/// This hashes the root of each block with notes, which is cheap because a non-finalized chain is
/// short.
fn chain_has_ironwood_recovery_root(chain: &Chain, first: Height, anchor: &Node<Ironwood>) -> bool {
    let mut trees: Vec<_> = Ironwood::chain_trees(chain).trees_after(first).collect();
    // Blocks without notes share the tree of the block before them.
    trees.dedup_by(|tree, previous| Arc::ptr_eq(tree, previous));

    trees.into_iter().any(|tree| tree.root() == Some(*anchor))
}

/// Checks that one proof does not spend the same note twice.
fn no_repeated_nullifiers<N: Eq + Hash>(nullifiers: &[N]) -> Result<(), RecoverySpendError> {
    let mut seen = HashSet::with_capacity(nullifiers.len());
    nullifiers
        .iter()
        .all(|nullifier| seen.insert(nullifier))
        .then_some(())
        .ok_or(RecoverySpendError::RepeatedNullifier)
}

/// Check a block transaction against its actual parent. Without a pin the block
/// verifier could not know which fork's Sapling root to use until now.
pub(crate) fn transaction(
    db: &ZakuraDb,
    chain: Option<&Arc<Chain>>,
    tx: &zakura_chain::transaction::Transaction,
) -> Result<(), RecoverySpendError> {
    if let Some((withdrawal, root)) = transaction_context(db, chain, tx)? {
        if !withdrawal
            .verify(Some(root))
            .map_err(RecoverySpendError::VerifierUnavailable)?
        {
            return Err(RecoverySpendError::InvalidPayment);
        }
    }
    Ok(())
}

/// Check anchors and unspent notes without doing proof verification on a read worker.
/// Return an unpinned withdrawal and its independently replayed root for the caller to verify.
/// The transaction verifier already has the public inputs for every other proof.
pub(crate) fn transaction_context<'a>(
    db: &ZakuraDb,
    chain: Option<&Arc<Chain>>,
    tx: &'a zakura_chain::transaction::Transaction,
) -> Result<Option<(CheckedPqShielded<'a>, [u8; 32])>, RecoverySpendError> {
    let Some(r) = tx
        .checked_pq_shielded()
        .map_err(|_| RecoverySpendError::InvalidPayment)?
    else {
        return Ok(None);
    };
    let chain = chain.filter(|c| !c.is_empty());
    // The selected parent can change after mempool verification, including across NU9.
    let next = tip_height(chain, db).and_then(|tip| tip.next().ok());
    if !next.is_some_and(|height| db.network().recovery_active(height)) {
        return Err(RecoverySpendError::NotActive);
    }
    let ironwood = match r.operation() {
        PqShieldedOperation::SaplingWithdrawal(withdrawal) => {
            let root = checked_spend(
                db,
                chain,
                &RecoverySpend::Sapling {
                    anchor: Node::from_bytes(withdrawal.anchor()),
                    nullifiers: tx.sapling_nullifiers().copied().collect(),
                },
            )?;

            if db.network().recovery_trees().sapling.is_some() {
                return Ok(None);
            }
            let root = root.ok_or(RecoverySpendError::TreeUnavailable {
                pool: ShieldedPool::Sapling,
            })?;
            return Ok(Some((r, root)));
        }
        PqShieldedOperation::KeySwitch { ironwood, orchard } => {
            if let Some(orchard) = orchard {
                recovery_spend(
                    db,
                    chain,
                    &RecoverySpend::Orchard {
                        anchor: Node::from_bytes(orchard.anchor()),
                        nullifiers: tx.orchard_nullifiers().copied().collect(),
                    },
                )?;
            }
            ironwood
        }
        PqShieldedOperation::Payment(ironwood) => ironwood,
    };
    recovery_spend(
        db,
        chain,
        &RecoverySpend::Ironwood {
            anchor: Node::from_bytes(ironwood.anchor()),
            nullifiers: tx.ironwood_nullifiers().copied().collect(),
        },
    )?;
    Ok(None)
}
