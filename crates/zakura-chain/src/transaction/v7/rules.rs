//! The ZIP 248 rules that one v7 transaction decides by itself, which `zcash_primitives`
//! implements.

pub use zcash_primitives::transaction::v7::TransactionRuleError;

/// Why [`Transaction::check_v7_transaction_rules`](crate::transaction::Transaction::check_v7_transaction_rules)
/// rejected a v7 transaction.
#[derive(Clone, Debug, thiserror::Error)]
pub enum RuleCheckError {
    /// The transaction breaks a rule.
    #[error(transparent)]
    Rule(TransactionRuleError),

    /// `zcash_primitives` cannot represent the transaction in the given network upgrade,
    /// because it breaks a rule that `zcash_primitives` checks when decoding. That depends
    /// only on the transaction, so the transaction is invalid.
    #[error("zcash_primitives cannot represent the v7 transaction: {0}")]
    Unrepresentable(crate::Error),
}
