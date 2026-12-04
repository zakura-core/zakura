//! Mempool transaction standardness policy constants and helpers.
//!
//! These mirror zcashd's mempool policy for rejecting non-standard transactions
//! (`IsStandardTx()` and `AreInputsStandard()`). The transparent-input checks live in
//! `zakura-script`. The transaction verifier applies them before script verification, and
//! the storage-time policy in the parent module applies them again.

#[cfg(test)]
use zakura_chain::transparent;

// The transparent-input standardness checks (`AreInputsStandard()` and the spent-output
// classifier) are shared with the transaction verifier, which applies them to mempool
// transactions *before* script verification, so the two paths can't drift apart.
pub(super) use zakura_script::standard::{
    are_inputs_standard, standard_script_kind, MAX_STANDARD_SCRIPTSIG_SIZE,
};

/// The largest standard input script of a post-quantum (PQ) input: two pushes, a PQ
/// signature and the committed script, each at most the PQ push bound of
/// `zcash_script` plus its three-byte push opcode and length.
#[cfg(feature = "pq")]
pub const MAX_STANDARD_PQ_SCRIPTSIG_SIZE: usize = 2 * (zcash_script::pq::MAX_PUSH_BYTES + 3);

/// Maximum number of signature operations allowed per standard transaction (zcashd `MAX_STANDARD_TX_SIGOPS`).
/// <https://github.com/zcash/zcash/blob/v6.11.0/src/policy/policy.h#L22>
pub(super) const MAX_STANDARD_TX_SIGOPS: u32 = 4000;

/// Maximum number of public keys allowed in a standard multisig script.
/// <https://github.com/zcash/zcash/blob/v6.11.0/src/policy/policy.cpp#L46-L48>
pub(super) const MAX_STANDARD_MULTISIG_PUBKEYS: usize = 3;

// -- Test helper functions shared across test modules --

/// Build a P2PKH lock script: OP_DUP OP_HASH160 <20-byte hash> OP_EQUALVERIFY OP_CHECKSIG
#[cfg(test)]
pub(super) fn p2pkh_lock_script(hash: &[u8; 20]) -> transparent::Script {
    let mut s = vec![0x76, 0xa9, 0x14];
    s.extend_from_slice(hash);
    s.push(0x88);
    s.push(0xac);
    transparent::Script::new(&s)
}

#[cfg(all(test, feature = "pq"))]
mod pq_tests {
    use zcash_transparent::pq::ParameterSet;

    #[test]
    fn a_single_key_pq_input_fits_the_standard_size() {
        // A signature with its hash type byte and a single-key script, each with its
        // longest push prefix.
        let parameters = ParameterSet::Bonsai;
        let single_key =
            3 + (parameters.signature_bytes() + 1) + 3 + (parameters.public_key_bytes() + 2);
        assert!(single_key <= super::MAX_STANDARD_PQ_SCRIPTSIG_SIZE);
    }

    // The standard bound is tighter than the consensus bound on a PQ input.
    const _: () =
        assert!(super::MAX_STANDARD_PQ_SCRIPTSIG_SIZE < zcash_script::pq::MAX_INPUT_BYTES);
}
