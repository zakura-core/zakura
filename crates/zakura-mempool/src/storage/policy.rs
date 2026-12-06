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
    are_inputs_standard, standard_script_kind, MAX_STANDARD_PQ_SCRIPTSIG_SIZE,
    MAX_STANDARD_SCRIPTSIG_SIZE, MAX_STANDARD_TX_SIGOPS,
};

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

#[cfg(test)]
mod pq_tests {
    use zcash_script::{
        pq::{OP_CHECKPQSIG, OP_CHECKPQSIGADD},
        script::Code,
    };
    use zcash_transparent::pq::{output::PqOutput, ParameterSet};

    use zakura_script::standard::MAX_P2SH_SIGOPS;

    use super::MAX_STANDARD_PQ_SCRIPTSIG_SIZE;

    /// Pushes `data`, at least 2 bytes long, with its shortest prefix, as PQ inputs must.
    fn push(data: &[u8]) -> Vec<u8> {
        let mut bytes = match data.len() {
            // Each length fits the prefix it is matched to.
            len @ 2..=0x4b => vec![len as u8],
            len @ 0x4c..=0xff => vec![0x4c, len as u8],
            len => [&[0x4d][..], &(len as u16).to_le_bytes()].concat(),
        };
        bytes.extend_from_slice(data);
        bytes
    }

    /// The input script of a `k`-of-`n` Bonsai spend in which the first `k` keys sign,
    /// and the script it reveals, written as the design document's thresholds are.
    fn threshold_spend(k: u8, n: u8) -> (Vec<u8>, Code) {
        let parameters = ParameterSet::Bonsai;
        let mut body = Vec::new();
        for key in 0..n {
            body.extend(push(&vec![key; parameters.public_key_bytes()]));
            body.push(if key == 0 {
                OP_CHECKPQSIG
            } else {
                OP_CHECKPQSIGADD
            });
        }
        // OP_k, then OP_NUMEQUAL.
        body.extend([0x50 + k, 0x9c]);
        let body = Code(body);

        // The first key's slot is pushed last, since the script checks it first.
        let signature = vec![1; parameters.signature_bytes() + 1];
        let mut input: Vec<u8> = (0..n)
            .rev()
            .flat_map(|key| {
                if key < k {
                    push(&signature)
                } else {
                    vec![0x00]
                }
            })
            .collect();
        input.extend(push(&body.0));
        (input, body)
    }

    #[test]
    fn the_standard_size_is_the_zips() {
        assert_eq!(MAX_STANDARD_PQ_SCRIPTSIG_SIZE, 127_243);
    }

    #[test]
    fn every_threshold_within_the_check_limit_fits_the_standard_size() {
        // `MAX_P2SH_SIGOPS` is 15, which fits in `u8`.
        let limit = MAX_P2SH_SIGOPS as u8;
        // The design document's 2-of-3, then every k-of-k up to the check limit.
        for (k, n) in [(2, 3)].into_iter().chain((1..=limit).map(|k| (k, k))) {
            let (input, body) = threshold_spend(k, n);
            let spend = PqOutput::committing_to(ParameterSet::Bonsai, &body)
                .expect("the body is far below the script size limit")
                .authenticate_spend(&input)
                .expect("the input pushes the committed body last");
            assert_eq!(spend.sig_op_count(), u32::from(k), "{k}-of-{n}");
            assert!(
                input.len() <= MAX_STANDARD_PQ_SCRIPTSIG_SIZE,
                "a {k}-of-{n} input is {} bytes",
                input.len(),
            );
        }
    }

    // The standard bound is tighter than the consensus bound on a PQ input.
    const _: () =
        assert!(super::MAX_STANDARD_PQ_SCRIPTSIG_SIZE < zcash_script::pq::MAX_INPUT_SCRIPT_BYTES);
}
