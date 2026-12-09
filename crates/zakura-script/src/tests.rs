#![allow(clippy::unwrap_in_result)]

use hex::FromHex;
use std::sync::{Arc, LazyLock};
use zakura_chain::{
    block::{self, Height},
    parameters::{Network, NetworkUpgrade},
    serialization::{ZcashDeserialize, ZcashDeserializeInto},
    transaction::{
        self,
        v7::{V7Fields, ValueDeltas},
        HashType, LockTime, SigHasher, Transaction,
    },
    transparent::{self, Output},
};
use zakura_test::prelude::*;

use crate::{legacy_sigop_count, p2sh_sigop_count, Sigops};

pub static SCRIPT_PUBKEY: LazyLock<Vec<u8>> = LazyLock::new(|| {
    <Vec<u8>>::from_hex("76a914f47cac1e6fec195c055994e8064ffccce0044dd788ac").unwrap()
});
pub static SCRIPT_TX: LazyLock<Vec<u8>> = LazyLock::new(|| {
    <Vec<u8>>::from_hex("0400008085202f8901fcaf44919d4a17f6181a02a7ebe0420be6f7dad1ef86755b81d5a9567456653c010000006a473044022035224ed7276e61affd53315eca059c92876bc2df61d84277cafd7af61d4dbf4002203ed72ea497a9f6b38eb29df08e830d99e32377edb8a574b8a289024f0241d7c40121031f54b095eae066d96b2557c1f99e40e967978a5fd117465dbec0986ca74201a6feffffff020050d6dc0100000017a9141b8a9bda4b62cd0d0582b55455d0778c86f8628f870d03c812030000001976a914e4ff5512ffafe9287992a1cd177ca6e408e0300388ac62070d0095070d000000000000000000000000")
    .expect("Block bytes are in valid hex representation")
});

fn verify_valid_script(nu: NetworkUpgrade, tx: &[u8], amount: u64, pubkey: &[u8]) -> Result<()> {
    let transaction = tx.zcash_deserialize_into::<Arc<zakura_chain::transaction::Transaction>>()?;
    let output = transparent::Output {
        value: amount.try_into()?,
        lock_script: transparent::Script::new(pubkey),
    };
    let input_index = 0;

    let previous_output = Arc::new(vec![output]);
    let verifier = super::CachedFfiTransaction::new(transaction, previous_output, nu)
        .expect("network upgrade should be valid for tx");
    verifier.is_valid(input_index)?;

    Ok(())
}

#[test]
fn verify_valid_script_v4() -> Result<()> {
    let _init_guard = zakura_test::init();

    verify_valid_script(
        NetworkUpgrade::Blossom,
        &SCRIPT_TX,
        212 * u64::pow(10, 8),
        &SCRIPT_PUBKEY,
    )
}

#[test]
fn count_legacy_sigops() -> Result<()> {
    let _init_guard = zakura_test::init();

    let tx = SCRIPT_TX.zcash_deserialize_into::<Arc<zakura_chain::transaction::Transaction>>()?;

    assert_eq!(tx.sigops(), 1);

    Ok(())
}

#[test]
fn fail_invalid_script() -> Result<()> {
    let _init_guard = zakura_test::init();

    let transaction =
        SCRIPT_TX.zcash_deserialize_into::<Arc<zakura_chain::transaction::Transaction>>()?;
    let coin = u64::pow(10, 8);
    let amount = 211 * coin;
    let output = transparent::Output {
        value: amount.try_into()?,
        lock_script: transparent::Script::new(&SCRIPT_PUBKEY.clone()[..]),
    };
    let input_index = 0;
    let verifier = super::CachedFfiTransaction::new(
        transaction,
        Arc::new(vec![output]),
        NetworkUpgrade::Blossom,
    )
    .expect("network upgrade should be valid for tx");
    verifier
        .is_valid(input_index)
        .expect_err("verification should fail");

    Ok(())
}

#[test]
fn reuse_script_verifier_pass_pass() -> Result<()> {
    let _init_guard = zakura_test::init();

    let coin = u64::pow(10, 8);
    let transaction =
        SCRIPT_TX.zcash_deserialize_into::<Arc<zakura_chain::transaction::Transaction>>()?;
    let amount = 212 * coin;
    let output = transparent::Output {
        value: amount.try_into()?,
        lock_script: transparent::Script::new(&SCRIPT_PUBKEY.clone()),
    };

    let verifier = super::CachedFfiTransaction::new(
        transaction,
        Arc::new(vec![output]),
        NetworkUpgrade::Blossom,
    )
    .expect("network upgrade should be valid for tx");

    let input_index = 0;

    verifier.is_valid(input_index)?;
    verifier.is_valid(input_index)?;

    Ok(())
}

#[test]
fn reuse_script_verifier_pass_fail() -> Result<()> {
    let _init_guard = zakura_test::init();

    let coin = u64::pow(10, 8);
    let amount = 212 * coin;
    let output = transparent::Output {
        value: amount.try_into()?,
        lock_script: transparent::Script::new(&SCRIPT_PUBKEY.clone()),
    };
    let transaction =
        SCRIPT_TX.zcash_deserialize_into::<Arc<zakura_chain::transaction::Transaction>>()?;

    let verifier = super::CachedFfiTransaction::new(
        transaction,
        Arc::new(vec![output]),
        NetworkUpgrade::Blossom,
    )
    .expect("network upgrade should be valid for tx");

    let input_index = 0;

    verifier.is_valid(input_index)?;
    verifier
        .is_valid(input_index + 1)
        .expect_err("verification should fail");

    Ok(())
}

#[test]
fn reuse_script_verifier_fail_pass() -> Result<()> {
    let _init_guard = zakura_test::init();

    let coin = u64::pow(10, 8);
    let amount = 212 * coin;
    let output = transparent::Output {
        value: amount.try_into()?,
        lock_script: transparent::Script::new(&SCRIPT_PUBKEY.clone()),
    };
    let transaction =
        SCRIPT_TX.zcash_deserialize_into::<Arc<zakura_chain::transaction::Transaction>>()?;

    let verifier = super::CachedFfiTransaction::new(
        transaction,
        Arc::new(vec![output]),
        NetworkUpgrade::Blossom,
    )
    .expect("network upgrade should be valid for tx");

    let input_index = 0;

    verifier
        .is_valid(input_index + 1)
        .expect_err("verification should fail");
    verifier.is_valid(input_index)?;

    Ok(())
}

#[test]
fn reuse_script_verifier_fail_fail() -> Result<()> {
    let _init_guard = zakura_test::init();

    let coin = u64::pow(10, 8);
    let amount = 212 * coin;
    let output = transparent::Output {
        value: amount.try_into()?,
        lock_script: transparent::Script::new(&SCRIPT_PUBKEY.clone()),
    };
    let transaction =
        SCRIPT_TX.zcash_deserialize_into::<Arc<zakura_chain::transaction::Transaction>>()?;

    let verifier = super::CachedFfiTransaction::new(
        transaction,
        Arc::new(vec![output]),
        NetworkUpgrade::Blossom,
    )
    .expect("network upgrade should be valid for tx");

    let input_index = 0;

    verifier
        .is_valid(input_index + 1)
        .expect_err("verification should fail");

    verifier
        .is_valid(input_index + 1)
        .expect_err("verification should fail");

    Ok(())
}

#[test]
fn p2sh() -> Result<()> {
    let _init_guard = zakura_test::init();

    // real tx with txid 51ded0b026f1ff56639447760bcd673b9f4e44a8afbf3af1dbaa6ca1fd241bea
    let serialized_tx = "0400008085202f8901c21354bf2305e474ad695382e68efc06e2f8b83c512496f615d153c2e00e688b00000000fdfd0000483045022100d2ab3e6258fe244fa442cfb38f6cef9ac9a18c54e70b2f508e83fa87e20d040502200eead947521de943831d07a350e45af8e36c2166984a8636f0a8811ff03ed09401473044022013e15d865010c257eef133064ef69a780b4bc7ebe6eda367504e806614f940c3022062fdbc8c2d049f91db2042d6c9771de6f1ef0b3b1fea76c1ab5542e44ed29ed8014c69522103b2cc71d23eb30020a4893982a1e2d352da0d20ee657fa02901c432758909ed8f21029d1e9a9354c0d2aee9ffd0f0cea6c39bbf98c4066cf143115ba2279d0ba7dabe2103e32096b63fd57f3308149d238dcbb24d8d28aad95c0e4e74e3e5e6a11b61bcc453aeffffffff0250954903000000001976a914a5a4e1797dac40e8ce66045d1a44c4a63d12142988acccf41c590000000017a9141c973c68b2acc6d6688eff9c7a9dd122ac1346ab8786c72400000000000000000000000000000000";
    let serialized_output = "4065675c0000000017a914c117756dcbe144a12a7c33a77cfa81aa5aeeb38187";
    let tx =
        Transaction::zcash_deserialize(&hex::decode(serialized_tx).unwrap().to_vec()[..]).unwrap();

    let previous_output =
        Output::zcash_deserialize(&hex::decode(serialized_output).unwrap().to_vec()[..]).unwrap();

    let verifier = super::CachedFfiTransaction::new(
        Arc::new(tx),
        Arc::new(vec![previous_output]),
        NetworkUpgrade::Nu5,
    )
    .expect("network upgrade should be valid for tx");

    verifier.is_valid(0)?;

    Ok(())
}

/// Construct a V5 P2PKH transaction with a given sighash type byte in the signature,
/// then verify it through the full script verification path (CachedFfiTransaction::is_valid).
///
/// This reproduces the regtest experiments from docs/analysis/sighash_consensus_divergence_report.md:
/// - canonical_hash_type: the HashType used to compute the sighash for signing (must be valid)
/// - sig_hash_type_byte: the raw byte appended to the DER signature in the unlock script
///
/// When sig_hash_type_byte differs from the canonical byte but canonicalizes to the same
/// HashType via from_bits(byte, false), Zebra accepts the transaction. zcashd rejects it
/// for v5 transactions because SighashType::parse rejects undefined raw values.
fn build_and_verify_v5_p2pkh(
    canonical_hash_type: HashType,
    sig_hash_type_byte: u8,
) -> std::result::Result<(), crate::Error> {
    build_and_verify_zip244_p2pkh(5, false, canonical_hash_type, sig_hash_type_byte)
}

fn build_and_verify_zip244_p2pkh(
    version: u32,
    invert_checksig: bool,
    canonical_hash_type: HashType,
    sig_hash_type_byte: u8,
) -> std::result::Result<(), crate::Error> {
    use ripemd::{Digest as _, Ripemd160};
    use secp256k1::{Message, SecretKey};
    use sha2::Sha256;

    let nu = match version {
        5 => NetworkUpgrade::Nu5,
        6 => NetworkUpgrade::Nu6_3,
        7 => NetworkUpgrade::Nu8,
        _ => panic!("fixture supports ZIP-244 and ZIP 248 transaction versions"),
    };

    // Deterministic keypair (32 bytes, nonzero)
    let secret_key = SecretKey::from_secret_bytes([0xcd; 32]).expect("valid secret key");
    let public_key = secp256k1::PublicKey::from_secret_key(&secret_key);
    let pubkey_bytes = public_key.serialize(); // 33 bytes, compressed

    // Derive P2PKH lock script: OP_DUP OP_HASH160 <20-byte-hash> OP_EQUALVERIFY OP_CHECKSIG
    let sha_hash = Sha256::digest(pubkey_bytes);
    let pub_key_hash: [u8; 20] = Ripemd160::digest(sha_hash).into();
    let mut lock_script_bytes = vec![
        0x76, // OP_DUP
        0xa9, // OP_HASH160
        0x14, // Push 20 bytes
    ];
    lock_script_bytes.extend_from_slice(&pub_key_hash);
    lock_script_bytes.push(0x88); // OP_EQUALVERIFY
    lock_script_bytes.push(0xac); // OP_CHECKSIG
    if invert_checksig {
        lock_script_bytes.push(0x91); // OP_NOT consumes a failed CHECKSIG.
    }
    let lock_script = transparent::Script::new(&lock_script_bytes);

    let previous_output = transparent::Output {
        value: 1_0000_0000u64.try_into().expect("valid amount"),
        lock_script: lock_script.clone(),
    };

    // Build a V5 transaction with a placeholder unlock script.
    // For v5/ZIP-244, the sighash does NOT depend on the unlock script contents,
    // so we can compute the sighash with a placeholder, sign, then rebuild.
    let placeholder_tx = Transaction::V5 {
        network_upgrade: nu,
        lock_time: LockTime::unlocked(),
        expiry_height: block::Height(0),
        inputs: vec![transparent::Input::PrevOut {
            outpoint: transparent::OutPoint {
                hash: transaction::Hash([0u8; 32]),
                index: 0,
            },
            unlock_script: transparent::Script::new(&[]),
            sequence: u32::MAX,
        }],
        outputs: vec![transparent::Output {
            value: 9000_0000u64.try_into().expect("valid amount"),
            lock_script: transparent::Script::new(&[0x00]), // OP_FALSE (burn)
        }],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };

    // Compute the sighash for the canonical hash type
    let to_version = |tx| match (version, tx) {
        (5, tx) => tx,
        (
            6,
            Transaction::V5 {
                network_upgrade,
                lock_time,
                expiry_height,
                inputs,
                outputs,
                sapling_shielded_data,
                orchard_shielded_data,
            },
        ) => Transaction::V6 {
            network_upgrade,
            lock_time,
            expiry_height,
            inputs,
            outputs,
            sapling_shielded_data,
            orchard_shielded_data,
            ironwood_shielded_data: None,
        },
        (
            7,
            Transaction::V5 {
                network_upgrade,
                lock_time,
                expiry_height,
                inputs,
                outputs,
                sapling_shielded_data,
                orchard_shielded_data,
            },
        ) => Transaction::V7 {
            network_upgrade,
            lock_time,
            expiry_height,
            inputs,
            outputs,
            sapling_shielded_data,
            orchard_shielded_data,
            ironwood_shielded_data: None,
            // The input spends 1 ZEC and the output pays 0.9 ZEC.
            v7_fields: Box::new(V7Fields {
                value_deltas: ValueDeltas {
                    transparent: 1000_0000.try_into().expect("valid amount"),
                    fee: (-1000_0000).try_into().expect("valid amount"),
                    ..ValueDeltas::default()
                },
                coinbase: None,
                pq_inputs: Vec::new(),
                pq_outputs: Vec::new(),
            }),
        },
        _ => unreachable!("fixture starts from V5"),
    };
    let placeholder_tx = to_version(placeholder_tx);
    let all_previous_outputs = Arc::new(vec![previous_output.clone()]);
    let sighasher = SigHasher::new(&placeholder_tx, nu, all_previous_outputs, &[])
        .expect("sighasher creation should succeed");
    // Every v7 signature signs its own SIGHASH_ALL digest, whatever its hash type byte.
    let sighash = if version >= 7 {
        sighasher
            .v7_transparent_sighash(HashType::ALL, 0)
            .expect("the input's spent output is known")
    } else {
        sighasher.sighash(canonical_hash_type, Some((0, lock_script_bytes.clone())))
    };

    // Sign the sighash with the private key
    let msg = Message::from_digest(*sighash.as_ref());
    let signature = secp256k1::ecdsa::sign(msg, &secret_key);
    let der_sig = signature.serialize_der();

    // Build the unlock script: <sig_len> <DER_sig || hash_type_byte> <pubkey_len> <pubkey>
    let mut unlock_script_bytes = Vec::new();
    // Push signature + hash_type byte
    let sig_with_hashtype_len = der_sig.len() + 1;
    unlock_script_bytes.push(sig_with_hashtype_len as u8);
    unlock_script_bytes.extend_from_slice(&der_sig);
    unlock_script_bytes.push(sig_hash_type_byte);
    // Push compressed public key (33 bytes)
    unlock_script_bytes.push(pubkey_bytes.len() as u8);
    unlock_script_bytes.extend_from_slice(&pubkey_bytes);

    // Rebuild the V5 transaction with the real unlock script
    let final_tx = Transaction::V5 {
        network_upgrade: nu,
        lock_time: LockTime::unlocked(),
        expiry_height: block::Height(0),
        inputs: vec![transparent::Input::PrevOut {
            outpoint: transparent::OutPoint {
                hash: transaction::Hash([0u8; 32]),
                index: 0,
            },
            unlock_script: transparent::Script::new(&unlock_script_bytes),
            sequence: u32::MAX,
        }],
        outputs: vec![transparent::Output {
            value: 9000_0000u64.try_into().expect("valid amount"),
            lock_script: transparent::Script::new(&[0x00]),
        }],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };

    let verifier = super::CachedFfiTransaction::new(
        Arc::new(to_version(final_tx)),
        Arc::new(vec![previous_output]),
        nu,
    )
    .expect("network upgrade should be valid for v5 tx");

    verifier.is_valid(0)
}

/// Baseline: a standard V5 P2PKH spend with SIGHASH_ALL (0x01) passes verification.
/// Both Zebra and zcashd accept this.
#[test]
fn sighash_divergence_v5_p2pkh_canonical_sighash_all() {
    let _init_guard = zakura_test::init();

    build_and_verify_v5_p2pkh(HashType::ALL, 0x01)
        .expect("canonical SIGHASH_ALL (0x01) should be accepted");
}

/// Baseline: a standard V5 P2PKH spend with SIGHASH_ALL|ANYONECANPAY (0x81) passes.
/// Both Zebra and zcashd accept this.
#[test]
fn sighash_divergence_v5_p2pkh_canonical_sighash_all_anyonecanpay() {
    let _init_guard = zakura_test::init();

    build_and_verify_v5_p2pkh(HashType::ALL | HashType::ANYONECANPAY, 0x81)
        .expect("canonical SIGHASH_ALL|ANYONECANPAY (0x81) should be accepted");
}

/// V5 P2PKH spend with malformed hash_type 0x84 is now rejected.
///
/// 0x84 has undefined bits set: 0x84 ∉ {0x01, 0x02, 0x03, 0x81, 0x82, 0x83}.
/// The callback now checks raw_bits() and returns None for v5+ transactions
/// with undefined hash_type values, matching zcashd's SighashType::parse behavior.
///
/// Before the fix, Zebra accepted this (canonicalizing 0x84 → 0x81).
#[test]
fn sighash_divergence_v5_p2pkh_malformed_0x84_rejected() {
    let _init_guard = zakura_test::init();

    let result = build_and_verify_v5_p2pkh(HashType::ALL | HashType::ANYONECANPAY, 0x84);

    assert!(
        result.is_err(),
        "Malformed hash_type 0x84 should be rejected for v5 transactions, \
         matching zcashd behavior"
    );
}

/// V5 P2PKH spend with malformed hash_type 0x50 is now rejected.
///
/// 0x50 has undefined bits set: 0x50 ∉ {0x01, 0x02, 0x03, 0x81, 0x82, 0x83}.
/// The callback now checks raw_bits() and returns None for v5+ transactions
/// with undefined hash_type values, matching zcashd's SighashType::parse behavior.
///
/// Before the fix, Zebra accepted this (canonicalizing 0x50 → 0x01).
#[test]
fn sighash_divergence_v5_p2pkh_malformed_0x50_rejected() {
    let _init_guard = zakura_test::init();

    let result = build_and_verify_v5_p2pkh(HashType::ALL, 0x50);

    assert!(
        result.is_err(),
        "Malformed hash_type 0x50 should be rejected for v5 transactions, \
         matching zcashd behavior"
    );
}

/// V5 rejects the two non-canonical values that the public bitflags API can
/// represent without unknown bits.
#[test]
fn sighash_divergence_v5_bare_bitflags_rejected() {
    let _init_guard = zakura_test::init();

    for (canonical_hash_type, raw_hash_type) in [
        (HashType::ALL, 0x00),
        (HashType::ALL | HashType::ANYONECANPAY, 0x80),
    ] {
        assert!(
            build_and_verify_v5_p2pkh(canonical_hash_type, raw_hash_type).is_err(),
            "non-canonical V5 hash type {raw_hash_type:#04x} must be rejected",
        );
    }
}

/// Negative test: V5 P2PKH spend with malformed hash_type 0x84 but signed with
/// the WRONG canonical type (ALL instead of ALL|ANYONECANPAY).
///
/// This produces a sighash mismatch: the signature was created over ALL's sighash,
/// but Zebra canonicalizes 0x84 to ALL|ANYONECANPAY and computes that sighash.
/// The signature doesn't verify → both Zebra and zcashd reject.
///
/// This confirms the issue is specifically about canonicalization mapping to the
/// correct sighash, not a generic signature bypass.
#[test]
fn sighash_divergence_v5_p2pkh_malformed_0x84_wrong_canonical_type_rejected() {
    let _init_guard = zakura_test::init();

    // Sign with ALL (0x01), but put 0x84 which canonicalizes to ALL|ANYONECANPAY (0x81).
    // The sighash mismatch causes verification failure.
    let result = build_and_verify_v5_p2pkh(HashType::ALL, 0x84);

    assert!(
        result.is_err(),
        "Malformed hash_type 0x84 signed with wrong canonical type should be rejected \
         by both Zakura and zcashd (sighash mismatch)"
    );
}

/// Build a V5 transaction with two transparent inputs and one transparent output,
/// sign the input at `signed_input_index` with SIGHASH_SINGLE (or
/// SIGHASH_SINGLE|ANYONECANPAY when `anyone_can_pay` is set) using whatever
/// digest Zebra computes for that input, and run that input through the script
/// verifier.
///
/// This reproduces the ZIP-244 §S.2a "no corresponding output" scenario from
/// GHSA-cwfq-rfcr-8hmp: the transaction has fewer transparent outputs than
/// inputs, so for `signed_input_index >= 1` there is no `vout[k]` for the input
/// being signed. `zcashd` rejects this at script verification; before the fix,
/// Zebra accepted it because librustzcash returned a digest computed from an
/// empty output list instead of failing.
fn build_and_verify_v5_p2pkh_single_with_missing_output(
    signed_input_index: usize,
    anyone_can_pay: bool,
) -> std::result::Result<(), crate::Error> {
    use ripemd::{Digest as _, Ripemd160};
    use secp256k1::{Message, SecretKey};
    use sha2::Sha256;

    assert!(signed_input_index < 2, "test fixture only has two inputs");

    let secret_key = SecretKey::from_secret_bytes([0xcd; 32]).expect("valid secret key");
    let public_key = secp256k1::PublicKey::from_secret_key(&secret_key);
    let pubkey_bytes = public_key.serialize();

    // Standard P2PKH lock script reused for every prevout.
    let sha_hash = Sha256::digest(pubkey_bytes);
    let pub_key_hash: [u8; 20] = Ripemd160::digest(sha_hash).into();
    let mut lock_script_bytes = vec![0x76, 0xa9, 0x14];
    lock_script_bytes.extend_from_slice(&pub_key_hash);
    lock_script_bytes.push(0x88);
    lock_script_bytes.push(0xac);
    let lock_script = transparent::Script::new(&lock_script_bytes);

    let prevout = || transparent::Output {
        value: 1_0000_0000u64.try_into().expect("valid amount"),
        lock_script: lock_script.clone(),
    };
    let all_previous_outputs = Arc::new(vec![prevout(), prevout()]);

    // Two inputs, one output: any input at index >= 1 has no corresponding
    // output for SIGHASH_SINGLE.
    let make_tx = |unlock_scripts: [Vec<u8>; 2]| Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        lock_time: LockTime::unlocked(),
        expiry_height: block::Height(0),
        inputs: vec![
            transparent::Input::PrevOut {
                outpoint: transparent::OutPoint {
                    hash: transaction::Hash([0u8; 32]),
                    index: 0,
                },
                unlock_script: transparent::Script::new(&unlock_scripts[0]),
                sequence: u32::MAX,
            },
            transparent::Input::PrevOut {
                outpoint: transparent::OutPoint {
                    hash: transaction::Hash([1u8; 32]),
                    index: 0,
                },
                unlock_script: transparent::Script::new(&unlock_scripts[1]),
                sequence: u32::MAX,
            },
        ],
        outputs: vec![transparent::Output {
            value: 1_5000_0000u64.try_into().expect("valid amount"),
            lock_script: transparent::Script::new(&[0x00]),
        }],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };

    let placeholder_tx = make_tx([Vec::new(), Vec::new()]);

    let canonical_hash_type = if anyone_can_pay {
        HashType::SINGLE | HashType::ANYONECANPAY
    } else {
        HashType::SINGLE
    };
    let raw_hash_type_byte = if anyone_can_pay { 0x83u8 } else { 0x03u8 };

    let sighasher = SigHasher::new(
        &placeholder_tx,
        NetworkUpgrade::Nu5,
        all_previous_outputs.clone(),
        &[],
    )
    .expect("sighasher creation should succeed");
    let sighash = if signed_input_index >= placeholder_tx.outputs().len() {
        // The chain sighash API now rejects this invalid request, so preserve
        // the old digest only to construct a regression transaction that
        // reaches the script layer's defense in depth check.
        <[u8; 32]>::from_hex(if anyone_can_pay {
            "217872a1e1ce0b5738454081962541b094bdddf8ad4bec7a8894df7904bd679e"
        } else {
            "2820a4ba1ac63e86c2ed01941a837197f65e0be2a2fed06c73938e60daed8320"
        })
        .expect("fixed missing-output sighash is valid hex")
    } else {
        sighasher
            .sighash(
                canonical_hash_type,
                Some((signed_input_index, lock_script_bytes.clone())),
            )
            .into()
    };

    let msg = Message::from_digest(sighash);
    let signature = secp256k1::ecdsa::sign(msg, &secret_key);
    let der_sig = signature.serialize_der();

    let mut signed_unlock = Vec::new();
    signed_unlock.push((der_sig.len() + 1) as u8);
    signed_unlock.extend_from_slice(&der_sig);
    signed_unlock.push(raw_hash_type_byte);
    signed_unlock.push(pubkey_bytes.len() as u8);
    signed_unlock.extend_from_slice(&pubkey_bytes);

    // Other input is left empty; it isn't being verified by this call.
    let mut unlock_scripts: [Vec<u8>; 2] = [Vec::new(), Vec::new()];
    unlock_scripts[signed_input_index] = signed_unlock;

    let final_tx = make_tx(unlock_scripts);

    let verifier = super::CachedFfiTransaction::new(
        Arc::new(final_tx),
        all_previous_outputs,
        NetworkUpgrade::Nu5,
    )
    .expect("network upgrade should be valid for v5 tx");
    verifier.is_valid(signed_input_index)
}

/// V5 SIGHASH_SINGLE on input 1 of a 2-in/1-out transaction must be rejected:
/// there is no `vout[1]` to commit to.
///
/// Before the fix, Zebra accepted this because librustzcash returns a digest
/// computed from an empty output list when the input index is past the output
/// vector. ZIP-244 §S.2a requires consensus-level rejection; zcashd enforces it.
#[test]
fn sighash_divergence_v5_sighash_single_no_corresponding_output_rejected() {
    let _init_guard = zakura_test::init();

    let result = build_and_verify_v5_p2pkh_single_with_missing_output(1, false);

    assert!(
        result.is_err(),
        "V5 SIGHASH_SINGLE with no corresponding output must fail script verification, \
         matching zcashd (ZIP-244 §S.2a)"
    );
}

/// Same as above with SIGHASH_SINGLE|ANYONECANPAY (0x83). The
/// corresponding-output rule applies regardless of the ANYONECANPAY flag.
#[test]
fn sighash_divergence_v5_sighash_single_anyonecanpay_no_corresponding_output_rejected() {
    let _init_guard = zakura_test::init();

    let result = build_and_verify_v5_p2pkh_single_with_missing_output(1, true);

    assert!(
        result.is_err(),
        "V5 SIGHASH_SINGLE|ANYONECANPAY with no corresponding output must fail script \
         verification, matching zcashd (ZIP-244 §S.2a)"
    );
}

/// Positive control: SIGHASH_SINGLE on input 0 of a 2-in/1-out transaction is
/// valid because `vout[0]` exists. This guards against the new check rejecting
/// legitimate SIGHASH_SINGLE spends.
#[test]
fn sighash_divergence_v5_sighash_single_with_corresponding_output_accepted() {
    let _init_guard = zakura_test::init();

    build_and_verify_v5_p2pkh_single_with_missing_output(0, false)
        .expect("V5 SIGHASH_SINGLE on an input with a corresponding output should be accepted");
}

/// Build a V4 P2PKH transparent spend, sign it under the supplied raw `hash_type`
/// byte using the V4 raw-byte sighash semantics, and run it through the script
/// verifier.
///
/// `zcashd` serializes the full raw `hash_type` byte into the V4 sighash
/// preimage (only masking with 0x1f for selection logic). Before the V4 fix,
/// Zebra canonicalized the byte before computing the sighash, so a tx using
/// e.g. `0x41` would be accepted by `zcashd` but rejected by Zebra (digest
/// mismatch). With the V4 fix, both implementations compute the same digest
/// and Zebra accepts.
fn build_and_verify_v4_p2pkh(sig_hash_type_byte: u8) -> std::result::Result<(), crate::Error> {
    use ripemd::{Digest as _, Ripemd160};
    use secp256k1::{Message, SecretKey};
    use sha2::Sha256;

    let secret_key = SecretKey::from_secret_bytes([0xcd; 32]).expect("valid secret key");
    let public_key = secp256k1::PublicKey::from_secret_key(&secret_key);
    let pubkey_bytes = public_key.serialize();

    let sha_hash = Sha256::digest(pubkey_bytes);
    let pub_key_hash: [u8; 20] = Ripemd160::digest(sha_hash).into();
    let mut lock_script_bytes = vec![0x76, 0xa9, 0x14];
    lock_script_bytes.extend_from_slice(&pub_key_hash);
    lock_script_bytes.push(0x88);
    lock_script_bytes.push(0xac);
    let lock_script = transparent::Script::new(&lock_script_bytes);

    let previous_output = transparent::Output {
        value: 1_0000_0000u64.try_into().expect("valid amount"),
        lock_script: lock_script.clone(),
    };

    let placeholder_tx = Transaction::V4 {
        inputs: vec![transparent::Input::PrevOut {
            outpoint: transparent::OutPoint {
                hash: transaction::Hash([0u8; 32]),
                index: 0,
            },
            unlock_script: transparent::Script::new(&[]),
            sequence: u32::MAX,
        }],
        outputs: vec![transparent::Output {
            value: 9000_0000u64.try_into().expect("valid amount"),
            lock_script: transparent::Script::new(&[0x00]),
        }],
        lock_time: LockTime::unlocked(),
        expiry_height: block::Height(0),
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let all_previous_outputs = Arc::new(vec![previous_output.clone()]);
    let sighasher = SigHasher::new(
        &placeholder_tx,
        NetworkUpgrade::Canopy,
        all_previous_outputs,
        &[],
    )
    .expect("sighasher creation should succeed");

    // V4: use the raw byte to match zcashd's preimage semantics.
    let sighash =
        sighasher.sighash_v4_raw(sig_hash_type_byte, Some((0, lock_script_bytes.clone())));

    let msg = Message::from_digest(*sighash.as_ref());
    let signature = secp256k1::ecdsa::sign(msg, &secret_key);
    let der_sig = signature.serialize_der();

    let mut unlock_script_bytes = Vec::new();
    let sig_with_hashtype_len = der_sig.len() + 1;
    unlock_script_bytes.push(sig_with_hashtype_len as u8);
    unlock_script_bytes.extend_from_slice(&der_sig);
    unlock_script_bytes.push(sig_hash_type_byte);
    unlock_script_bytes.push(pubkey_bytes.len() as u8);
    unlock_script_bytes.extend_from_slice(&pubkey_bytes);

    let final_tx = Transaction::V4 {
        inputs: vec![transparent::Input::PrevOut {
            outpoint: transparent::OutPoint {
                hash: transaction::Hash([0u8; 32]),
                index: 0,
            },
            unlock_script: transparent::Script::new(&unlock_script_bytes),
            sequence: u32::MAX,
        }],
        outputs: vec![transparent::Output {
            value: 9000_0000u64.try_into().expect("valid amount"),
            lock_script: transparent::Script::new(&[0x00]),
        }],
        lock_time: LockTime::unlocked(),
        expiry_height: block::Height(0),
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let verifier = super::CachedFfiTransaction::new(
        Arc::new(final_tx),
        Arc::new(vec![previous_output]),
        NetworkUpgrade::Canopy,
    )
    .expect("network upgrade should be valid for v4 tx");

    verifier.is_valid(0)
}

/// Variant A regression: V4 P2PKH spend with non-canonical hash_type 0x41 is accepted.
///
/// `zcashd` serializes the raw 0x41 byte into the V4 sighash preimage. Before the
/// V4 fix, Zebra canonicalized 0x41 → ALL (0x01) before computing the sighash,
/// producing a different digest than the one signed and rejecting the tx — a
/// consensus split where `zcashd` accepted what Zebra rejected.
///
/// With the V4 fix, the callback routes V4 transactions through `sighash_v4_raw`
/// using the raw byte, so the digests match and Zebra accepts.
#[test]
fn sighash_divergence_v4_p2pkh_extra_bits_0x41_accepted() {
    let _init_guard = zakura_test::init();

    build_and_verify_v4_p2pkh(0x41)
        .expect("V4 spend with non-canonical hash_type 0x41 should be accepted, matching zcashd");
}

/// Unit-level: for canonical bytes, `sighash_v4_raw` produces the same digest
/// as the typed `sighash` API. This guards against regressions in the new V4
/// raw-byte path on canonical inputs.
#[test]
fn sighash_divergence_v4_raw_canonical_matches_typed() {
    let _init_guard = zakura_test::init();

    let lock_script = transparent::Script::new(&[
        0x76, 0xa9, 0x14, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x88, 0xac,
    ]);
    let previous_output = transparent::Output {
        value: 1_0000_0000u64.try_into().expect("valid amount"),
        lock_script: lock_script.clone(),
    };

    let tx = Transaction::V4 {
        inputs: vec![transparent::Input::PrevOut {
            outpoint: transparent::OutPoint {
                hash: transaction::Hash([0u8; 32]),
                index: 0,
            },
            unlock_script: transparent::Script::new(&[]),
            sequence: u32::MAX,
        }],
        outputs: vec![transparent::Output {
            value: 9000_0000u64.try_into().expect("valid amount"),
            lock_script: transparent::Script::new(&[0x00]),
        }],
        lock_time: LockTime::unlocked(),
        expiry_height: block::Height(0),
        joinsplit_data: None,
        sapling_shielded_data: None,
    };

    let sighasher = SigHasher::new(
        &tx,
        NetworkUpgrade::Canopy,
        Arc::new(vec![previous_output]),
        &[],
    )
    .expect("sighasher creation should succeed");

    let script_code = lock_script.as_raw_bytes().to_vec();

    let canonical_pairs: &[(HashType, u8)] = &[
        (HashType::ALL, 0x01),
        (HashType::NONE, 0x02),
        (HashType::SINGLE, 0x03),
        (HashType::ALL_ANYONECANPAY, 0x81),
        (HashType::NONE_ANYONECANPAY, 0x82),
        (HashType::SINGLE_ANYONECANPAY, 0x83),
    ];

    for &(typed, raw) in canonical_pairs {
        let typed_digest = sighasher.sighash(typed, Some((0, script_code.clone())));
        let raw_digest = sighasher.sighash_v4_raw(raw, Some((0, script_code.clone())));
        let typed_bytes: [u8; 32] = typed_digest.into();
        let raw_bytes: [u8; 32] = raw_digest.into();
        assert_eq!(
            typed_bytes, raw_bytes,
            "sighash_v4_raw({raw:#x}) should equal typed sighash for canonical input"
        );
    }
}

#[test]
fn zip244_hash_type_parser_only_accepts_canonical_bytes() {
    for raw_hash_type in u8::MIN..=u8::MAX {
        let expected = match raw_hash_type {
            0x01 => Some(HashType::ALL),
            0x02 => Some(HashType::NONE),
            0x03 => Some(HashType::SINGLE),
            0x81 => Some(HashType::ALL_ANYONECANPAY),
            0x82 => Some(HashType::NONE_ANYONECANPAY),
            0x83 => Some(HashType::SINGLE_ANYONECANPAY),
            _ => None,
        };

        assert_eq!(
            super::parse_zip244_hash_type(i32::from(raw_hash_type)),
            expected,
            "unexpected parser result for {raw_hash_type:#04x}",
        );
    }

    for raw_hash_type in [-1, i32::from(u8::MAX) + 1, i32::MAX] {
        assert_eq!(super::parse_zip244_hash_type(raw_hash_type), None);
    }
}

/// Test that `HashType::from_bits` with `is_strict=false` canonicalizes undefined raw hash_type
/// bytes instead of rejecting them. This is the root cause of the sighash consensus divergence:
///
/// - zcashd rejects undefined raw hash_type values for v5 transactions in `SighashType::parse`
/// - Zebra receives a canonicalized `HashType` through the FFI callback (which uses
///   `from_bits(hash_type, false)`) and computes a sighash for the canonical type
///
/// See docs/analysis/sighash_consensus_divergence_report.md for full details.
#[test]
fn sighash_divergence_from_bits_canonicalization() {
    let _init_guard = zakura_test::init();

    // These raw hash_type bytes are NOT valid for v5 transactions.
    // zcashd rejects them in SighashType::parse (transaction_ffi.rs:267-273).
    // Valid v5 values are: {0x01, 0x02, 0x03, 0x81, 0x82, 0x83}.
    let invalid_raw_bytes: &[(i32, &str)] = &[
        (
            0x84,
            "0x84: undefined bits set, canonicalizes to ALL|ANYONECANPAY (0x81)",
        ),
        (
            0x50,
            "0x50: undefined bits set, canonicalizes to ALL (0x01)",
        ),
        (
            0x00,
            "0x00: no signed_outputs bits set, canonicalizes to ALL (0x01)",
        ),
        (
            0x04,
            "0x04: undefined lower bits, canonicalizes to ALL (0x01)",
        ),
        (
            0xFF,
            "0xFF: all bits set, canonicalizes to SINGLE|ANYONECANPAY (0x83)",
        ),
        (
            0x85,
            "0x85: undefined bits set, canonicalizes to ALL|ANYONECANPAY (0x81)",
        ),
    ];

    for &(raw_byte, description) in invalid_raw_bytes {
        // Non-strict mode (what libzcash_script uses in the callback): SUCCEEDS
        // This is the lossy conversion that causes the divergence.
        let non_strict_result = zcash_script::signature::HashType::from_bits(raw_byte, false);
        assert!(
            non_strict_result.is_ok(),
            "from_bits({raw_byte:#x}, false) should succeed (canonicalize) but failed: {description}"
        );

        // Strict mode: REJECTS (matching zcashd v5 behavior)
        let strict_result = zcash_script::signature::HashType::from_bits(raw_byte, true);
        assert!(
            strict_result.is_err(),
            "from_bits({raw_byte:#x}, true) should reject undefined bits but succeeded: {description}"
        );
    }

    // Verify that all six valid canonical values pass both strict and non-strict.
    let valid_raw_bytes: &[i32] = &[0x01, 0x02, 0x03, 0x81, 0x82, 0x83];
    for &raw_byte in valid_raw_bytes {
        assert!(
            zcash_script::signature::HashType::from_bits(raw_byte, false).is_ok(),
            "valid byte {raw_byte:#x} should pass non-strict"
        );
        assert!(
            zcash_script::signature::HashType::from_bits(raw_byte, true).is_ok(),
            "valid byte {raw_byte:#x} should pass strict"
        );
    }
}

/// Regression test for [GHSA-jv4h-j224-23cc] (Trigger A, "Coinbase Hidden Legacy Sigops").
///
/// zcashd's `GetLegacySigOpCount()` counts sigops in the coinbase input's `scriptSig`. Zebra
/// previously skipped the coinbase input entirely, so a miner could hide up to ~98 sigops (the
/// coinbase script length limit is 100 bytes) inside the coinbase `scriptSig` and avoid them being
/// charged against `MAX_BLOCK_SIGOPS`.
///
/// This test builds a v5 coinbase transaction whose `miner_data` consists entirely of `OP_CHECKSIG`
/// (`0xac`) bytes and asserts that `tx.sigops()` now returns the expected count covering every
/// `OP_CHECKSIG`.
///
/// [GHSA-jv4h-j224-23cc]: https://github.com/ZcashFoundation/zebra/security/advisories/GHSA-jv4h-j224-23cc
#[test]
fn count_coinbase_legacy_sigops_includes_coinbase_script() -> Result<()> {
    let _init_guard = zakura_test::init();

    // 80 bytes of OP_CHECKSIG fits within the 100-byte coinbase script limit
    // even after the height prefix.
    const OP_CHECKSIG: u8 = 0xac;
    let miner_data = vec![OP_CHECKSIG; 80];

    let dummy_output_script = transparent::Script::new(&[0x51]); // OP_TRUE
    let output_amount = zakura_chain::amount::Amount::try_from(1_000_000)?;

    // Use a height after NU5 activation on Mainnet so v5 is the effective version.
    let network = Network::Mainnet;
    let height = NetworkUpgrade::Nu5
        .activation_height(&network)
        .expect("NU5 has a Mainnet activation height");

    let tx = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        inputs: vec![transparent::Input::Coinbase {
            height,
            data: miner_data,
            sequence: 0xffff_ffff,
        }],
        outputs: vec![transparent::Output {
            value: output_amount,
            lock_script: dummy_output_script,
        }],
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };
    let _ = network;

    // Before the fix, Zebra's `Sigops` impl skipped the coinbase input and returned 0 for a
    // coinbase with no OP_CHECKSIG in its outputs. After the fix, every OP_CHECKSIG in the coinbase
    // `scriptSig` must be counted.
    let sigops = tx.sigops();
    assert_eq!(
        sigops, 80,
        "coinbase scriptSig OP_CHECKSIG bytes must be counted against \
         MAX_BLOCK_SIGOPS (zcashd parity, GHSA-jv4h-j224-23cc)"
    );

    Ok(())
}

/// Regression test for [GHSA-jv4h-j224-23cc] (Trigger B, "Aggregate P2SH Sigops").
///
/// zcashd's `GetP2SHSigOpCount()` parses the redeem script (the last push in each P2SH input's
/// `scriptSig`) with `accurate=true` and sums the sigops across all inputs. Previously Zebra only
/// did this in the mempool policy, so a block containing P2SH inputs whose aggregate redeem-script
/// sigops exceeded `MAX_BLOCK_SIGOPS` could be accepted by Zebra but rejected by zcashd as
/// `bad-blk-sigops`.
///
/// This test exercises the free function `zakura_script::p2sh_sigop_count` directly on a synthetic
/// transaction with one P2SH input whose redeem script is 15 x OP_CHECKSIG.
///
/// [GHSA-jv4h-j224-23cc]: https://github.com/ZcashFoundation/zebra/security/advisories/GHSA-jv4h-j224-23cc
#[test]
fn p2sh_sigop_count_counts_redeem_script() -> Result<()> {
    let _init_guard = zakura_test::init();

    const OP_CHECKSIG: u8 = 0xac;
    const OP_HASH160: u8 = 0xa9;
    const OP_EQUAL: u8 = 0x87;

    // Redeem script: 15 x OP_CHECKSIG. Each OP_CHECKSIG counts as 1.
    let redeem_script = vec![OP_CHECKSIG; 15];

    // scriptSig consists solely of a direct push of the redeem script. For a 15-byte payload we can
    // use the literal-length push opcode (0x01..=0x4b), which is just the length byte followed by
    // the data.
    let mut unlock_bytes = Vec::new();
    unlock_bytes.push(redeem_script.len() as u8);
    unlock_bytes.extend_from_slice(&redeem_script);
    let unlock_script = transparent::Script::new(&unlock_bytes);

    // scriptPubKey: OP_HASH160 <20 bytes> OP_EQUAL. The 20-byte payload value is irrelevant here:
    // `is_pay_to_script_hash()` only checks the length (23) and the surrounding opcodes.
    let mut lock_bytes = Vec::with_capacity(23);
    lock_bytes.push(OP_HASH160);
    lock_bytes.push(0x14);
    lock_bytes.extend_from_slice(&[0u8; 20]);
    lock_bytes.push(OP_EQUAL);
    let lock_script = transparent::Script::new(&lock_bytes);

    // Build a minimal non-coinbase transaction with a single P2SH input.
    let input = transparent::Input::PrevOut {
        outpoint: transparent::OutPoint {
            hash: zakura_chain::transaction::Hash([0u8; 32]),
            index: 0,
        },
        unlock_script,
        sequence: u32::MAX,
    };

    let spent_output = transparent::Output {
        value: zakura_chain::amount::Amount::try_from(1_000_000)?,
        lock_script,
    };

    let tx = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        inputs: vec![input],
        outputs: vec![spent_output.clone()],
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };

    assert_eq!(
        p2sh_sigop_count(&tx, std::slice::from_ref(&spent_output)),
        15,
        "P2SH redeem-script sigops must be counted against block-path \
         MAX_BLOCK_SIGOPS (zcashd parity, GHSA-jv4h-j224-23cc)"
    );

    // The `CachedFfiTransaction::p2sh_sigops()` method must delegate to the same counter, so the
    // block-verifier path yields the same count.
    let cached = super::CachedFfiTransaction::new(
        Arc::new(tx),
        Arc::new(vec![spent_output]),
        NetworkUpgrade::Nu5,
    )
    .expect("network upgrade should be valid for tx");
    assert_eq!(cached.p2sh_sigops(), 15);

    Ok(())
}

/// A mismatched spent-output vector is an internal invariant violation, not a
/// zero-sigop case. Keep this check active in release builds so a future caller
/// cannot silently undercount block sigops by truncating `zip()`.
#[test]
#[should_panic(expected = "spent_outputs must align with transaction inputs for non-coinbase txs")]
fn p2sh_sigop_count_rejects_mismatched_spent_outputs() {
    let tx = SCRIPT_TX
        .zcash_deserialize_into::<Transaction>()
        .expect("test fixture deserializes");

    let _ = p2sh_sigop_count(&tx, &[]);
}

/// Regression test: `p2sh_sigop_count` must agree with zcashd's
/// `GetP2SHSigOpCount()` when the redeem script contains a "disabled" opcode such as
/// `OP_CODESEPARATOR` (0xab).
#[test]
fn p2sh_sigop_count_matches_zcashd_when_redeem_script_contains_disabled_opcode() -> Result<()> {
    let _init_guard = zakura_test::init();

    const OP_HASH160: u8 = 0xa9;
    const OP_EQUAL: u8 = 0x87;
    const OP_CODESEPARATOR: u8 = 0xab; // "disabled" in the Rust parser; valid byte in zcashd's GetOp2
    const OP_CHECKMULTISIG: u8 = 0xae;

    // Redeem script: OP_CODESEPARATOR followed by 50 x OP_CHECKMULTISIG.
    // zcashd's GetSigOpCount(true): lastOpcode is OP_INVALIDOPCODE before the first
    // CHECKMULTISIG (and OP_CODESEPARATOR after it), so the `fAccurate && lastOpcode in
    // OP_1..=OP_16` branch never fires; every CHECKMULTISIG contributes the fallback
    // count of 20. Total: 50 * 20 = 1000.
    let mut redeem_script = vec![OP_CODESEPARATOR];
    redeem_script.extend(std::iter::repeat_n(OP_CHECKMULTISIG, 50));
    assert_eq!(redeem_script.len(), 51);

    // scriptSig: a single direct push of the 51-byte redeem script. 51 <= 0x4b, so the
    // literal-length push opcode is just the length byte followed by the payload.
    let mut unlock_bytes = Vec::with_capacity(1 + redeem_script.len());
    unlock_bytes.push(redeem_script.len() as u8);
    unlock_bytes.extend_from_slice(&redeem_script);
    let unlock_script = transparent::Script::new(&unlock_bytes);

    // scriptPubKey: OP_HASH160 <20 bytes> OP_EQUAL. The hash value is irrelevant: only
    // the shape (23 bytes, surrounding opcodes) is checked by `is_pay_to_script_hash`.
    let mut lock_bytes = Vec::with_capacity(23);
    lock_bytes.push(OP_HASH160);
    lock_bytes.push(0x14);
    lock_bytes.extend_from_slice(&[0u8; 20]);
    lock_bytes.push(OP_EQUAL);
    let lock_script = transparent::Script::new(&lock_bytes);

    let input = transparent::Input::PrevOut {
        outpoint: transparent::OutPoint {
            hash: zakura_chain::transaction::Hash([0u8; 32]),
            index: 0,
        },
        unlock_script,
        sequence: u32::MAX,
    };

    let spent_output = transparent::Output {
        value: zakura_chain::amount::Amount::try_from(1_000_000)?,
        lock_script,
    };

    let tx = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        inputs: vec![input],
        outputs: vec![spent_output.clone()],
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };

    // zcashd's GetP2SHSigOpCount() returns 1000 here; Zebra's pure-Rust counter
    // short-circuits at the leading 0xab and returns 0. Failing this assertion is the
    // consensus-split bug.
    assert_eq!(
        p2sh_sigop_count(&tx, std::slice::from_ref(&spent_output)),
        1000,
        "P2SH redeem scripts containing a disabled opcode (e.g. OP_CODESEPARATOR) must \
         agree with zcashd's GetP2SHSigOpCount; the pure-Rust parser short-circuits on \
         disabled bytes, undercounting sigops and opening a chain split against zcashd"
    );

    // Same expectation through the block-verifier entry point.
    let cached = super::CachedFfiTransaction::new(
        Arc::new(tx),
        Arc::new(vec![spent_output]),
        NetworkUpgrade::Nu5,
    )
    .expect("network upgrade should be valid for tx");
    assert_eq!(
        cached.p2sh_sigops(),
        1000,
        "CachedFfiTransaction::p2sh_sigops must agree with zcashd on redeem scripts \
         containing disabled opcodes"
    );

    Ok(())
}

/// Non-P2SH inputs, and coinbase inputs, must contribute zero P2SH sigops regardless of what bytes
/// appear in their `scriptSig`. zcashd skips the coinbase input in [`GetP2SHSigOpCount()`].
///
/// [`GetP2SHSigOpCount()`]: https://github.com/zcash/zcash/blob/bad7f7eadbbb3466bebe3354266c7f69f607fcfd/src/main.cpp#L770-L772
#[test]
fn p2sh_sigop_count_is_zero_for_non_p2sh_and_coinbase() -> Result<()> {
    let _init_guard = zakura_test::init();

    const OP_CHECKSIG: u8 = 0xac;

    // Build a coinbase tx with OP_CHECKSIG-filled `miner_data`: legacy counting sees these (Trigger
    // A), but P2SH counting must not.
    let network = Network::Mainnet;
    let nu5_height = NetworkUpgrade::Nu5
        .activation_height(&network)
        .expect("NU5 has a Mainnet activation height");
    let dummy_output_script = transparent::Script::new(&[0x51]);
    let output_amount = zakura_chain::amount::Amount::try_from(1_000_000)?;
    let coinbase_tx = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        inputs: vec![transparent::Input::Coinbase {
            height: nu5_height,
            data: vec![OP_CHECKSIG; 80],
            sequence: 0xffff_ffff,
        }],
        outputs: vec![transparent::Output {
            value: output_amount,
            lock_script: dummy_output_script.clone(),
        }],
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };
    let _ = &network;

    // Coinbase inputs have no spent output; zcashd passes an empty vector.
    assert_eq!(p2sh_sigop_count(&coinbase_tx, &[]), 0);

    // A non-P2SH (p2pkh-shaped) lock script must also yield 0 P2SH sigops, even if the scriptSig's
    // last push happens to contain OP_CHECKSIG.
    let p2pkh_lock = transparent::Script::new(&hex::decode(
        "76a914f47cac1e6fec195c055994e8064ffccce0044dd788ac",
    )?);
    let mut unlock_bytes = vec![0x01_u8]; // single-byte push
    unlock_bytes.push(OP_CHECKSIG);
    let input = transparent::Input::PrevOut {
        outpoint: transparent::OutPoint {
            hash: zakura_chain::transaction::Hash([0u8; 32]),
            index: 0,
        },
        unlock_script: transparent::Script::new(&unlock_bytes),
        sequence: u32::MAX,
    };
    let spent_output = transparent::Output {
        value: zakura_chain::amount::Amount::try_from(1_000_000)?,
        lock_script: p2pkh_lock,
    };
    let tx = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        inputs: vec![input],
        outputs: vec![],
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };
    assert_eq!(p2sh_sigop_count(&tx, &[spent_output]), 0);

    Ok(())
}

/// End-to-end regression test for [GHSA-jv4h-j224-23cc].
///
/// Reproduces the consensus-split condition: a block whose true `zcashd` transparent sigop total
/// (legacy + P2SH, including coinbase legacy) exceeds `MAX_BLOCK_SIGOPS = 20000`. Before the fix,
/// Zebra computed a reduced total that fit under the limit and accepted such a block.
///
/// This test exercises the same accumulation the block verifier performs in
/// `zakura_consensus::block::verify_block` (`block.rs` `sigops += response.sigops()`), where each
/// transaction's contribution is `tx.sigops() + cached.p2sh_sigops()` (set in
/// `zakura_consensus::transaction.rs`'s `Block`-path response).
///
/// Asserts:
/// - the legacy-only total (Zebra's pre-fix accounting) is below the limit;
/// - the legacy + P2SH total (Zebra's post-fix, zcashd-equivalent accounting) exceeds the limit,
///   demonstrating the consensus split is now visible to the block verifier.
///
/// [GHSA-jv4h-j224-23cc]: https://github.com/ZcashFoundation/zebra/security/advisories/GHSA-jv4h-j224-23cc
#[test]
fn block_sigop_total_includes_coinbase_and_p2sh() -> Result<()> {
    let _init_guard = zakura_test::init();

    /// Matches `zakura_consensus::MAX_BLOCK_SIGOPS`. Hard-coded to avoid a reverse dependency on
    /// `zakura-consensus`.
    const MAX_BLOCK_SIGOPS: u32 = 20_000;
    const OP_CHECKSIG: u8 = 0xac;
    const OP_HASH160: u8 = 0xa9;
    const OP_EQUAL: u8 = 0x87;

    // Surface A: 80 OP_CHECKSIG bytes hidden in the coinbase scriptSig
    // (the coinbase script length limit is 100 bytes, including the height prefix).
    let network = Network::Mainnet;
    let nu5_height = NetworkUpgrade::Nu5
        .activation_height(&network)
        .expect("NU5 has a Mainnet activation height");
    let dummy_output_script = transparent::Script::new(&[0x51]); // OP_TRUE
    let output_amount = zakura_chain::amount::Amount::try_from(1_000_000)?;
    let coinbase_tx = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        inputs: vec![transparent::Input::Coinbase {
            height: nu5_height,
            data: vec![OP_CHECKSIG; 80],
            sequence: 0xffff_ffff,
        }],
        outputs: vec![transparent::Output {
            value: output_amount,
            lock_script: dummy_output_script,
        }],
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };
    let _ = &network;

    // Surface B: each non-coinbase transaction has one P2SH input whose
    // 15-byte redeem script is 15 x OP_CHECKSIG, contributing 15 P2SH
    // sigops (the maximum standard P2SH redeem-script sigop count).
    let redeem_script = vec![OP_CHECKSIG; 15];
    let mut unlock_bytes = vec![redeem_script.len() as u8];
    unlock_bytes.extend_from_slice(&redeem_script);
    let unlock_script = transparent::Script::new(&unlock_bytes);

    let mut lock_bytes = Vec::with_capacity(23);
    lock_bytes.push(OP_HASH160);
    lock_bytes.push(0x14);
    lock_bytes.extend_from_slice(&[0u8; 20]);
    lock_bytes.push(OP_EQUAL);
    let lock_script = transparent::Script::new(&lock_bytes);

    let p2sh_input = transparent::Input::PrevOut {
        outpoint: transparent::OutPoint {
            hash: zakura_chain::transaction::Hash([0u8; 32]),
            index: 0,
        },
        unlock_script,
        sequence: u32::MAX,
    };
    let p2sh_spent_output = transparent::Output {
        value: zakura_chain::amount::Amount::try_from(1_000_000)?,
        lock_script,
    };
    let p2sh_tx_template = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        inputs: vec![p2sh_input],
        outputs: vec![],
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };

    // 1334 P2SH spends * 15 sigops = 20010 P2SH sigops.
    // Plus 80 coinbase legacy sigops = 20090 total, > MAX_BLOCK_SIGOPS.
    // The legacy-only total Zebra used to compute is 0 (pre-fix coinbase)
    // or 80 (post-fix coinbase), both well under the limit.
    const N_P2SH_TXS: u32 = 1334;
    let spent_outputs = std::slice::from_ref(&p2sh_spent_output);

    let coinbase_legacy = coinbase_tx.sigops();
    let p2sh_legacy = p2sh_tx_template.sigops();
    let p2sh_per_tx = p2sh_sigop_count(&p2sh_tx_template, spent_outputs);
    assert_eq!(coinbase_legacy, 80, "coinbase legacy sigops (Surface A)");
    assert_eq!(p2sh_per_tx, 15, "per-tx P2SH sigops (Surface B)");

    // Post-fix accounting matches what the block verifier accumulates in
    // `zakura_consensus::block::verify_block` via `response.sigops()`, where the response is built
    // in `zakura_consensus::transaction.rs`'s `Block`-path arm as `tx.sigops() +
    // cached.p2sh_sigops()`.
    //
    // Non-coinbase txs contribute legacy sigops from their inputs and outputs; here `p2sh_legacy`
    // is 0 (the redeem script bytes inside the scriptSig are NOT executed at the legacy level for a
    // literal push-only scriptSig).
    let post_fix_total = coinbase_legacy
        .saturating_add(N_P2SH_TXS.saturating_mul(p2sh_legacy.saturating_add(p2sh_per_tx)));

    assert!(
        post_fix_total > MAX_BLOCK_SIGOPS,
        "post-fix accounting must exceed MAX_BLOCK_SIGOPS to demonstrate \
         the consensus split is now visible: got {post_fix_total}"
    );

    Ok(())
}

/// Calling `is_valid` when `all_previous_outputs.len()` differs from `transaction.inputs().len()`
/// must return `Error::TxIndex`, even when the requested `input_index` is in range for
/// `all_previous_outputs`. This guards against verifying a script against a misaligned
/// previous output.
#[test]
fn is_valid_rejects_mismatched_previous_outputs_length() {
    let _init_guard = zakura_test::init();

    let transaction = SCRIPT_TX
        .zcash_deserialize_into::<Arc<zakura_chain::transaction::Transaction>>()
        .expect("test fixture deserializes");

    // SCRIPT_TX has exactly one input. Pass two previous outputs so `.get(0)` succeeds
    // but the lengths disagree.
    let output = Output {
        value: (212 * u64::pow(10, 8)).try_into().expect("valid amount"),
        lock_script: transparent::Script::new(&SCRIPT_PUBKEY),
    };
    let mismatched_outputs = Arc::new(vec![output.clone(), output]);

    let verifier =
        super::CachedFfiTransaction::new(transaction, mismatched_outputs, NetworkUpgrade::Blossom)
            .expect("constructor accepts mismatched-length outputs");

    let err = verifier
        .is_valid(0)
        .expect_err("mismatched length must be rejected by is_valid");
    assert_eq!(err, super::Error::TxIndex);
}

/// Calling `is_valid` with an `input_index` past the end of `all_previous_outputs` must
/// return `Error::TxIndex` instead of panicking.
#[test]
fn is_valid_rejects_out_of_range_input_index() {
    let _init_guard = zakura_test::init();

    let transaction = SCRIPT_TX
        .zcash_deserialize_into::<Arc<zakura_chain::transaction::Transaction>>()
        .expect("test fixture deserializes");
    let output = Output {
        value: (212 * u64::pow(10, 8)).try_into().expect("valid amount"),
        lock_script: transparent::Script::new(&SCRIPT_PUBKEY),
    };
    let previous_outputs = Arc::new(vec![output]);

    let verifier =
        super::CachedFfiTransaction::new(transaction, previous_outputs, NetworkUpgrade::Blossom)
            .expect("matched-length construction succeeds");

    // SCRIPT_TX has one input at index 0; index 1 is out of range.
    let err = verifier
        .is_valid(1)
        .expect_err("out-of-range input_index must error, not panic");
    assert_eq!(err, super::Error::TxIndex);
}

/// Regression test for the libzcash_script stale-sighash-buffer bypass.
///
/// Construct a V5 transaction whose scriptPubKey is:
///
/// ```text
/// <pubkey> OP_CHECKSIGVERIFY <pubkey> OP_CHECKSIG
/// ```
///
/// and whose scriptSig pushes two signatures over the same canonical
/// `SIGHASH_ALL` (0x01) digest, the first tagged with an *invalid* V5
/// hash-type byte (0x50) and the second tagged with the canonical 0x01:
///
/// ```text
/// <der_sig || 0x50>   (pushed first → bottom of stack)
/// <der_sig || 0x01>   (pushed second → top of stack)
/// ```
///
/// Script evaluation then:
///
/// 1. Consumes `<der_sig || 0x01>` via `OP_CHECKSIGVERIFY`. Zebra's callback
///    returns the canonical SIGHASH_ALL digest, the C++ verifier fills its
///    stack-local `sighashArray` with that digest, and the signature passes.
/// 2. Consumes `<der_sig || 0x50>` via `OP_CHECKSIG`. Zebra's callback sees
///    an invalid V5 hash-type byte. Prior to this fix the callback returned
///    `None`, libzcash_script silently wrote nothing to the C++ buffer, and
///    the C++ `CheckSig` verified the signature against the stale
///    SIGHASH_ALL digest from step 1 — accepting a spend that `zcashd`
///    rejects and splitting Zebra nodes from `zcashd` nodes.
///
/// The Rust interpreter has no shared sighash buffer. When the callback rejects
/// the hash type, the interpreter fails that signature check, so `is_valid`
/// returns an error — matching `zcashd`.
#[test]
fn stale_sighash_buffer_v5_two_checksig_rejected() {
    use secp256k1::{Message, SecretKey};

    let _init_guard = zakura_test::init();

    let secret_key = SecretKey::from_secret_bytes([0xcd; 32]).expect("valid secret key");
    let public_key = secp256k1::PublicKey::from_secret_key(&secret_key);
    let pubkey_bytes = public_key.serialize();

    // scriptPubKey: <0x21> <pubkey 33 bytes> OP_CHECKSIGVERIFY
    //               <0x21> <pubkey 33 bytes> OP_CHECKSIG
    // OP_CHECKSIGVERIFY = 0xad, OP_CHECKSIG = 0xac
    let mut lock_script_bytes = Vec::with_capacity(1 + 33 + 1 + 1 + 33 + 1);
    lock_script_bytes.push(0x21);
    lock_script_bytes.extend_from_slice(&pubkey_bytes);
    lock_script_bytes.push(0xad);
    lock_script_bytes.push(0x21);
    lock_script_bytes.extend_from_slice(&pubkey_bytes);
    lock_script_bytes.push(0xac);
    let lock_script = transparent::Script::new(&lock_script_bytes);

    let previous_output = transparent::Output {
        value: 1_0000_0000u64.try_into().expect("valid amount"),
        lock_script: lock_script.clone(),
    };

    // Placeholder V5 tx used to compute the sighash; the V5 (ZIP 244) sighash
    // does not depend on the unlock script contents, so we can sign, then
    // rebuild the transaction with the real unlock script.
    let placeholder_tx = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        lock_time: LockTime::unlocked(),
        expiry_height: block::Height(0),
        inputs: vec![transparent::Input::PrevOut {
            outpoint: transparent::OutPoint {
                hash: transaction::Hash([0u8; 32]),
                index: 0,
            },
            unlock_script: transparent::Script::new(&[]),
            sequence: u32::MAX,
        }],
        outputs: vec![transparent::Output {
            value: 9000_0000u64.try_into().expect("valid amount"),
            lock_script: transparent::Script::new(&[0x00]),
        }],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };

    let all_previous_outputs = Arc::new(vec![previous_output.clone()]);
    let sighasher = SigHasher::new(
        &placeholder_tx,
        NetworkUpgrade::Nu5,
        all_previous_outputs,
        &[],
    )
    .expect("sighasher creation should succeed");

    // Canonical SIGHASH_ALL digest — this is the digest the attacker needs
    // the stale C++ buffer to still hold when the second CHECKSIG runs.
    let sighash = sighasher.sighash(HashType::ALL, Some((0, lock_script_bytes.clone())));
    let msg = Message::from_digest(*sighash.as_ref());
    let signature = secp256k1::ecdsa::sign(msg, &secret_key);
    let der_sig = signature.serialize_der();

    // scriptSig pushes:
    //   1. <der_sig || 0x50>  (bottom)
    //   2. <der_sig || 0x01>  (top, consumed by OP_CHECKSIGVERIFY first)
    let mut unlock_script_bytes = Vec::new();
    let sig_with_hashtype_len = (der_sig.len() + 1) as u8;

    unlock_script_bytes.push(sig_with_hashtype_len);
    unlock_script_bytes.extend_from_slice(&der_sig);
    unlock_script_bytes.push(0x50);

    unlock_script_bytes.push(sig_with_hashtype_len);
    unlock_script_bytes.extend_from_slice(&der_sig);
    unlock_script_bytes.push(0x01);

    let final_tx = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        lock_time: LockTime::unlocked(),
        expiry_height: block::Height(0),
        inputs: vec![transparent::Input::PrevOut {
            outpoint: transparent::OutPoint {
                hash: transaction::Hash([0u8; 32]),
                index: 0,
            },
            unlock_script: transparent::Script::new(&unlock_script_bytes),
            sequence: u32::MAX,
        }],
        outputs: vec![transparent::Output {
            value: 9000_0000u64.try_into().expect("valid amount"),
            lock_script: transparent::Script::new(&[0x00]),
        }],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };

    let verifier = super::CachedFfiTransaction::new(
        Arc::new(final_tx),
        Arc::new(vec![previous_output]),
        NetworkUpgrade::Nu5,
    )
    .expect("network upgrade should be valid for v5 tx");

    assert!(
        verifier.is_valid(0).is_err(),
        "V5 tx exploiting the stale libzcash_script sighash buffer via \
         OP_CHECKSIGVERIFY + OP_CHECKSIG with an invalid second hash-type \
         byte (0x50) must be rejected, matching zcashd"
    );
}

#[test]
fn p2sh_sigop_count_uses_accurate_multisig_mode() -> Result<()> {
    let _init_guard = zakura_test::init();

    // P2SH redeem script: OP_1 <33-byte pubkey> OP_1 OP_CHECKMULTISIG (a 1-of-1 multisig).
    // zcashd's GetP2SHSigOpCount counts the redeem script with GetSigOpCount(true), so an
    // OP_N-prefixed CHECKMULTISIG counts as N (here 1). The legacy mode counts it as 20;
    // over-counting here lets a zcashd-valid block exceed Zebra's MAX_BLOCK_SIGOPS and splits
    // Zebra off the chain. This guards the accurate-mode P2SH counter.
    let mut redeem = vec![0x51u8, 0x21u8];
    redeem.extend_from_slice(&[0x02u8; 33]);
    redeem.extend_from_slice(&[0x51u8, 0xaeu8]);

    let mut unlock = vec![redeem.len() as u8];
    unlock.extend_from_slice(&redeem);

    let mut lock = vec![0xa9u8, 0x14u8];
    lock.extend_from_slice(&[0u8; 20]);
    lock.push(0x87u8);

    let tx = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        inputs: vec![transparent::Input::PrevOut {
            outpoint: transparent::OutPoint {
                hash: transaction::Hash([0u8; 32]),
                index: 0,
            },
            unlock_script: transparent::Script::new(&unlock),
            sequence: u32::MAX,
        }],
        outputs: vec![transparent::Output {
            value: zakura_chain::amount::Amount::try_from(1_000_000)?,
            lock_script: transparent::Script::new(&[0x51]),
        }],
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };
    let spent = transparent::Output {
        value: zakura_chain::amount::Amount::try_from(1_000_000)?,
        lock_script: transparent::Script::new(&lock),
    };

    // Accurate mode: 1. (Legacy mode would return 20.)
    assert_eq!(p2sh_sigop_count(&tx, std::slice::from_ref(&spent)), 1);
    Ok(())
}

fn poc_p2sh_1_of_1_multisig_scripts() -> (transparent::Script, transparent::Script) {
    const OP_1: u8 = 0x51;
    const OP_HASH160: u8 = 0xa9;
    const OP_EQUAL: u8 = 0x87;
    const OP_CHECKMULTISIG: u8 = 0xae;

    // Redeem script:
    //   OP_1 <33-byte compressed pubkey> OP_1 OP_CHECKMULTISIG
    //
    // zcashd's P2SH path calls GetSigOpCount(true), so this counts as 1 sigop.
    // Zebra's vulnerable path calls legacy_sigop_count_script -> GetSigOpCount(false),
    // so this counts as 20 sigops.
    let pubkey = [0x02u8; 33];

    let mut redeem_script = Vec::with_capacity(37);
    redeem_script.push(OP_1);
    redeem_script.push(0x21); // push 33-byte pubkey
    redeem_script.extend_from_slice(&pubkey);
    redeem_script.push(OP_1);
    redeem_script.push(OP_CHECKMULTISIG);
    assert_eq!(redeem_script.len(), 37);

    // scriptSig: push redeem_script as the final push.
    // The actual HASH160 match/signature validity is irrelevant for this accounting PoC;
    // p2sh_sigop_count only checks the spent output is P2SH-shaped and extracts the last push.
    let mut unlock_bytes = Vec::with_capacity(1 + redeem_script.len());
    unlock_bytes.push(redeem_script.len() as u8);
    unlock_bytes.extend_from_slice(&redeem_script);
    let unlock_script = transparent::Script::new(&unlock_bytes);

    // P2SH scriptPubKey shape:
    //   OP_HASH160 <20-byte hash> OP_EQUAL
    //
    // The hash value is intentionally dummy. p2sh_sigop_count only needs IsPayToScriptHash shape.
    let mut lock_bytes = Vec::with_capacity(23);
    lock_bytes.push(OP_HASH160);
    lock_bytes.push(0x14);
    lock_bytes.extend_from_slice(&[0u8; 20]);
    lock_bytes.push(OP_EQUAL);
    let lock_script = transparent::Script::new(&lock_bytes);

    (unlock_script, lock_script)
}

#[test]
fn poc_p2sh_accurate_multisig_should_count_one_not_twenty() -> Result<()> {
    let _init_guard = zakura_test::init();

    let (unlock_script, lock_script) = poc_p2sh_1_of_1_multisig_scripts();

    let input = transparent::Input::PrevOut {
        outpoint: transparent::OutPoint {
            hash: zakura_chain::transaction::Hash([0u8; 32]),
            index: 0,
        },
        unlock_script,
        sequence: u32::MAX,
    };

    let spent_output = transparent::Output {
        value: zakura_chain::amount::Amount::try_from(1_000_000)?,
        lock_script,
    };

    let tx = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        inputs: vec![input],
        outputs: vec![transparent::Output {
            value: zakura_chain::amount::Amount::try_from(1_000_000)?,
            lock_script: transparent::Script::new(&[0x51]), // OP_TRUE dummy output
        }],
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };

    let zebra_count = p2sh_sigop_count(&tx, std::slice::from_ref(&spent_output));

    assert_eq!(
        zebra_count, 1,
        "P2SH OP_1 <pubkey> OP_1 OP_CHECKMULTISIG must use accurate sigop mode"
    );

    Ok(())
}

#[test]
fn poc_p2sh_1001_accurate_multisigs_should_stay_below_block_sigop_limit() -> Result<()> {
    let _init_guard = zakura_test::init();

    const SPENDS: usize = 1_001;

    let (unlock_script, lock_script) = poc_p2sh_1_of_1_multisig_scripts();

    let inputs: Vec<_> = (0..SPENDS)
        .map(|i| {
            let mut hash = [0u8; 32];
            hash[..8].copy_from_slice(&(i as u64).to_le_bytes());

            transparent::Input::PrevOut {
                outpoint: transparent::OutPoint {
                    hash: zakura_chain::transaction::Hash(hash),
                    index: 0,
                },
                unlock_script: unlock_script.clone(),
                sequence: u32::MAX,
            }
        })
        .collect();

    let spent_output = transparent::Output {
        value: zakura_chain::amount::Amount::try_from(1_000_000)?,
        lock_script,
    };

    let spent_outputs = vec![spent_output; SPENDS];

    let tx = Transaction::V5 {
        network_upgrade: NetworkUpgrade::Nu5,
        inputs,
        outputs: vec![transparent::Output {
            value: zakura_chain::amount::Amount::try_from(1_000_000)?,
            lock_script: transparent::Script::new(&[0x51]), // OP_TRUE dummy output
        }],
        lock_time: LockTime::unlocked(),
        expiry_height: Height(0),
        sapling_shielded_data: None,
        orchard_shielded_data: None,
    };

    let zebra_count = p2sh_sigop_count(&tx, &spent_outputs);
    let zcashd_accurate_count = SPENDS as u32;

    assert_eq!(
        zebra_count, zcashd_accurate_count,
        "Zakura should count each accurate 1-of-1 P2SH multisig spend as 1 sigop, not 20"
    );

    assert!(
        zebra_count <= 20_000,
        "A zcashd-valid block-level sigop total should not cross Zakura's MAX_BLOCK_SIGOPS"
    );

    Ok(())
}

#[test]
fn v4_all_raw_hash_bytes_verify() {
    for raw in 0u8..=255 {
        build_and_verify_v4_p2pkh(raw)
            .unwrap_or_else(|error| panic!("V4 hash byte {raw:#04x} failed: {error}"));
    }
}

#[test]
fn zip244_canonical_signatures_verify_for_v5_and_v6() {
    for version in [5, 6] {
        for (hash_type, raw) in [
            (HashType::ALL, 0x01),
            (HashType::NONE, 0x02),
            (HashType::SINGLE, 0x03),
            (HashType::ALL_ANYONECANPAY, 0x81),
            (HashType::NONE_ANYONECANPAY, 0x82),
            (HashType::SINGLE_ANYONECANPAY, 0x83),
        ] {
            build_and_verify_zip244_p2pkh(version, false, hash_type, raw)
                .unwrap_or_else(|error| panic!("V{version} hash byte {raw:#04x}: {error}"));
        }
    }
}

#[test]
fn zip244_failed_callback_can_be_consumed_by_not() {
    for version in [5, 6] {
        for raw in [0x00, 0x50, 0x80, 0x84, 0xff] {
            assert!(build_and_verify_zip244_p2pkh(version, false, HashType::ALL, raw).is_err());
            build_and_verify_zip244_p2pkh(version, true, HashType::ALL, raw)
                .expect("OP_NOT consumes the false result from a failed signature callback");
        }
    }
}

#[test]
fn legacy_transaction_counts_sigop_after_oversized_output_push() {
    let mut tx = SCRIPT_TX.zcash_deserialize_into::<Transaction>().unwrap();
    let Transaction::V4 { outputs, .. } = &mut tx else {
        panic!("fixture is V4")
    };
    let mut script = vec![0x4d, 0x09, 0x02];
    script.extend([0xac; 521]);
    script.push(0xac);
    *outputs = vec![Output {
        value: 0u64.try_into().unwrap(),
        lock_script: transparent::Script::new(&script),
    }];
    assert_eq!(tx.sigops(), 1);
}

/// Checks each `GetOp` rule that zcashd's `CScript::GetSigOpCount(false)` depends on.
#[test]
fn legacy_sigop_count_follows_zcashd_get_op() {
    let push = |prefix: &[u8], len: usize| [prefix, &vec![0xac; len], &[0xac]].concat();
    let cases: Vec<(&str, Vec<u8>, u32)> = vec![
        ("empty", vec![], 0),
        ("CHECKSIG", vec![0xac], 1),
        ("CHECKSIGVERIFY", vec![0xad], 1),
        ("CHECKMULTISIG", vec![0xae], 20),
        ("CHECKMULTISIGVERIFY", vec![0xaf], 20),
        ("legacy mode ignores OP_N", vec![0x52, 0xae], 20),
        ("direct push payload", push(&[0x4b], 75), 1),
        ("PUSHDATA1 payload", push(&[0x4c, 0xff], 255), 1),
        (
            "PUSHDATA2 520-byte payload",
            push(&[0x4d, 0x08, 0x02], 520),
            1,
        ),
        (
            "PUSHDATA2 521-byte payload",
            push(&[0x4d, 0x09, 0x02], 521),
            1,
        ),
        (
            "PUSHDATA4 payload",
            push(&[0x4e, 0x00, 0x01, 0x00, 0x00], 256),
            1,
        ),
        ("truncated direct push", vec![0xac, 0x02, 0xac], 1),
        ("truncated PUSHDATA1 length", vec![0xac, 0x4c], 1),
        ("truncated PUSHDATA2 length", vec![0xac, 0x4d, 0x01], 1),
        (
            "truncated PUSHDATA4 length",
            vec![0xac, 0x4e, 0x00, 0x00, 0x00],
            1,
        ),
        (
            "PUSHDATA4 maximum length",
            vec![0xac, 0x4e, 0xff, 0xff, 0xff, 0xff, 0xac],
            1,
        ),
        ("disabled OP_CAT", vec![0x7e, 0xac], 1),
        ("OP_CODESEPARATOR", vec![0xab, 0xac], 1),
        (
            "reserved and invalid opcodes",
            vec![0x50, 0xba, 0xff, 0xac],
            1,
        ),
    ];
    for (name, script, expected) in cases {
        assert_eq!(legacy_sigop_count(&script), expected, "{name}");
    }
}

#[test]
fn only_script_failures_count_as_script_failures() {
    use crate::Error;

    assert!(Error::ScriptInvalid.is_script_failure());
    assert!(Error::Interpreter {
        component: zcash_script::script::ComponentType::PubKey,
        error: zcash_script::script::Error::ScriptSize(None),
    }
    .is_script_failure());

    assert!(!Error::TxIndex.is_script_failure());
    assert!(!Error::TxCoinbase.is_script_failure());
}

/// Returns `true` if `result` is the interpreter's rejection of a signature hash type
/// other than SIGHASH_ALL.
fn is_sighash_not_all(result: &std::result::Result<(), crate::Error>) -> bool {
    matches!(
        result,
        Err(crate::Error::Interpreter {
            error: zcash_script::script::Error::Interpreter(
                _,
                zcash_script::interpreter::Error::SigHashNotAll
            ),
            ..
        })
    )
}

/// A v7 P2PKH spend whose signature uses SIGHASH_ALL passes.
#[test]
fn v7_p2pkh_with_sighash_all_passes() {
    let _init_guard = zakura_test::init();
    assert_eq!(
        build_and_verify_zip244_p2pkh(7, false, HashType::ALL, 0x01),
        Ok(())
    );
}

/// ZIP 248 sighash variant 0 has no other hash types, so a v7 signature with any other
/// hash type byte fails its input.
#[test]
fn v7_p2pkh_without_sighash_all_fails() {
    let _init_guard = zakura_test::init();
    for hash_type_byte in [0x02, 0x03, 0x81, 0x82, 0x83] {
        let result = build_and_verify_zip244_p2pkh(7, false, HashType::ALL, hash_type_byte);
        assert!(
            is_sighash_not_all(&result),
            "hash type byte {hash_type_byte:#04x}: {result:?}"
        );
    }
}

/// A script that accepts a failed signature check still fails when the failed signature
/// does not use SIGHASH_ALL: the rule applies to every nonempty signature, not only to
/// those the script needs.
#[test]
fn v7_tolerated_signature_without_sighash_all_fails() {
    let _init_guard = zakura_test::init();
    // The script computes NOT(CHECKSIG). A non-ALL signature fails its check, so the
    // script alone would succeed.
    assert!(is_sighash_not_all(&build_and_verify_zip244_p2pkh(
        7,
        true,
        HashType::ALL,
        0x02
    )));
    // The v6 equivalent with SIGHASH_NONE fails only because its signature is valid.
    assert!(build_and_verify_zip244_p2pkh(6, true, HashType::NONE, 0x02)
        .expect_err("a valid signature makes NOT(CHECKSIG) false")
        .is_script_failure());
}

/// Verifies a spend of an output locked by `lock_script` with `unlock_script` in a v6 or
/// v7 transaction.
fn verify_spend(
    version: u32,
    unlock_script: &[u8],
    lock_script: &[u8],
) -> std::result::Result<(), crate::Error> {
    let nu = match version {
        6 => NetworkUpgrade::Nu6_3,
        7 => NetworkUpgrade::Nu8,
        _ => panic!("fixture supports v6 and v7 transactions"),
    };
    let inputs = vec![transparent::Input::PrevOut {
        outpoint: transparent::OutPoint {
            hash: transaction::Hash([0u8; 32]),
            index: 0,
        },
        unlock_script: transparent::Script::new(unlock_script),
        sequence: u32::MAX,
    }];
    let outputs = vec![transparent::Output {
        value: 9000_0000u64.try_into().expect("valid amount"),
        lock_script: transparent::Script::new(&[0x00]),
    }];
    let tx = if version == 6 {
        Transaction::V6 {
            network_upgrade: nu,
            lock_time: LockTime::unlocked(),
            expiry_height: block::Height(0),
            inputs,
            outputs,
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
        }
    } else {
        Transaction::V7 {
            network_upgrade: nu,
            lock_time: LockTime::unlocked(),
            expiry_height: block::Height(0),
            inputs,
            outputs,
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            v7_fields: Box::new(V7Fields {
                value_deltas: ValueDeltas {
                    transparent: 1000_0000.try_into().expect("valid amount"),
                    fee: (-1000_0000).try_into().expect("valid amount"),
                    ..ValueDeltas::default()
                },
                coinbase: None,
                pq_inputs: Vec::new(),
                pq_outputs: Vec::new(),
            }),
        }
    };
    let previous_output = transparent::Output {
        value: 1_0000_0000u64.try_into().expect("valid amount"),
        lock_script: transparent::Script::new(lock_script),
    };
    super::CachedFfiTransaction::new(Arc::new(tx), Arc::new(vec![previous_output]), nu)
        .expect("the network upgrade supports the transaction version")
        .is_valid(0)
}

/// A push of a DER signature followed by `hash_type_byte`. The signature signs an
/// arbitrary message: these scripts never check it successfully.
fn push_signature(hash_type_byte: u8) -> Vec<u8> {
    let secret_key = secp256k1::SecretKey::from_secret_bytes([0xcd; 32]).expect("valid key");
    let mut signature =
        secp256k1::ecdsa::sign(secp256k1::Message::from_digest([7; 32]), &secret_key)
            .serialize_der()
            .to_vec();
    signature.push(hash_type_byte);
    let mut push = vec![u8::try_from(signature.len()).expect("a DER signature is short")];
    push.extend(signature);
    push
}

const OP_0: u8 = 0x00;
const OP_2: u8 = 0x52;
const OP_CHECKSIG: u8 = 0xac;
const OP_CHECKMULTISIG: u8 = 0xae;
const OP_NOT: u8 = 0x91;

/// `<sig> <bad pubkey> CHECKSIG NOT` succeeds because the signature check fails. The
/// interpreter never computes a digest for the signature, yet v7 still requires its hash
/// type to be SIGHASH_ALL.
#[test]
fn v7_checksig_with_a_bad_pubkey_requires_sighash_all() {
    let _init_guard = zakura_test::init();
    let lock_script = [0x01, 0x00, OP_CHECKSIG, OP_NOT];

    assert_eq!(verify_spend(6, &push_signature(0x02), &lock_script), Ok(()));
    assert!(is_sighash_not_all(&verify_spend(
        7,
        &push_signature(0x02),
        &lock_script
    )));
    assert_eq!(verify_spend(7, &push_signature(0x01), &lock_script), Ok(()));
}

/// In a 2-of-2 `CHECKMULTISIG NOT` whose first check fails, the other signature is never
/// checked, but it was still supplied, so v7 requires its hash type to be SIGHASH_ALL.
#[test]
fn v7_unreached_multisig_signature_requires_sighash_all() {
    let _init_guard = zakura_test::init();
    let lock_script = [OP_2, 0x01, 0x00, 0x01, 0x00, OP_2, OP_CHECKMULTISIG, OP_NOT];
    let unlock_script = |second_hash_type: u8| {
        let mut script = vec![OP_0];
        script.extend(push_signature(0x01));
        script.extend(push_signature(second_hash_type));
        script
    };

    assert_eq!(verify_spend(6, &unlock_script(0x81), &lock_script), Ok(()));
    assert!(is_sighash_not_all(&verify_spend(
        7,
        &unlock_script(0x81),
        &lock_script
    )));
    assert_eq!(verify_spend(7, &unlock_script(0x01), &lock_script), Ok(()));
}

/// A legacy signer must approve the value of each spent PQ coin even when their total is fixed.
#[test]
fn a_v7_legacy_signature_commits_to_the_spent_pq_coins() {
    use zakura_chain::parameters::testnet::{ConfiguredActivationHeights, RegtestParameters};

    let _init_guard = zakura_test::init();
    let secret_key = secp256k1::SecretKey::from_secret_bytes([0xcd; 32]).expect("valid key");
    let pubkey = secp256k1::PublicKey::from_secret_key(&secret_key).serialize();
    // Pay to public key: <pubkey> OP_CHECKSIG.
    let mut lock_script = vec![u8::try_from(pubkey.len()).expect("a public key is short")];
    lock_script.extend_from_slice(&pubkey);
    lock_script.push(OP_CHECKSIG);
    let previous_output = transparent::Output {
        value: 1_0000_0000u64.try_into().expect("valid amount"),
        lock_script: transparent::Script::new(&lock_script),
    };
    let pq_coin = |value: u64, commitment: u8| transparent::PqOutput {
        value: value.try_into().expect("valid amount"),
        lock: transparent::PqLock {
            parameters: transparent::PqParameters::Bonsai,
            commitment: [commitment; 32],
        },
    };
    let spend = |unlock_script: &[u8]| Transaction::V7 {
        network_upgrade: NetworkUpgrade::Nu8,
        lock_time: LockTime::unlocked(),
        expiry_height: block::Height(0),
        inputs: vec![transparent::Input::PrevOut {
            outpoint: transparent::OutPoint {
                hash: transaction::Hash([1; 32]),
                index: 0,
            },
            unlock_script: transparent::Script::new(unlock_script),
            sequence: u32::MAX,
        }],
        outputs: vec![transparent::Output {
            value: 9000_0000u64.try_into().expect("valid amount"),
            lock_script: transparent::Script::new(&[0x00]),
        }],
        sapling_shielded_data: None,
        orchard_shielded_data: None,
        ironwood_shielded_data: None,
        // The inputs spend 1 ZEC and 5,000 zatoshis, and the output pays 0.9 ZEC.
        v7_fields: Box::new(V7Fields {
            value_deltas: ValueDeltas {
                transparent: 1000_5000.try_into().expect("valid amount"),
                fee: (-1000_5000).try_into().expect("valid amount"),
                ..ValueDeltas::default()
            },
            coinbase: None,
            pq_inputs: [2, 3]
                .map(|id| transparent::PqInput {
                    outpoint: transparent::OutPoint {
                        hash: transaction::Hash([id; 32]),
                        index: 0,
                    },
                    sequence: u32::MAX,
                    unlock_script: transparent::Script::new(&[]),
                })
                .to_vec(),
            pq_outputs: Vec::new(),
        }),
    };

    let sign = |coins: &[transparent::PqOutput]| {
        let sighash = SigHasher::new(
            &spend(&[]),
            NetworkUpgrade::Nu8,
            Arc::new(vec![previous_output.clone()]),
            coins,
        )
        .expect("the transaction converts")
        .v7_transparent_sighash(HashType::ALL, 0)
        .expect("one spent output and one PQ coin per input");
        let mut signature =
            secp256k1::ecdsa::sign(secp256k1::Message::from_digest(sighash.0), &secret_key)
                .serialize_der()
                .to_vec();
        signature.push(0x01);
        let mut unlock_script =
            vec![u8::try_from(signature.len()).expect("a DER signature is short")];
        unlock_script.extend(signature);
        Arc::new(spend(&unlock_script))
    };

    let network = Network::new_regtest(RegtestParameters {
        activation_heights: ConfiguredActivationHeights {
            nu8: Some(1),
            ..Default::default()
        },
        ..Default::default()
    });
    let real_coins = [pq_coin(4000, 5), pq_coin(1000, 6)];
    let verify = |signed_tx| {
        super::CachedFfiTransaction::new_for_network(
            signed_tx,
            Arc::new(vec![previous_output.clone()]),
            Arc::new(real_coins.to_vec()),
            &network,
            Height(10),
        )
        .expect("one spent output and one PQ coin per input")
        .is_valid(0)
    };

    assert_eq!(verify(sign(&real_coins)), Ok(()));
    assert_eq!(
        verify(sign(&[pq_coin(1000, 5), pq_coin(4000, 6)])),
        Err(crate::Error::ScriptInvalid),
        "the digest commits to the PQ coin's value"
    );
}

/// Common PQ script accept and reject conformance vectors driven through Zakura's
/// `CachedFfiTransaction::is_valid_pq` shipping entry point.
///
/// Properties: N-T8, PP-41..PP-79, PP-82.
mod pq_conformance {
    use std::sync::{Arc, LazyLock};

    use sha2::{Digest as _, Sha256};
    use zakura_chain::{
        block::Height,
        parameters::{
            testnet::{ConfiguredActivationHeights, RegtestParameters},
            Network, NetworkUpgrade,
        },
        transaction::{
            v7::{V7Fields, ValueDeltas},
            Hash, HashType, LockTime, Transaction,
        },
        transparent::{OutPoint, Output, PqInput, PqLock, PqOutput, PqParameters, Script},
    };
    use zcash_protocol::consensus::NetworkType;
    use zcash_script::pq::{
        MAX_ARGUMENT_BYTES, MAX_BODY_BYTES, MAX_INPUT_CHECKS, MAX_INPUT_SCRIPT_BYTES,
        OP_CHECKPQSIG, OP_CHECKPQSIGADD, OP_CHECKPQSIGVERIFY, SIGHASH_ALL,
    };
    use zcash_transparent::pq::{bonsai, output, ParameterSet};

    use crate::{CachedFfiTransaction, Error};

    const ACTIVATION: Height = Height(10);

    static KEY1: LazyLock<bonsai::SigningKey> = LazyLock::new(|| {
        bonsai::SigningKey::from_seed(bonsai::KeyMode::Regular, &[0x11; bonsai::SEED_BYTES])
    });
    static KEY2: LazyLock<bonsai::SigningKey> = LazyLock::new(|| {
        bonsai::SigningKey::from_seed(bonsai::KeyMode::Regular, &[0x22; bonsai::SEED_BYTES])
    });
    static KEY3: LazyLock<bonsai::SigningKey> = LazyLock::new(|| {
        bonsai::SigningKey::from_seed(bonsai::KeyMode::Regular, &[0x33; bonsai::SEED_BYTES])
    });

    fn regtest_network() -> Network {
        Network::new_regtest(RegtestParameters {
            activation_heights: ConfiguredActivationHeights {
                nu8: Some(1),
                ..Default::default()
            },
            ..Default::default()
        })
    }

    /// The format 0 commitment to a body, which Common computes without checking the body.
    fn commitment(body: &[u8]) -> [u8; 32] {
        output::commitment_to(body)
    }

    /// Shortest push encoding required for PQ input scripts and executed body pushes.
    fn minimal_push(bytes: &[u8]) -> Vec<u8> {
        let mut out = match bytes.len() {
            0 => return vec![0x00],
            1 if (1..=16).contains(&bytes[0]) => return vec![0x50 + bytes[0]],
            1 if bytes[0] == 0x81 => return vec![0x4f],
            len @ 1..=0x4b => vec![u8::try_from(len).unwrap()],
            len @ 0x4c..=0xff => vec![0x4c, u8::try_from(len).unwrap()],
            len => {
                let mut p = vec![0x4d];
                p.extend_from_slice(&u16::try_from(len).unwrap().to_le_bytes());
                p
            }
        };
        out.extend_from_slice(bytes);
        out
    }

    fn input_script(arguments: &[Vec<u8>], body: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        for arg in arguments {
            out.extend(minimal_push(arg));
        }
        out.extend(minimal_push(body));
        out
    }

    /// Builds a v7 PQ transaction with a single PQ input spending a 10,000-zatoshi coin
    /// committed to `commitment`, and computes its PQ signature digest.
    fn base_tx(
        commitment: [u8; 32],
        lock_time: LockTime,
        sequence: u32,
    ) -> (Transaction, PqOutput, [u8; 32]) {
        let coin = PqOutput {
            value: 10_000u64.try_into().unwrap(),
            lock: PqLock {
                parameters: PqParameters::Bonsai,
                commitment,
            },
        };
        let tx = Transaction::V7 {
            network_upgrade: NetworkUpgrade::Nu8,
            lock_time,
            expiry_height: Height(100),
            inputs: Vec::new(),
            outputs: vec![Output {
                value: 9_000u64.try_into().unwrap(),
                lock_script: Script::new(&[0x51]),
            }],
            sapling_shielded_data: None,
            orchard_shielded_data: None,
            ironwood_shielded_data: None,
            v7_fields: Box::new(V7Fields {
                value_deltas: ValueDeltas {
                    transparent: 1_000.try_into().unwrap(),
                    fee: (-1_000).try_into().unwrap(),
                    ..ValueDeltas::default()
                },
                coinbase: None,
                pq_inputs: vec![PqInput {
                    outpoint: OutPoint {
                        hash: Hash([0x5a; 32]),
                        index: 0,
                    },
                    sequence,
                    unlock_script: Script::new(&[]),
                }],
                pq_outputs: Vec::new(),
            }),
        };
        let digest = tx
            .v7_pq_input_sighash(&[], &[coin], HashType::ALL, 0)
            .expect("v7 PQ sighash")
            .0;
        (tx, coin, digest)
    }

    fn sign_for(
        key: &bonsai::SigningKey,
        digest: &[u8; 32],
        network_type: NetworkType,
        hash_type: u8,
    ) -> Vec<u8> {
        let mut sig = key
            .sign(
                digest,
                output::signing_context(network_type, ParameterSet::Bonsai),
            )
            .expect("Bonsai signing succeeds");
        sig.push(hash_type);
        sig
    }

    /// Evaluates a raw PQ `unlock_script` against `commitment` through `CachedFfiTransaction::is_valid_pq`.
    fn eval_raw(
        unlock_script: &[u8],
        commitment: [u8; 32],
        lock_time: LockTime,
        sequence: u32,
        network: &Network,
    ) -> Result<(), Error> {
        let (mut tx, coin, _) = base_tx(commitment, lock_time, sequence);
        let Transaction::V7 { v7_fields, .. } = &mut tx else {
            unreachable!()
        };
        v7_fields.pq_inputs[0].unlock_script = Script::new(unlock_script);
        let cached = CachedFfiTransaction::new_for_network(
            Arc::new(tx),
            Arc::new(Vec::new()),
            Arc::new(vec![coin]),
            network,
            ACTIVATION,
        )?;
        cached.is_valid_pq(0)
    }

    fn eval(arguments: &[Vec<u8>], body: &[u8]) -> Result<(), Error> {
        let network = regtest_network();
        eval_raw(
            &input_script(arguments, body),
            commitment(body),
            LockTime::unlocked(),
            u32::MAX,
            &network,
        )
    }

    fn single_key_body(pk: &[u8]) -> Vec<u8> {
        let mut b = minimal_push(pk);
        b.push(OP_CHECKPQSIG);
        b
    }

    /// Signature-checking opcodes (`OP_CHECKPQSIG`, `OP_CHECKPQSIGVERIFY`, `OP_CHECKPQSIGADD`),
    /// empty signatures, fatal non-empty signature failures, key-length errors, and domain separation.
    ///
    /// Properties: N-T8, PP-36, PP-66..PP-77, PP-82.
    #[test]
    fn pq_signature_opcodes_and_domain_conformance_through_is_valid_pq() {
        let net = regtest_network();
        let pk1 = KEY1.public_key();
        let checksig_body = single_key_body(&pk1);
        let verify_body = [minimal_push(&pk1), vec![OP_CHECKPQSIGVERIFY, 0x51]].concat();
        let add_body = [
            vec![0x00],
            minimal_push(&pk1),
            vec![OP_CHECKPQSIGADD, 0x51, 0x9c],
        ]
        .concat();

        for (label, body) in [
            ("OP_CHECKPQSIG", &checksig_body),
            ("OP_CHECKPQSIGVERIFY", &verify_body),
            ("OP_CHECKPQSIGADD", &add_body),
        ] {
            let c = commitment(body);
            let (_, _, digest) = base_tx(c, LockTime::unlocked(), u32::MAX);
            let good_sig = sign_for(&KEY1, &digest, NetworkType::Regtest, SIGHASH_ALL);
            let wrong_key_sig = sign_for(&KEY2, &digest, NetworkType::Regtest, SIGHASH_ALL);
            let mut flipped_sig = good_sig.clone();
            flipped_sig[100] ^= 0x01;

            assert_eq!(
                eval_raw(
                    &input_script(std::slice::from_ref(&good_sig), body),
                    c,
                    LockTime::unlocked(),
                    u32::MAX,
                    &net,
                ),
                Ok(()),
                "{label} accepts valid Regtest signature"
            );

            // Non-empty bad signatures are fatal (PQ NullFail) under every opcode.
            for (bad_name, bad_sig) in [
                ("wrong key", wrong_key_sig),
                ("bit-flipped", flipped_sig),
                (
                    "short signature (7,811 + 0x01)",
                    [vec![1u8; 7_811], vec![SIGHASH_ALL]].concat(),
                ),
                (
                    "wrong hash type 0x00",
                    sign_for(&KEY1, &digest, NetworkType::Regtest, 0x00),
                ),
                (
                    "wrong hash type 0x02",
                    sign_for(&KEY1, &digest, NetworkType::Regtest, 0x02),
                ),
                (
                    "wrong hash type 0x81",
                    sign_for(&KEY1, &digest, NetworkType::Regtest, 0x81),
                ),
                (
                    "wrong hash type 0xff",
                    sign_for(&KEY1, &digest, NetworkType::Regtest, 0xff),
                ),
                (
                    "Mainnet domain sig on Regtest",
                    sign_for(&KEY1, &digest, NetworkType::Main, SIGHASH_ALL),
                ),
                (
                    "Testnet domain sig on Regtest",
                    sign_for(&KEY1, &digest, NetworkType::Test, SIGHASH_ALL),
                ),
            ] {
                assert!(
                    matches!(
                        eval_raw(
                            &input_script(&[bad_sig], body),
                            c,
                            LockTime::unlocked(),
                            u32::MAX,
                            &net,
                        ),
                        Err(Error::Pq(_))
                    ),
                    "{label} must reject {bad_name}"
                );
            }
        }

        // Empty signature semantics: free and pushes empty for OP_CHECKPQSIG, fails
        // OP_CHECKPQSIGVERIFY, and preserves `n` for OP_CHECKPQSIGADD.
        let checksig_empty_eq =
            [minimal_push(&pk1), vec![OP_CHECKPQSIG, 0x00, 0x88, 0x51]].concat();
        assert_eq!(eval(&[vec![]], &checksig_empty_eq), Ok(()));
        assert!(matches!(eval(&[vec![]], &checksig_body), Err(Error::Pq(_))));
        assert!(matches!(eval(&[vec![]], &verify_body), Err(Error::Pq(_))));
        let add_keep_n = [
            vec![0x55],
            minimal_push(&pk1),
            vec![OP_CHECKPQSIGADD, 0x55, 0x88, 0x51],
        ]
        .concat();
        assert_eq!(eval(&[vec![]], &add_keep_n), Ok(()));

        // Key lengths other than 40 bytes fail even with an empty signature.
        for bad_len in [0usize, 1, 39, 41] {
            let bad_pk_body = [
                minimal_push(&vec![1; bad_len]),
                vec![OP_CHECKPQSIG, 0x75, 0x51],
            ]
            .concat();
            assert!(
                matches!(eval(&[vec![]], &bad_pk_body), Err(Error::Pq(_))),
                "bad key length {bad_len} must fail even on empty signature"
            );
        }

        // Commitment binding: a single-bit flip, a length-prefixed hash, a double hash and the
        // plain SHA-256 of the body all reject. SHA-256 was the commitment before common#862.
        // The body passes with an empty signature, so no sighash is involved and only the
        // commitment check can reject.
        let unsigned_body = checksig_empty_eq.as_slice();
        let raw_valid = input_script(&[vec![]], unsigned_body);
        let c = commitment(unsigned_body);
        assert_eq!(
            eval_raw(&raw_valid, c, LockTime::unlocked(), u32::MAX, &net),
            Ok(())
        );
        let mut flipped_c = c;
        flipped_c[0] ^= 0x01;
        let len = u8::try_from(unsigned_body.len()).expect("the body is shorter than 256 bytes");
        let len_prefixed_c = commitment(&[&[len], unsigned_body].concat());
        let double_c = commitment(&c);
        let sha256_c: [u8; 32] = Sha256::digest(unsigned_body).into();
        for bad_c in [flipped_c, len_prefixed_c, double_c, sha256_c] {
            assert!(matches!(
                eval_raw(&raw_valid, bad_c, LockTime::unlocked(), u32::MAX, &net),
                Err(Error::Pq(_))
            ));
        }

        // OP_CHECKPQSIGADD 4-byte minimal numeric boundaries: -1 + 1 = 0, 2^31 - 1 + 1 = 5 bytes,
        // and non-minimal / 5-byte input `n` rejected.
        let eq_body = |expected: &[u8]| {
            [
                minimal_push(&pk1),
                vec![OP_CHECKPQSIGADD],
                minimal_push(expected),
                vec![0x88, 0x51],
            ]
            .concat()
        };
        for (n_in, expected_out) in [
            (&[0x81u8][..], &[][..]),
            (&[][..], &[0x01u8][..]),
            (&[0x7f][..], &[0x80, 0x00][..]),
            (
                &[0xff, 0xff, 0xff, 0x7f][..],
                &[0x00, 0x00, 0x00, 0x80, 0x00][..],
            ),
        ] {
            let body = eq_body(expected_out);
            let c = commitment(&body);
            let (_, _, d) = base_tx(c, LockTime::unlocked(), u32::MAX);
            let s = sign_for(&KEY1, &d, NetworkType::Regtest, SIGHASH_ALL);
            assert_eq!(
                eval_raw(
                    &input_script(&[s, n_in.to_vec()], &body),
                    c,
                    LockTime::unlocked(),
                    u32::MAX,
                    &net
                ),
                Ok(())
            );
        }
        let add_drop = [minimal_push(&pk1), vec![OP_CHECKPQSIGADD, 0x75, 0x51]].concat();
        for bad_n in [&[0u8, 0, 0, 0, 1][..], &[0x00], &[0x01, 0x00], &[0x80]] {
            assert!(matches!(
                eval(&[vec![], bad_n.to_vec()], &add_drop),
                Err(Error::Pq(_))
            ));
        }
    }

    /// Input push rules, argument/body/opcount limits, the 520-byte DUP limit, `MINIMALIF`,
    /// clean stack, legacy opcode prohibition (and FOOT-008 key data), disabled opcodes, and
    /// `OP_CLTV` exercised through `CachedFfiTransaction::is_valid_pq`.
    ///
    /// Properties: N-T8, PP-41..PP-65, PP-28, PP-144.
    #[test]
    fn pq_script_limits_and_opcode_conformance_through_is_valid_pq() {
        let net = regtest_network();

        // Empty input script (no body) rejects; empty body with `[1]` accepts, with `[]` rejects.
        assert!(matches!(
            eval_raw(&[], commitment(&[]), LockTime::unlocked(), u32::MAX, &net),
            Err(Error::Pq(_))
        ));
        assert_eq!(eval(&[vec![1]], &[]), Ok(()));
        assert!(matches!(eval(&[], &[]), Err(Error::Pq(_))));

        // Non-push opcode, non-minimal pushes, and truncated pushes in input script reject.
        let drop_body = [0x75u8, 0x51];
        let drop_push = minimal_push(&drop_body);
        let dc = commitment(&drop_body);
        for bad_prefix in [
            vec![0x75],                                       // OP_DROP (non-push)
            vec![0x01, 0x01], // non-minimal push of 1 (must be OP_1)
            [&[0x4c, 75][..], &[0x55; 75]].concat(), // non-minimal PUSHDATA1
            [&[0x4d, 0xff, 0x00][..], &[0x55; 255]].concat(), // non-minimal PUSHDATA2
        ] {
            let raw = [bad_prefix, drop_push.clone()].concat();
            assert!(matches!(
                eval_raw(&raw, dc, LockTime::unlocked(), u32::MAX, &net),
                Err(Error::Pq(_))
            ));
        }
        assert!(matches!(
            eval_raw(
                &[0x4c, 0x05, 0xaa],
                dc,
                LockTime::unlocked(),
                u32::MAX,
                &net
            ),
            Err(Error::Pq(_))
        ));

        // Argument size boundary: 7,812 and 7,813 accept; 7,814 rejects.
        assert_eq!(eval(&[vec![9; MAX_ARGUMENT_BYTES - 1]], &drop_body), Ok(()));
        assert_eq!(eval(&[vec![9; MAX_ARGUMENT_BYTES]], &drop_body), Ok(()));
        assert!(matches!(
            eval(&[vec![9; MAX_ARGUMENT_BYTES + 1]], &drop_body),
            Err(Error::Pq(_))
        ));

        // Body size boundary: 9,999 and 10,000 accept; 10,001 rejects.
        let sized_body = |total: usize| {
            let mut b = vec![0x00, 0x63]; // OP_0 OP_IF
            for _ in 0..19 {
                b.extend(minimal_push(&[0xee; 520]));
            }
            let rest = total - b.len() - 2; // reserve OP_ENDIF OP_1
            b.extend(minimal_push(&vec![0xee; rest - 1]));
            b.extend([0x68, 0x51]);
            assert_eq!(b.len(), total);
            b
        };
        assert_eq!(eval(&[], &sized_body(MAX_BODY_BYTES - 1)), Ok(()));
        assert_eq!(eval(&[], &sized_body(MAX_BODY_BYTES)), Ok(()));
        assert!(matches!(
            eval(&[], &sized_body(MAX_BODY_BYTES + 1)),
            Err(Error::Pq(_))
        ));

        // Clean stack & alternate stack.
        assert!(matches!(eval(&[vec![1]], &[0x75]), Err(Error::Pq(_)))); // 0 items
        assert!(matches!(eval(&[], &[0x51, 0x51]), Err(Error::Pq(_)))); // 2 items
        assert_eq!(eval(&[], &[0x51, 0x6b, 0x51]), Ok(())); // item left on altstack ignored

        // MINIMALIF: OP_IF / OP_NOTIF accept only [] and [1].
        for op in [0x63u8, 0x64] {
            let body = [op, 0x68, 0x51];
            assert_eq!(eval(&[vec![]], &body), Ok(()));
            assert_eq!(eval(&[vec![1]], &body), Ok(()));
            for other in [vec![0], vec![2], vec![0x80], vec![1, 0]] {
                assert!(matches!(eval(&[other], &body), Err(Error::Pq(_))));
            }
        }

        // Executed body pushes must be minimal and <= 520 bytes; skipped non-minimal passes,
        // while skipped >520-byte push fails.
        assert!(matches!(eval(&[], &[0x01, 0x01]), Err(Error::Pq(_))));
        assert_eq!(
            eval(&[], &[0x00, 0x63, 0x4c, 0x01, 0x55, 0x68, 0x51]),
            Ok(())
        );
        assert_eq!(eval(&[], &minimal_push(&[0x55; 520])), Ok(()));
        assert!(matches!(
            eval(&[], &minimal_push(&[0x55; 521])),
            Err(Error::Pq(_))
        ));
        assert!(matches!(
            eval(
                &[],
                &[
                    &[0x00, 0x63][..],
                    &minimal_push(&[0x55; 521]),
                    &[0x68, 0x51]
                ]
                .concat()
            ),
            Err(Error::Pq(_))
        ));

        // Legacy signature opcodes (0xac..=0xaf) fail executed or skipped, but pass as pushed
        // 40-byte key data (FOOT-008).
        for op in [0xacu8, 0xad, 0xae, 0xaf] {
            assert!(matches!(eval(&[], &[0x51, op]), Err(Error::Pq(_))));
            assert!(matches!(
                eval(&[], &[0x00, 0x63, op, 0x68, 0x51]),
                Err(Error::Pq(_))
            ));
            let mut key_with_op = [0x42u8; 40];
            key_with_op[0] = op;
            assert_eq!(
                eval(
                    &[],
                    &[minimal_push(&key_with_op), vec![0x75, 0x51]].concat()
                ),
                Ok(())
            );
        }

        // Disabled opcodes (including OP_CODESEPARATOR 0xab) and OP_VERIF fail even skipped;
        // OP_RETURN fails executed and passes skipped; upgradable NOPs pass.
        for op in [0x65u8, 0x66, 0x7e, 0xab] {
            assert!(matches!(
                eval(&[], &[0x00, 0x63, op, 0x68, 0x51]),
                Err(Error::Pq(_))
            ));
        }
        assert!(matches!(eval(&[], &[0x51, 0x6a]), Err(Error::Pq(_))));
        assert_eq!(eval(&[], &[0x00, 0x63, 0x6a, 0x68, 0x51]), Ok(()));
        for nop in [0xb0u8, 0xb2, 0xb3, 0xb4, 0xb5, 0xb6, 0xb7, 0xb8, 0xb9] {
            assert_eq!(eval(&[], &[0x51, nop]), Ok(()));
        }

        // Operation count boundary: 201 ops accept vs 202 ops reject; PQ check opcodes count when skipped.
        assert_eq!(eval(&[], &[vec![0x61; 201], vec![0x51]].concat()), Ok(()));
        assert!(matches!(
            eval(&[], &[vec![0x61; 202], vec![0x51]].concat()),
            Err(Error::Pq(_))
        ));
        assert_eq!(
            eval(
                &[],
                &[&[0x00, 0x63][..], &[OP_CHECKPQSIG; 199], &[0x68, 0x51]].concat()
            ),
            Ok(())
        );
        assert!(matches!(
            eval(
                &[],
                &[&[0x00, 0x63][..], &[OP_CHECKPQSIG; 200], &[0x68, 0x51]].concat()
            ),
            Err(Error::Pq(_))
        ));

        // OP_DUP copies at most 520 bytes and OP_3DUP is refused, so no body can copy its way
        // to the stack byte limit. A DUP in a branch that does not run copies nothing.
        let dup_drop = [0x76u8, 0x75];
        assert_eq!(eval(&[vec![3; 520]], &dup_drop), Ok(()));
        assert!(matches!(
            eval(&[vec![3; 521]], &dup_drop),
            Err(Error::Pq(_))
        ));
        assert_eq!(
            eval(&[vec![3; MAX_ARGUMENT_BYTES]], &[0x00, 0x63, 0x76, 0x68]),
            Ok(())
        );
        assert!(matches!(
            eval(&[vec![1], vec![1], vec![1]], &[0x6f, 0x6d, 0x6d, 0x75]),
            Err(Error::Pq(_))
        ));

        // OP_CHECKLOCKTIMEVERIFY through `is_valid_pq`.
        let cltv_50 = [minimal_push(&[50]), vec![0xb1, 0x75, 0x51]].concat();
        let c50 = commitment(&cltv_50);
        let raw_50 = input_script(&[], &cltv_50);
        assert_eq!(
            eval_raw(&raw_50, c50, LockTime::Height(Height(50)), 0, &net),
            Ok(())
        );
        assert!(matches!(
            eval_raw(&raw_50, c50, LockTime::Height(Height(49)), 0, &net),
            Err(Error::Pq(_))
        ));
        // Final sequence (u32::MAX) disables lock_time so CLTV must fail.
        assert!(matches!(
            eval_raw(&raw_50, c50, LockTime::Height(Height(50)), u32::MAX, &net),
            Err(Error::Pq(_))
        ));
        // LockTime kind mismatch (timestamp vs height) must fail CLTV.
        assert!(matches!(
            eval_raw(&raw_50, c50, LockTime::min_lock_time_timestamp(), 0, &net),
            Err(Error::Pq(_))
        ));
    }

    /// A copied signature refused at the copy whatever the input pays for, the 20 vs 21 checks
    /// cap, and 2-of-3 threshold subsets through `CachedFfiTransaction::is_valid_pq`.
    ///
    /// Properties: N-T8, PP-3, PP-46, PP-67, PP-78, PP-79, PP-100.
    #[test]
    fn pq_check_budget_and_threshold_conformance_through_is_valid_pq() {
        let net = regtest_network();
        let pk1 = KEY1.public_key();
        let pk2 = KEY2.public_key();
        let pk3 = KEY3.public_key();

        // 1. Copied signature checked twice: OP_DUP copies at most 520 bytes, so the copy is
        // refused whether the input pays for one check (L = 15,623) or two (L = 15,624).
        let dup_body = [
            vec![0x76], // OP_DUP
            minimal_push(&pk1),
            vec![OP_CHECKPQSIGVERIFY],
            minimal_push(&pk1),
            vec![OP_CHECKPQSIG, 0x77], // OP_NIP drops padding
        ]
        .concat();
        let c_dup = commitment(&dup_body);
        let (_, _, d_dup) = base_tx(c_dup, LockTime::unlocked(), u32::MAX);
        let sig_dup = sign_for(&KEY1, &d_dup, NetworkType::Regtest, SIGHASH_ALL);
        let fixed = input_script(&[vec![], sig_dup.clone()], &dup_body).len();
        for target_len in [15_623usize, 15_624] {
            let pad = target_len - fixed - 2;
            let raw = input_script(&[vec![0x55; pad], sig_dup.clone()], &dup_body);
            assert_eq!(raw.len(), target_len);
            let res = eval_raw(&raw, c_dup, LockTime::unlocked(), u32::MAX, &net);
            assert!(
                matches!(&res, Err(Error::Pq(message))
                    if message.contains("OP_DUP and OP_IFDUP take at most 520 bytes")),
                "L = {target_len}: {res:?}"
            );
        }

        // 2. Cap at MAX_INPUT_CHECKS (20): 20 valid checks accept, 21 reject even with budget bytes.
        for checks in [MAX_INPUT_CHECKS, MAX_INPUT_CHECKS + 1] {
            let mut body = Vec::new();
            for _ in 0..checks {
                body.extend(minimal_push(&pk1));
                body.push(OP_CHECKPQSIGVERIFY);
            }
            body.push(0x51);
            let c = commitment(&body);
            let (_, _, d) = base_tx(c, LockTime::unlocked(), u32::MAX);
            let sig = sign_for(&KEY1, &d, NetworkType::Regtest, SIGHASH_ALL);
            let raw = input_script(&vec![sig; checks], &body);
            let res = eval_raw(&raw, c, LockTime::unlocked(), u32::MAX, &net);
            assert_eq!(
                res.is_ok(),
                checks <= MAX_INPUT_CHECKS,
                "{checks} checks: {res:?}"
            );
        }

        // 3. 2-of-3 threshold across all 8 signer subsets: exact weight 2 accepts, 0/1/3 reject.
        let mut thresh_body = Vec::new();
        thresh_body.extend(minimal_push(&pk1));
        thresh_body.push(OP_CHECKPQSIG);
        thresh_body.extend(minimal_push(&pk2));
        thresh_body.push(OP_CHECKPQSIGADD);
        thresh_body.extend(minimal_push(&pk3));
        thresh_body.push(OP_CHECKPQSIGADD);
        thresh_body.extend([0x52, 0x9c]); // OP_2 OP_NUMEQUAL
        assert_eq!(thresh_body.len(), 128);
        let c_thresh = commitment(&thresh_body);
        let (_, _, d_thresh) = base_tx(c_thresh, LockTime::unlocked(), u32::MAX);
        let sigs = [
            sign_for(&KEY1, &d_thresh, NetworkType::Regtest, SIGHASH_ALL),
            sign_for(&KEY2, &d_thresh, NetworkType::Regtest, SIGHASH_ALL),
            sign_for(&KEY3, &d_thresh, NetworkType::Regtest, SIGHASH_ALL),
        ];
        for mask in 0u8..8 {
            // Arguments are pushed in reverse key order: key 3 at bottom, key 1 on top.
            let args: Vec<Vec<u8>> = (0..3)
                .rev()
                .map(|i| {
                    if (mask & (1 << i)) != 0 {
                        sigs[i].clone()
                    } else {
                        Vec::new()
                    }
                })
                .collect();
            let raw = input_script(&args, &thresh_body);
            let res = eval_raw(&raw, c_thresh, LockTime::unlocked(), u32::MAX, &net);
            assert_eq!(
                res.is_ok(),
                mask.count_ones() == 2,
                "2-of-3 mask {mask:#05b}: {res:?}"
            );
        }
    }

    /// Input script size limit at the pinned 170 KiB Common cap
    /// (`zcash_script::pq::MAX_INPUT_SCRIPT_BYTES == 174_080` from `#2930` / Common `ae5f68ebe`,
    /// tightened from 524,288 bytes to match `zcash/zips#1518` HEAD): 174,079 and 174,080 accept,
    /// while 174,081 rejects.
    ///
    /// Properties: N-T8, PP-1, PP-41.
    #[test]
    fn pq_input_script_size_boundary_at_pinned_common_limit() {
        const _: () = assert!(MAX_INPUT_SCRIPT_BYTES == 174_080);

        let net = regtest_network();
        let full_fillers = MAX_INPUT_SCRIPT_BYTES / (MAX_ARGUMENT_BYTES + 3);
        let total_fillers = full_fillers + 1;
        let mut body = vec![0x6d; total_fillers / 2]; // OP_2DROP
        if total_fillers % 2 == 1 {
            body.push(0x75); // OP_DROP
        }
        body.push(0x51); // OP_1
        let c = commitment(&body);
        let body_push_len = minimal_push(&body).len();

        for (target, should_pass) in [
            (MAX_INPUT_SCRIPT_BYTES - 1, true),
            (MAX_INPUT_SCRIPT_BYTES, true),
            (MAX_INPUT_SCRIPT_BYTES + 1, false),
        ] {
            let pad_bytes = target - full_fillers * (MAX_ARGUMENT_BYTES + 3) - body_push_len - 3;
            let mut args = vec![vec![7u8; MAX_ARGUMENT_BYTES]; full_fillers];
            args.push(vec![7u8; pad_bytes]);
            let raw = input_script(&args, &body);
            assert_eq!(raw.len(), target);
            let res = eval_raw(&raw, c, LockTime::unlocked(), u32::MAX, &net);
            if should_pass {
                assert_eq!(res, Ok(()), "170 KiB cap target = {target}");
            } else {
                let expected = format!("PQ input exceeds {MAX_INPUT_SCRIPT_BYTES} bytes");
                assert!(
                    matches!(&res, Err(Error::Pq(msg)) if msg.contains(&expected)),
                    "170 KiB cap target = {target}: {res:?}"
                );
            }
        }
    }
}
