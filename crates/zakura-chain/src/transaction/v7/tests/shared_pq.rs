//! Post-quantum (PQ) inputs that share one authorization (sighash variant 1), from
//! hand-encoded bytes: every PQ record selects `01 01`, the first carries the script and
//! every later one an empty script. The decoder accepts the encoding and leaves the
//! conditions of a shared spend to the transaction rules, as `zcash_primitives` does, so
//! both decoders accept and reject the same encodings.

use super::{common_read, compact_size, decode, encode, usize_to_u64, Envelope};
use crate::{
    parameters::NetworkUpgrade,
    transaction::{v7::RuleCheckError, Transaction},
    transparent,
};
use zcash_primitives::transaction::v7::{SharedPqError, TransactionRuleError};
use zcash_transparent::pq::{bonsai, single_key, ParameterSet};

/// The transparent bundle's type.
const TRANSPARENT: u64 = 0;

/// The length of the ZIP's single-key script: a 7,812-byte signature push and the pushed
/// 42-byte body.
const SINGLE_KEY_SCRIPT_BYTES: usize = 7_858;

/// The sequence number of every PQ input, unless a test changes one.
const SEQUENCE: u32 = 0xffff_fffd;

/// A `sighashInfo` selecting sighash variant 0, and one selecting variant 1.
const INDIVIDUAL: [u8; 2] = [0x01, 0x00];
const SHARED: [u8; 2] = [0x01, 0x01];

/// The transaction rules scan both pushes before coin lookup. A placeholder
/// signature suffices because these tests stop before script execution.
fn script_a() -> Vec<u8> {
    let body = single_key::body(ParameterSet::Bonsai, &[7; bonsai::PUBLIC_KEY_BYTES]).unwrap();
    let mut script = vec![0x4d]; // OP_PUSHDATA2
    script.extend(
        u16::try_from(bonsai::SIGNATURE_BYTES)
            .unwrap()
            .to_le_bytes(),
    );
    script.resize(script.len() + bonsai::SIGNATURE_BYTES, 0x51);
    script.push(u8::try_from(body.0.len()).unwrap());
    script.extend(body.0);
    script
}

/// The distinct previous output of PQ input `index`.
fn outpoint(index: usize) -> [u8; 36] {
    let mut outpoint = [9; 36];
    outpoint[..8].copy_from_slice(&usize_to_u64(index).to_le_bytes());
    outpoint
}

/// One PQ authorization record: its `sighashInfo`, then its length-prefixed script.
fn record(sighash_info: &[u8], script: &[u8]) -> Vec<u8> {
    let mut record = sighash_info.to_vec();
    record.extend(compact_size(usize_to_u64(script.len())));
    record.extend_from_slice(script);
    record
}

/// The records of a shared spend of `count` inputs: the first carries `script_a`, every
/// later one is `01 01 00`.
fn shared_records(count: usize) -> Vec<Vec<u8>> {
    (0..count)
        .map(|index| match index {
            0 => record(&SHARED, &script_a()),
            _ => record(&SHARED, &[]),
        })
        .collect()
}

/// The records of an individual spend of `count` inputs, each carrying `script_a`.
fn individual_records(count: usize) -> Vec<Vec<u8>> {
    (0..count)
        .map(|_| record(&INDIVIDUAL, &script_a()))
        .collect()
}

/// A transaction in `branch` whose transparent bundle has the PQ inputs given by their
/// sequence numbers and authorization records, one PQ output, and, if `legacy_input`, a
/// legacy input before them.
fn envelope(
    branch: NetworkUpgrade,
    sequences: &[u32],
    records: &[Vec<u8>],
    legacy_input: bool,
) -> Envelope {
    let mut envelope = Envelope::empty();
    let branch_id = u32::from(branch.branch_id().expect("v7 branches have IDs"));
    envelope.header[8..12].copy_from_slice(&branch_id.to_le_bytes());

    let mut effect = Vec::new();
    let mut auth = Vec::new();
    if legacy_input {
        effect.extend(compact_size(1));
        effect.extend_from_slice(&[7; 36]);
        effect.extend_from_slice(&SEQUENCE.to_le_bytes());
        auth.extend(record(&INDIVIDUAL, &[0x51]));
    } else {
        effect.push(0);
    }
    // No legacy outputs.
    effect.push(0);
    effect.extend(compact_size(usize_to_u64(sequences.len())));
    for (index, sequence) in sequences.iter().enumerate() {
        effect.extend_from_slice(&outpoint(index));
        effect.extend_from_slice(&sequence.to_le_bytes());
    }
    // One Bonsai PQ output.
    effect.extend(compact_size(1));
    effect.extend_from_slice(&4_000u64.to_le_bytes());
    effect.extend_from_slice(&[0, 1]);
    effect.extend_from_slice(&[5; 32]);
    // The lock time.
    effect.extend_from_slice(&0u32.to_le_bytes());
    envelope.effects.push((TRANSPARENT, 0, effect));

    for record in records {
        auth.extend_from_slice(record);
    }
    envelope.auths.push((TRANSPARENT, 0, auth));
    envelope
}

/// A shared spend of `count` inputs with equal sequence numbers and no legacy input.
fn shared(branch: NetworkUpgrade, count: usize) -> Envelope {
    envelope(
        branch,
        &vec![SEQUENCE; count],
        &shared_records(count),
        false,
    )
}

/// Decodes `bytes` with both decoders, requiring both to accept it, the node to re-encode
/// it unchanged, and both to agree on its identifier and authorizing digest.
fn decode_alike(bytes: &[u8]) -> Transaction {
    let tx = decode(bytes).expect("the node decodes the encoding");
    let common = common_read(bytes).expect("zcash_primitives decodes the encoding");
    assert_eq!(encode(&tx), bytes, "the node re-encodes the same bytes");
    assert_eq!(tx.hash().0, *common.txid().as_ref());
    assert_eq!(
        tx.auth_digest()
            .expect("v7 has an authorizing digest")
            .0
            .as_slice(),
        common.auth_commitment().as_bytes()
    );
    tx
}

/// Requires both decoders to reject `bytes`.
fn reject_alike(case: &str, bytes: &[u8]) {
    assert!(decode(bytes).is_err(), "the node rejects {case}");
    assert!(
        common_read(bytes).is_err(),
        "zcash_primitives rejects {case}"
    );
}

/// The ZIP's three single-key inputs decode as one shared authorization, with the
/// records `01 01 fd b2 1e <A>`, `01 01 00` and `01 01 00`, in 7,989 bytes of inputs
/// where individual authorization takes 23,709.
#[test]
fn the_three_input_example_decodes_as_one_shared_authorization() {
    let _init_guard = zakura_test::init();

    let records = shared_records(3);
    let mut first = vec![0x01, 0x01, 0xfd, 0xb2, 0x1e];
    first.extend(script_a());
    assert_eq!(
        records,
        [first, vec![0x01, 0x01, 0x00], vec![0x01, 0x01, 0x00]]
    );

    let tx = decode_alike(&shared(NetworkUpgrade::Nu9, 3).encode());
    assert_eq!(
        tx.pq_sighash_variant(),
        transparent::PqSighashVariant::Shared
    );
    let scripts: Vec<usize> = tx
        .pq_inputs()
        .iter()
        .map(|input| input.unlock_script.as_raw_bytes().len())
        .collect();
    assert_eq!(scripts, [SINGLE_KEY_SCRIPT_BYTES, 0, 0]);

    // Each input's outpoint and sequence number, then its authorization record.
    let input_bytes = |records: &[Vec<u8>]| 3 * (36 + 4) + records.concat().len();
    assert_eq!(input_bytes(&records), 7_989);
    assert_eq!(input_bytes(&individual_records(3)), 23_709);
}

/// The individual and shared authorizations of the same effects have the same
/// transaction identifier and different authorizing digests, in both decoders.
#[test]
fn individual_and_shared_forms_share_an_identifier_but_not_an_authorizing_digest() {
    let _init_guard = zakura_test::init();

    let individual = decode_alike(
        &envelope(
            NetworkUpgrade::Nu9,
            &[SEQUENCE; 3],
            &individual_records(3),
            false,
        )
        .encode(),
    );
    let shared = decode_alike(&shared(NetworkUpgrade::Nu9, 3).encode());

    assert_eq!(
        individual.pq_sighash_variant(),
        transparent::PqSighashVariant::Individual
    );
    assert_eq!(individual.hash(), shared.hash());
    assert_ne!(individual.auth_digest(), shared.auth_digest());
}

/// Every PQ record must select one variant, 0 or 1, with no associated data, and a legacy
/// input's record must select variant 0.
#[test]
fn records_that_mix_or_extend_the_variants_do_not_decode() {
    let _init_guard = zakura_test::init();

    let mut shared_then_individual = shared_records(3);
    shared_then_individual[2] = record(&INDIVIDUAL, &[]);
    let mut individual_then_shared = individual_records(3);
    individual_then_shared[1] = record(&SHARED, &script_a());
    let mut unknown_variant = shared_records(2);
    unknown_variant[1] = record(&[0x01, 0x02], &[]);
    let mut associated_data = shared_records(2);
    associated_data[1] = record(&[0x02, 0x01, 0x00], &[]);

    for (case, records) in [
        (
            "a shared record before an individual one",
            shared_then_individual,
        ),
        (
            "an individual record before a shared one",
            individual_then_shared,
        ),
        ("an unknown variant", unknown_variant),
        ("variant 1 with associated data", associated_data),
    ] {
        reject_alike(
            case,
            &envelope(
                NetworkUpgrade::Nu9,
                &[SEQUENCE; 3][..records.len()],
                &records,
                false,
            )
            .encode(),
        );
    }

    // The legacy input's record selects variant 1.
    let mut legacy_shared = shared(NetworkUpgrade::Nu9, 2);
    let auth = &mut legacy_shared.auths[0].2;
    let mut with_legacy = record(&SHARED, &[0x51]);
    with_legacy.extend_from_slice(auth);
    *auth = with_legacy;
    let effect = &mut legacy_shared.effects[0].2;
    effect[0] = 1;
    let legacy = [&[7; 36][..], &SEQUENCE.to_le_bytes()].concat();
    effect.splice(1..1, legacy);
    reject_alike(
        "a legacy record that selects variant 1",
        &legacy_shared.encode(),
    );
}

/// Returns the shared authorization condition that the transaction rules report `bytes`
/// breaking, or `Ok(())`, after both decoders accepted it.
fn broken_condition(bytes: &[u8]) -> Result<(), SharedPqError> {
    let tx = decode_alike(bytes);
    let network_upgrade = tx.network_upgrade().expect("v7 has a network upgrade");
    match tx.check_v7_transaction_rules(network_upgrade) {
        Ok(()) => Ok(()),
        Err(RuleCheckError::Rule(TransactionRuleError::SharedPqAuthorization(error))) => Err(error),
        Err(error) => panic!("an unexpected rule error: {error}"),
    }
}

/// Both decoders accept a shared authorization that breaks one of its conditions, and
/// the transaction rules reject it, naming the condition.
#[test]
fn the_conditions_of_a_shared_spend_are_transaction_rules() {
    let _init_guard = zakura_test::init();

    assert_eq!(
        broken_condition(&shared(NetworkUpgrade::Nu9, 3).encode()),
        Ok(())
    );
    assert_eq!(
        broken_condition(&shared(NetworkUpgrade::Nu8, 3).encode()),
        Err(SharedPqError::InactiveBranch(
            zcash_protocol::consensus::BranchId::Nu8
        ))
    );
    assert_eq!(
        broken_condition(
            &envelope(
                NetworkUpgrade::Nu9,
                &[SEQUENCE; 3],
                &shared_records(3),
                true
            )
            .encode()
        ),
        Err(SharedPqError::LegacyInputs)
    );
    assert_eq!(
        broken_condition(
            &envelope(
                NetworkUpgrade::Nu9,
                &[SEQUENCE, SEQUENCE, SEQUENCE - 1],
                &shared_records(3),
                false
            )
            .encode()
        ),
        Err(SharedPqError::SequenceMismatch(2))
    );

    let mut empty_first = shared_records(2);
    empty_first[0] = record(&SHARED, &[]);
    assert_eq!(
        broken_condition(
            &envelope(NetworkUpgrade::Nu9, &[SEQUENCE; 2], &empty_first, false).encode()
        ),
        Err(SharedPqError::EmptyFirstScript)
    );

    // The right length alone is insufficient. Pushing OP_1 once per byte
    // exceeds the shared stack limit before any coin lookup.
    let mut malformed = shared_records(2);
    malformed[0] = record(&SHARED, &[0x51; SINGLE_KEY_SCRIPT_BYTES]);
    assert_eq!(
        broken_condition(
            &envelope(NetworkUpgrade::Nu9, &[SEQUENCE; 2], &malformed, false).encode()
        ),
        Err(SharedPqError::MalformedFirstScript)
    );

    // A later script holding `OP_0` encodes as `01 00`, and is not empty.
    let mut op_0_later = shared_records(3);
    op_0_later[2] = record(&SHARED, &[0x00]);
    assert_eq!(
        broken_condition(
            &envelope(NetworkUpgrade::Nu9, &[SEQUENCE; 3], &op_0_later, false).encode()
        ),
        Err(SharedPqError::LaterScriptNotEmpty(2))
    );
}

/// A shared authorization requires at least two inputs, and the input count's encoding
/// changes length between 252 and 253.
#[test]
fn shared_spends_require_two_inputs_and_allow_large_consolidations() {
    let _init_guard = zakura_test::init();

    for (count, expected) in [
        (1, Err(SharedPqError::InputCount(1))),
        (2, Ok(())),
        (252, Ok(())),
        (253, Ok(())),
        (512, Ok(())),
        (513, Ok(())),
        (7_250, Ok(())),
    ] {
        assert_eq!(
            broken_condition(&shared(NetworkUpgrade::Nu9, count).encode()),
            expected,
            "{count} inputs"
        );
    }
}

/// A transaction with PQ outputs and no PQ inputs has no authorization records, so both
/// decoders read it as individually authorized.
#[test]
fn pq_outputs_without_pq_inputs_decode_as_individually_authorized() {
    let _init_guard = zakura_test::init();

    // Without inputs the bundle has no lock time and no authorizing data.
    let mut outputs_only = envelope(NetworkUpgrade::Nu9, &[], &[], false);
    outputs_only.auths.clear();
    let effect = &mut outputs_only.effects[0].2;
    effect.truncate(effect.len() - 4);
    let bytes = outputs_only.encode();
    let tx = decode_alike(&bytes);
    assert!(tx.pq_inputs().is_empty());
    assert_eq!(tx.pq_outputs().len(), 1);
    assert_eq!(
        tx.pq_sighash_variant(),
        transparent::PqSighashVariant::Individual
    );
    let common = common_read(&bytes).expect("zcash_primitives decodes the encoding");
    assert_eq!(
        common
            .pq_parts()
            .expect("the transaction has PQ parts")
            .sighash_variant(),
        transparent::PqSighashVariant::Individual
    );
}
