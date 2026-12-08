//! Chain-property cases: transactions that a consensus or mempool rule should accept or
//! reject, built for an external harness to submit.
//!
//! A case names a lock (the script its PQ coins commit to), how many coins it spends and
//! how. The harness first runs `--case NAME --address-only` for the lock's address and the
//! coins to fund, funds and confirms them, and then runs `--case NAME --coins
//! TXID:INDEX:VALUE ...` for the case's transactions. This tool never sends them: the
//! harness submits each one and compares the node's answer with what it expects, so the
//! node's error text is the harness's evidence. Keys come from `--seed`, so every run can
//! use its own keys and addresses.

use std::cell::RefCell;

use eyre::{ensure, eyre, Result};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use zakura_chain::{
    amount::{Amount, NegativeAllowed, MAX_MONEY},
    block::Height,
    parameters::{NetworkKind, NetworkUpgrade},
    serialization::ZcashSerialize,
    transaction::{v7::ValueDeltas, HashType, LockTime, Transaction},
    transparent::{
        Address, Input, OutPoint, Output, PqAddress, PqInput, PqLock, PqOutput, PqParameters,
        Script,
    },
};
use zakura_script::standard::MAX_STANDARD_PQ_SCRIPTSIG_SIZE;
use zcash_protocol::consensus::NetworkType;
use zcash_script::pq::{MAX_ARGUMENT_BYTES, OP_CHECKPQSIG, OP_CHECKPQSIGADD, OP_CHECKPQSIGVERIFY};
use zcash_transparent::pq::{output, ParameterSet};

use super::{amount, conventional_fee, push, v7, PqKey, OP_TRUE_UNLOCK, SIGHASH_ALL_BYTE};

/// `OP_NUMEQUAL`, which ends a k-of-n body by comparing the signature count with k.
const OP_NUMEQUAL: u8 = 0x9c;
/// `OP_DROP`, which a padded body uses to discard filler arguments.
const OP_DROP: u8 = 0x75;
/// The outsider key's seed offset from the case's `--seed`. A case's own keys take the
/// next 21 seeds at most, so the outsider never holds one of them.
const OUTSIDER_SEED_OFFSET: u64 = 1_000_000;
/// A pushed signature: its 7,813 bytes with the hash type byte, and a 3-byte prefix.
const SIGNATURE_PUSH_BYTES: usize = MAX_ARGUMENT_BYTES + 3;
/// The default `mempool.max_transaction_bytes`.
const MEMPOOL_MAX_TRANSACTION_BYTES: usize = 320_000;
/// The byte `Spend::Items` fills its arguments with. It is nonzero, so every item is true.
const ITEM_BYTE: u8 = 0x5a;
/// The legacy stack element limit, which PQ scripts keep for what an opcode copies, hashes,
/// compares, tests or reorders.
const OPERAND: usize = 520;
/// One byte over `OPERAND`.
const TOO_LONG: usize = OPERAND + 1;
/// A small item for the arguments an opcode reorders but the case does not size.
const SMALL: usize = 2;

/// The largest lock time that is a block height, so far above any tip that a spend using it
/// is final only if every input's sequence number is the maximum.
const FUTURE_LOCK_HEIGHT: u32 = 499_999_999;

/// A legacy P2PKH output script to a key hash nobody holds, which counts one sigop.
const P2PKH_SCRIPT: [u8; 25] = {
    let mut script = [0x11; 25];
    script[0] = 0x76;
    script[1] = 0xa9;
    script[2] = 0x14;
    script[23] = 0x88;
    script[24] = 0xac;
    script
};
/// The value of each P2PKH output a sigop case adds, well above the dust threshold.
const P2PKH_VALUE: i64 = 1_000;

/// Opcodes the PQ script rule cases use.
mod op {
    pub const OP_0: u8 = 0x00;
    pub const RESERVED: u8 = 0x50;
    pub const OP_1: u8 = 0x51;
    pub const IF: u8 = 0x63;
    pub const ENDIF: u8 = 0x68;
    pub const VERIFY: u8 = 0x69;
    pub const TOALTSTACK: u8 = 0x6b;
    pub const FROMALTSTACK: u8 = 0x6c;
    pub const TWO_DROP: u8 = 0x6d;
    pub const TWO_DUP: u8 = 0x6e;
    pub const THREE_DUP: u8 = 0x6f;
    pub const TWO_OVER: u8 = 0x70;
    pub const TWO_ROT: u8 = 0x71;
    pub const TWO_SWAP: u8 = 0x72;
    pub const IFDUP: u8 = 0x73;
    pub const DROP: u8 = 0x75;
    pub const DUP: u8 = 0x76;
    pub const OVER: u8 = 0x78;
    pub const PICK: u8 = 0x79;
    pub const ROLL: u8 = 0x7a;
    pub const ROT: u8 = 0x7b;
    pub const SWAP: u8 = 0x7c;
    pub const TUCK: u8 = 0x7d;
    pub const SIZE: u8 = 0x82;
    pub const EQUAL: u8 = 0x87;
    pub const EQUALVERIFY: u8 = 0x88;
    pub const RIPEMD160: u8 = 0xa6;
    pub const SHA1: u8 = 0xa7;
    pub const SHA256: u8 = 0xa8;
    pub const HASH160: u8 = 0xa9;
    pub const HASH256: u8 = 0xaa;
    pub const CHECKSIG: u8 = 0xac;
    pub const CHECKSIGVERIFY: u8 = 0xad;
    pub const CHECKMULTISIG: u8 = 0xae;
    pub const CHECKMULTISIGVERIFY: u8 = 0xaf;
}

/// A body that holds `opcode` in a branch that never runs, then leaves `1`. A refused opcode
/// fails the spend wherever it appears, executed or not.
const fn unexecuted(opcode: u8) -> [u8; 5] {
    [op::OP_0, op::IF, opcode, op::ENDIF, op::OP_1]
}

const REFUSED_RIPEMD160: [u8; 5] = unexecuted(op::RIPEMD160);
const REFUSED_SHA1: [u8; 5] = unexecuted(op::SHA1);
const REFUSED_HASH160: [u8; 5] = unexecuted(op::HASH160);
const REFUSED_2DUP: [u8; 5] = unexecuted(op::TWO_DUP);
const REFUSED_3DUP: [u8; 5] = unexecuted(op::THREE_DUP);
const REFUSED_OVER: [u8; 5] = unexecuted(op::OVER);
const REFUSED_2OVER: [u8; 5] = unexecuted(op::TWO_OVER);
const REFUSED_PICK: [u8; 5] = unexecuted(op::PICK);
const REFUSED_TUCK: [u8; 5] = unexecuted(op::TUCK);
const REFUSED_CHECKSIG: [u8; 5] = unexecuted(op::CHECKSIG);
const REFUSED_CHECKSIGVERIFY: [u8; 5] = unexecuted(op::CHECKSIGVERIFY);
const REFUSED_CHECKMULTISIG: [u8; 5] = unexecuted(op::CHECKMULTISIG);
const REFUSED_CHECKMULTISIGVERIFY: [u8; 5] = unexecuted(op::CHECKMULTISIGVERIFY);

/// A body that pushes bytes equal to refused, reserved and checking opcodes as data, then
/// drops them and leaves `1`. Pushed data is never an opcode.
const OPCODE_BYTES_IN_DATA: [u8; 13] = [
    0x0a,
    op::RESERVED,
    op::TWO_DUP,
    op::THREE_DUP,
    op::RIPEMD160,
    op::HASH160,
    op::CHECKSIG,
    op::CHECKMULTISIG,
    OP_CHECKPQSIG,
    OP_CHECKPQSIGVERIFY,
    OP_CHECKPQSIGADD,
    op::DROP,
    op::OP_1,
];

/// Empty arguments, which a spend pushes as `OP_0`: with the body, 1,000 and 1,001 pushes.
const EMPTY_999: [usize; 999] = [0; 999];
const EMPTY_1000: [usize; 1000] = [0; 1000];

/// A case whose keyless body `body` runs on argument items of `items` bytes, slot 1 first.
const fn script_case(name: &'static str, body: &'static [u8], items: &'static [usize]) -> Case {
    case(name, Lock::Script(body), Spend::Items(items))
}

/// The script a case's PQ coins commit to.
#[derive(Clone, Copy)]
enum Lock {
    /// One Bonsai key: `<pk> CHECKPQSIG`.
    Single,
    /// A k-of-n threshold over Bonsai keys:
    /// `<pk1> CHECKPQSIG <pk2> CHECKPQSIGADD ... <pkn> CHECKPQSIGADD <k> NUMEQUAL`.
    Multi { k: u8, n: u8 },
    /// One Bonsai key behind `drops` `OP_DROP`s, so a spend carries `drops` filler
    /// arguments before its signature. Filler sizes set the input script's exact size.
    Padded { drops: usize },
    /// A keyless body of these script bytes, for the PQ script rules on opcodes.
    Script(&'static [u8]),
    /// No PQ lock: the case spends a legacy `OP_TRUE` coin the harness names.
    None,
}

/// How a case spends its coins.
#[derive(Clone, Copy)]
enum Spend {
    /// Correct signatures in the key slots `signers` (1-based); empty items in the rest.
    Signed { signers: &'static [u8] },
    /// As `Signed`, but slot `slot` carries a signature by a key outside the lock.
    OutsiderSigns { signers: &'static [u8], slot: u8 },
    /// As `Signed`, with two slots' signatures swapped.
    Swapped {
        signers: &'static [u8],
        a: u8,
        b: u8,
    },
    /// A correct signature with one byte flipped.
    Corrupted,
    /// A correct signature missing its last byte.
    Truncated,
    /// A correct signature followed by a hash type other than `SIGHASH_ALL`.
    HashType(u8),
    /// A signature of a different message than the input's digest.
    WrongDigest,
    /// A correct signature by another key, with that key's body, which the coin does not
    /// commit to.
    WrongBody,
    /// Two correct spends of the same coin that differ in fee.
    Twice,
    /// A correct spend paying one zatoshi less than the conventional fee.
    LowFee,
    /// A correct spend whose transparent and fee deltas are off by these zatoshis.
    DeltaOffsets { transparent: i64, fee: i64 },
    /// A spend whose outputs exceed its coins by this many zatoshis, with deltas that say
    /// the transaction collects them as fee.
    ClaimsFee(i64),
    /// A correct spend that also creates a PQ output of this many zatoshis.
    PqOutputValue(i64),
    /// A legacy input that names the PQ coin.
    LegacyInputSpendsPq,
    /// A v5 transaction whose legacy input names the PQ coin.
    V5SpendsPq,
    /// A correct spend whose PQ coin is also named by a legacy input.
    SameCoinBothKinds,
    /// A correct signature made with another network's signing context.
    OtherNetwork,
    /// A corrupted spend, then the correct spend with the same effects and so the same ID.
    WitnessRetry,
    /// Two coins, with input 0's correct signature reused for input 1.
    ReusedSignature,
    /// A correct spend with these bytes before the input script's first push.
    InputPrefix(&'static [u8]),
    /// A padded spend whose one signature argument is the byte `0x01`, in an input script
    /// exactly this many bytes long.
    ShortSignature { input_bytes: usize },
    /// A correct spend that also pays this many legacy P2PKH outputs.
    SigopOutputs(usize),
    /// A PQ input that names the funding transaction's legacy change.
    PqInputSpendsLegacy,
    /// One input whose script is exactly this many bytes.
    InputScriptBytes(usize),
    /// Every coin spent, with the whole transaction exactly this many bytes.
    TransactionBytes(usize),
    /// Arguments of these lengths, slot 1 (the top of the stack) first, each filled with
    /// `ITEM_BYTE`, for a `Lock::Script` body.
    Items(&'static [usize]),
    /// A correct spend with its PQ input listed twice.
    RepeatedInput,
    /// A correct spend that also creates two PQ outputs of `MAX_MONEY` each.
    OutputsOverMaxMoney,
    /// A correct spend that also creates one PQ output, so that with the legacy output the
    /// outputs are worth one zatoshi over `MAX_MONEY`, while each list is within it.
    MixedOverMaxMoney,
    /// Two coins: input 1 signed correctly, input 0 signed over the spent coins with coin
    /// 1's value one zatoshi higher, so only its commitment to the other coin is wrong.
    OtherCoinValue,
    /// The legacy `OP_TRUE` coin the harness names, spent to the miner.
    OpTrue,
    /// A correct spend with lock time `FUTURE_LOCK_HEIGHT` and every PQ input's sequence
    /// number set to `sequence`.
    LockTime { sequence: u32 },
    /// As `LockTime`, with the lock height given by `--lock-height`.
    LockAt { sequence: u32 },
    /// A correct spend of the case's PQ coin together with a legacy `OP_TRUE` coin, which
    /// the harness names as one more `--coins` entry after the case's own.
    WithLegacyCoin,
}

/// A named case: the lock its coins commit to, how many it spends and how.
struct Case {
    name: &'static str,
    lock: Lock,
    coins: u32,
    /// Each coin's value, enough for the case's conventional fee.
    value: i64,
    spend: Spend,
}

const fn case(name: &'static str, lock: Lock, spend: Spend) -> Case {
    Case {
        name,
        lock,
        coins: 1,
        value: 1_000_000,
        spend,
    }
}

const SLOTS_15: [u8; 15] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
const SLOTS_16: [u8; 16] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
const SLOTS_20: [u8; 20] = [
    1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20,
];
const SLOTS_21: [u8; 21] = [
    1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
];
const TWO_OF_THREE: Lock = Lock::Multi { k: 2, n: 3 };

/// Every case. Their expected outcomes live in the harness's property catalog.
const CASES: &[Case] = &[
    case(
        "single-valid",
        Lock::Single,
        Spend::Signed { signers: &[1] },
    ),
    case(
        "single-outsider-signs",
        Lock::Single,
        Spend::OutsiderSigns {
            signers: &[1],
            slot: 1,
        },
    ),
    case("single-corrupted-sig", Lock::Single, Spend::Corrupted),
    case("single-truncated-sig", Lock::Single, Spend::Truncated),
    case("single-sighash-none", Lock::Single, Spend::HashType(0x02)),
    case(
        "single-empty-sig",
        Lock::Single,
        Spend::Signed { signers: &[] },
    ),
    case("single-wrong-digest", Lock::Single, Spend::WrongDigest),
    case("single-wrong-body", Lock::Single, Spend::WrongBody),
    case("double-spend", Lock::Single, Spend::Twice),
    case("low-fee", Lock::Single, Spend::LowFee),
    case(
        "fee-mismatch",
        Lock::Single,
        Spend::DeltaOffsets {
            transparent: 1,
            fee: -1,
        },
    ),
    case(
        "fee-understated",
        Lock::Single,
        Spend::DeltaOffsets {
            transparent: -1,
            fee: 1,
        },
    ),
    case(
        "deltas-unbalanced",
        Lock::Single,
        Spend::DeltaOffsets {
            transparent: 0,
            fee: 1,
        },
    ),
    case("fee-delta-positive", Lock::Single, Spend::ClaimsFee(1_000)),
    case("pq-output-dust", Lock::Single, Spend::PqOutputValue(56)),
    case("pq-output-min", Lock::Single, Spend::PqOutputValue(57)),
    case(
        "legacy-input-spends-pq",
        Lock::Single,
        Spend::LegacyInputSpendsPq,
    ),
    case(
        "pq-input-spends-legacy",
        Lock::Single,
        Spend::PqInputSpendsLegacy,
    ),
    case("v5-spends-pq", Lock::Single, Spend::V5SpendsPq),
    case(
        "same-coin-legacy-and-pq",
        Lock::Single,
        Spend::SameCoinBothKinds,
    ),
    case("single-other-network", Lock::Single, Spend::OtherNetwork),
    case("witness-retry", Lock::Single, Spend::WitnessRetry),
    Case {
        coins: 2,
        ..case("pq-reused-signature", Lock::Single, Spend::ReusedSignature)
    },
    case(
        "input-op-reserved",
        Lock::Single,
        Spend::InputPrefix(&[op::RESERVED]),
    ),
    // A signature byte charges a check before its length is read, so the floor binds.
    case(
        "budget-floor-under",
        Lock::Padded { drops: 1 },
        Spend::ShortSignature { input_bytes: 7_811 },
    ),
    case(
        "budget-floor-at",
        Lock::Padded { drops: 1 },
        Spend::ShortSignature { input_bytes: 7_812 },
    ),
    // 4,000 P2PKH outputs of one sigop each, plus the single-key input's one check. The
    // coin pays their 4,000,000 zats and the fee for about 4,000 actions, 1,600,400 zats.
    Case {
        value: 6_000_000,
        ..case("sigops-4001", Lock::Single, Spend::SigopOutputs(4_000))
    },
    case(
        "multi-2of3-valid",
        TWO_OF_THREE,
        Spend::Signed { signers: &[1, 2] },
    ),
    case(
        "multi-2of3-keys-1-3",
        TWO_OF_THREE,
        Spend::Signed { signers: &[1, 3] },
    ),
    case(
        "multi-2of3-one-sig",
        TWO_OF_THREE,
        Spend::Signed { signers: &[1] },
    ),
    case(
        "multi-2of3-three-sigs",
        TWO_OF_THREE,
        Spend::Signed {
            signers: &[1, 2, 3],
        },
    ),
    case(
        "multi-2of3-outsider-third",
        TWO_OF_THREE,
        Spend::OutsiderSigns {
            signers: &[1, 2, 3],
            slot: 3,
        },
    ),
    case(
        "multi-2of3-swapped",
        TWO_OF_THREE,
        Spend::Swapped {
            signers: &[1, 2],
            a: 1,
            b: 2,
        },
    ),
    case(
        "multi-15of15-valid",
        Lock::Multi { k: 15, n: 15 },
        Spend::Signed { signers: &SLOTS_15 },
    ),
    case(
        "multi-16of16-valid",
        Lock::Multi { k: 16, n: 16 },
        Spend::Signed { signers: &SLOTS_16 },
    ),
    // Every check an input may run, then one more.
    case(
        "multi-20of20-valid",
        Lock::Multi { k: 20, n: 20 },
        Spend::Signed { signers: &SLOTS_20 },
    ),
    Case {
        coins: 2,
        ..case(
            "multi-20of20-two-inputs",
            Lock::Multi { k: 20, n: 20 },
            Spend::Signed { signers: &SLOTS_20 },
        )
    },
    case(
        "multi-21of21-too-many-checks",
        Lock::Multi { k: 21, n: 21 },
        Spend::Signed { signers: &SLOTS_21 },
    ),
    // More keys than the 20 checks an input may run, but only signatures are charged.
    case(
        "multi-2of21-valid",
        Lock::Multi { k: 2, n: 21 },
        Spend::Signed { signers: &[1, 2] },
    ),
    // 200 checking opcodes and NUMEQUAL are the 201 operations a body may run; a 201st key
    // goes one over, though only two signatures are checked.
    case(
        "multi-2of200-valid",
        Lock::Multi { k: 2, n: 200 },
        Spend::Signed { signers: &[1, 2] },
    ),
    case(
        "multi-2of201-too-many-ops",
        Lock::Multi { k: 2, n: 201 },
        Spend::Signed { signers: &[1, 2] },
    ),
    // Fillers hold at most a signature's bytes, so reaching the standard size takes 21.
    case(
        "input-script-standard-max",
        Lock::Padded { drops: 21 },
        Spend::InputScriptBytes(MAX_STANDARD_PQ_SCRIPTSIG_SIZE),
    ),
    case(
        "input-script-standard-over",
        Lock::Padded { drops: 21 },
        Spend::InputScriptBytes(MAX_STANDARD_PQ_SCRIPTSIG_SIZE + 1),
    ),
    Case {
        name: "tx-mempool-max",
        lock: Lock::Padded { drops: 20 },
        coins: 2,
        value: 1_000_000,
        spend: Spend::TransactionBytes(MEMPOOL_MAX_TRANSACTION_BYTES),
    },
    Case {
        name: "tx-mempool-over",
        lock: Lock::Padded { drops: 20 },
        coins: 2,
        value: 1_000_000,
        spend: Spend::TransactionBytes(MEMPOOL_MAX_TRANSACTION_BYTES + 1),
    },
    Case {
        name: "op-true-spend",
        lock: Lock::None,
        coins: 0,
        value: 0,
        spend: Spend::OpTrue,
    },
    // A PQ signature commits to every spent PQ coin, not only its own.
    Case {
        coins: 2,
        ..case("other-coin-value", Lock::Single, Spend::OtherCoinValue)
    },
    case("pq-input-repeated", Lock::Single, Spend::RepeatedInput),
    case("mixed-legacy-and-pq", Lock::Single, Spend::WithLegacyCoin),
    // A PQ input's sequence number decides finality like a legacy input's.
    case(
        "locktime-pq-nonfinal",
        Lock::Single,
        Spend::LockTime {
            sequence: u32::MAX - 1,
        },
    ),
    case(
        "locktime-pq-final",
        Lock::Single,
        Spend::LockTime { sequence: u32::MAX },
    ),
    case(
        "locktime-at-height",
        Lock::Single,
        Spend::LockAt {
            sequence: u32::MAX - 1,
        },
    ),
    case(
        "pq-outputs-over-max-money",
        Lock::Single,
        Spend::OutputsOverMaxMoney,
    ),
    case(
        "mixed-outputs-over-max-money",
        Lock::Single,
        Spend::MixedOverMaxMoney,
    ),
    script_case("opcode-bytes-in-data", &OPCODE_BYTES_IN_DATA, &[]),
    // With the body, 1,000 pushes leave 999 items and fail only on the clean stack rule;
    // 1,001 pushes are one over.
    script_case("pushes-1000", &[op::DROP, op::OP_1], &EMPTY_999),
    script_case("pushes-1001", &[op::DROP, op::OP_1], &EMPTY_1000),
    // 999 items, one moved to the alternate stack, then one or two more pushed: 1,000 and
    // 1,001 items on the two stacks together.
    script_case("stack-depth-1000", &[op::TOALTSTACK, op::OP_1], &EMPTY_999),
    script_case(
        "stack-depth-1001",
        &[op::TOALTSTACK, op::OP_1, op::OP_1],
        &EMPTY_999,
    ),
    // A signature-sized argument moves through the alternate stack, has its size read, and
    // is left as the spend's one true item.
    script_case(
        "large-arg-permitted-ops",
        &[op::TOALTSTACK, op::FROMALTSTACK, op::SIZE, op::DROP],
        &[MAX_ARGUMENT_BYTES],
    ),
    // Refused anywhere in a PQ script, even in a branch that never runs.
    script_case("refused-ripemd160", &REFUSED_RIPEMD160, &[]),
    script_case("refused-sha1", &REFUSED_SHA1, &[]),
    script_case("refused-hash160", &REFUSED_HASH160, &[]),
    script_case("refused-2dup", &REFUSED_2DUP, &[]),
    script_case("refused-3dup", &REFUSED_3DUP, &[]),
    script_case("refused-over", &REFUSED_OVER, &[]),
    script_case("refused-2over", &REFUSED_2OVER, &[]),
    script_case("refused-pick", &REFUSED_PICK, &[]),
    script_case("refused-tuck", &REFUSED_TUCK, &[]),
    script_case("refused-checksig", &REFUSED_CHECKSIG, &[]),
    script_case("refused-checksigverify", &REFUSED_CHECKSIGVERIFY, &[]),
    script_case("refused-checkmultisig", &REFUSED_CHECKMULTISIG, &[]),
    script_case(
        "refused-checkmultisigverify",
        &REFUSED_CHECKMULTISIGVERIFY,
        &[],
    ),
    // Each body leaves one true item, so a spend fails only on the item size it is given.
    script_case("dup-520", &[op::DUP, op::DROP], &[OPERAND]),
    script_case("dup-521", &[op::DUP, op::DROP], &[TOO_LONG]),
    script_case("ifdup-520", &[op::IFDUP, op::DROP], &[OPERAND]),
    script_case("ifdup-521", &[op::IFDUP, op::DROP], &[TOO_LONG]),
    script_case("sha256-520", &[op::SHA256, op::DROP, op::OP_1], &[OPERAND]),
    script_case("sha256-521", &[op::SHA256, op::DROP, op::OP_1], &[TOO_LONG]),
    script_case(
        "hash256-520",
        &[op::HASH256, op::DROP, op::OP_1],
        &[OPERAND],
    ),
    script_case(
        "hash256-521",
        &[op::HASH256, op::DROP, op::OP_1],
        &[TOO_LONG],
    ),
    script_case(
        "equal-520",
        &[op::EQUAL, op::DROP, op::OP_1],
        &[OPERAND, OPERAND],
    ),
    script_case(
        "equal-521",
        &[op::EQUAL, op::DROP, op::OP_1],
        &[TOO_LONG, TOO_LONG],
    ),
    script_case(
        "equalverify-520",
        &[op::EQUALVERIFY, op::OP_1],
        &[OPERAND, OPERAND],
    ),
    script_case(
        "equalverify-521",
        &[op::EQUALVERIFY, op::OP_1],
        &[TOO_LONG, TOO_LONG],
    ),
    script_case("verify-520", &[op::VERIFY, op::OP_1], &[OPERAND]),
    script_case("verify-521", &[op::VERIFY, op::OP_1], &[TOO_LONG]),
    script_case("swap-520", &[op::SWAP, op::DROP], &[SMALL, OPERAND]),
    script_case("swap-521", &[op::SWAP, op::DROP], &[SMALL, TOO_LONG]),
    script_case(
        "rot-520",
        &[op::ROT, op::TWO_DROP],
        &[SMALL, SMALL, OPERAND],
    ),
    script_case(
        "rot-521",
        &[op::ROT, op::TWO_DROP],
        &[SMALL, SMALL, TOO_LONG],
    ),
    script_case(
        "2swap-520",
        &[op::TWO_SWAP, op::TWO_DROP, op::DROP],
        &[SMALL, SMALL, SMALL, OPERAND],
    ),
    script_case(
        "2swap-521",
        &[op::TWO_SWAP, op::TWO_DROP, op::DROP],
        &[SMALL, SMALL, SMALL, TOO_LONG],
    ),
    script_case(
        "2rot-520",
        &[op::TWO_ROT, op::TWO_DROP, op::TWO_DROP, op::DROP],
        &[SMALL, SMALL, SMALL, SMALL, SMALL, OPERAND],
    ),
    script_case(
        "2rot-521",
        &[op::TWO_ROT, op::TWO_DROP, op::TWO_DROP, op::DROP],
        &[SMALL, SMALL, SMALL, SMALL, SMALL, TOO_LONG],
    ),
    // `1 ROLL` lifts the item under the top one, so it moves both.
    script_case(
        "roll-520",
        &[op::OP_1, op::ROLL, op::DROP],
        &[SMALL, OPERAND],
    ),
    script_case(
        "roll-521",
        &[op::OP_1, op::ROLL, op::DROP],
        &[SMALL, TOO_LONG],
    ),
];

/// Prints every case name as a JSON array.
pub fn list() {
    let names: Vec<&str> = CASES.iter().map(|case| case.name).collect();
    println!("{}", json!({ "cases": names }));
}

/// Prints the PQ address on `network` that case `name`'s coins must be paid to, for keys
/// from `seed`, with how many coins of what value to fund.
pub fn address(name: &str, seed: u64, network: NetworkKind) -> Result<()> {
    let case = find(name)?;
    let address = match case.lock {
        Lock::None => Value::Null,
        lock => {
            let lock = lock_for(&body(lock, seed)?)?;
            json!(PqAddress::new(network, lock).to_string())
        }
    };
    println!(
        "{}",
        json!({ "case": name, "address": address, "coins": case.coins, "value": case.value })
    );
    Ok(())
}

/// Prints case `name`'s transactions for `network`, which spend `coins` (as
/// `(outpoint, value)`) and pay the rest to `miner`. `lock_height` is the lock time of a
/// case that takes one.
pub fn build(
    name: &str,
    seed: u64,
    coins: &[(OutPoint, i64)],
    miner: &Address,
    network: NetworkKind,
    lock_height: Option<u32>,
) -> Result<()> {
    let case = find(name)?;
    let pq_coins = usize::try_from(case.coins)?;
    let legacy_coins = usize::from(matches!(case.spend, Spend::WithLegacyCoin));
    let wanted = (pq_coins + legacy_coins).max(1);
    ensure!(
        coins.len() == wanted,
        "case {name} spends {wanted} coins, got {}",
        coins.len()
    );
    if let Spend::OpTrue = case.spend {
        let (outpoint, value) = coins[0];
        let tx = op_true_spend(outpoint, value, miner)?;
        return print_txs(name, vec![("spend", tx)]);
    }
    let body = body(case.lock, seed)?;
    let lock = lock_for(&body)?;
    let (coins, legacy) = coins.split_at(pq_coins);
    let spent = coins
        .iter()
        .map(|(_, value)| {
            Ok(PqOutput {
                value: amount(*value)?,
                lock,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let keys = keys(case.lock, seed);
    let builder = Builder {
        coins,
        spent,
        body: &body,
        keys: &keys,
        outsider: PqKey::from_seed(seed.wrapping_add(OUTSIDER_SEED_OFFSET)),
        miner,
        context: output::signing_context(network_type(network), ParameterSet::Bonsai),
        other_context: output::signing_context(
            match network {
                NetworkKind::Mainnet => NetworkType::Test,
                NetworkKind::Testnet | NetworkKind::Regtest => NetworkType::Main,
            },
            ParameterSet::Bonsai,
        ),
        lock_height,
    };

    let txs = match case.spend {
        Spend::Twice => {
            let first = builder.signed(&[1], 0)?;
            // The second spend pays more fee, so its bytes differ from the first's.
            let second = builder.signed(&[1], 1_000)?;
            vec![("first", first), ("second", second)]
        }
        Spend::WitnessRetry => {
            let bad = builder.spend(case, Spend::Corrupted)?;
            let good = builder.signed(&[1], 0)?;
            vec![("bad", bad), ("good", good)]
        }
        Spend::LegacyInputSpendsPq => vec![("spend", builder.legacy_input_spends_pq()?)],
        Spend::V5SpendsPq => vec![("spend", builder.v5_spends_pq()?)],
        Spend::PqInputSpendsLegacy => vec![("spend", builder.pq_input_spends_legacy()?)],
        Spend::WithLegacyCoin => vec![("spend", builder.with_legacy_coin(legacy[0])?)],
        Spend::TransactionBytes(size) => vec![("spend", builder.transaction_bytes(case, size)?)],
        spend => vec![("spend", builder.spend(case, spend)?)],
    };
    print_txs(name, txs)
}

fn print_txs(name: &str, txs: Vec<(&str, Transaction)>) -> Result<()> {
    let txs: Vec<Value> = txs
        .into_iter()
        .map(|(label, tx)| describe(label, &tx))
        .collect::<Result<_>>()?;
    println!("{}", json!({ "case": name, "txs": txs }));
    Ok(())
}

fn find(name: &str) -> Result<&'static Case> {
    CASES
        .iter()
        .find(|case| case.name == name)
        .ok_or_else(|| eyre!("unknown case {name}; run with --case list"))
}

/// The keys a lock uses, from consecutive seeds starting at `seed`.
fn keys(lock: Lock, seed: u64) -> Vec<PqKey> {
    let n = match lock {
        Lock::None | Lock::Script(_) => 0,
        Lock::Single | Lock::Padded { .. } => 1,
        Lock::Multi { n, .. } => u64::from(n),
    };
    (0..n)
        .map(|i| PqKey::from_seed(seed.wrapping_add(i)))
        .collect()
}

/// The script a lock's coins commit to.
fn body(lock: Lock, seed: u64) -> Result<Vec<u8>> {
    let keys = keys(lock, seed);
    let mut body = Vec::new();
    match lock {
        Lock::None => return Err(eyre!("this case has no PQ lock")),
        Lock::Script(script) => body.extend(script),
        Lock::Single => single_body(&mut body, &keys[0]),
        Lock::Padded { drops } => {
            body.extend(std::iter::repeat_n(OP_DROP, drops));
            single_body(&mut body, &keys[0]);
        }
        Lock::Multi { k, n } => {
            ensure!(
                (1..=127).contains(&k) && k <= n,
                "unsupported threshold {k}-of-{n}"
            );
            for (i, key) in keys.iter().enumerate() {
                body.extend(push(&key.public_key()));
                body.push(if i == 0 {
                    OP_CHECKPQSIG
                } else {
                    OP_CHECKPQSIGADD
                });
            }
            // OP_1 to OP_16 push the numbers 1 to 16, and a one-byte push the rest up to 127.
            if k <= 16 {
                body.push(0x50 + k);
            } else {
                body.extend([1, k]);
            }
            body.push(OP_NUMEQUAL);
        }
    }
    Ok(body)
}

/// Appends the canonical single-key body, `<pk> CHECKPQSIG`.
fn single_body(body: &mut Vec<u8>, key: &PqKey) {
    body.extend(push(&key.public_key()));
    body.push(OP_CHECKPQSIG);
}

/// The Bonsai lock that commits to `body`: its SHA-256 hash. It hashes the body itself,
/// because `PqOutput::committing_to` refuses a body that holds a refused opcode, and the
/// cases for those rules need a coin committed to one.
fn lock_for(body: &[u8]) -> Result<PqLock> {
    // `push` carries two bytes or more, and a spend pushes its body.
    ensure!(body.len() >= 2, "the case's body is shorter than two bytes");
    ensure!(
        body.len() <= zcash_script::pq::MAX_BODY_BYTES,
        "the case's body is {} bytes, over the body limit",
        body.len()
    );
    Ok(PqLock {
        parameters: PqParameters::Bonsai,
        commitment: Sha256::digest(body).into(),
    })
}

/// Builds one case's transactions around its coins.
struct Builder<'a> {
    coins: &'a [(OutPoint, i64)],
    spent: Vec<PqOutput>,
    body: &'a [u8],
    keys: &'a [PqKey],
    /// A key the lock doesn't use, for spends signed by someone else.
    outsider: PqKey,
    miner: &'a Address,
    /// The PQ signing context of the network the case is built for.
    context: &'static [u8],
    /// Another network's PQ signing context.
    other_context: &'static [u8],
    /// The `--lock-height` the harness gave, if any.
    lock_height: Option<u32>,
}

/// Turns input `index`'s signature digest into its arguments, slot 1 (the top of the
/// stack) first.
type MakeArgs<'f> = dyn Fn(usize, &[u8]) -> Result<Vec<Vec<u8>>> + 'f;
/// Adjusts the unsigned transaction before it is signed.
type Edit<'f> = dyn Fn(&mut Transaction) -> Result<()> + 'f;

fn no_edit(_: &mut Transaction) -> Result<()> {
    Ok(())
}

impl Builder<'_> {
    fn spend(&self, case: &Case, spend: Spend) -> Result<Transaction> {
        match spend {
            Spend::Signed { signers } => self.signed(signers, 0),
            Spend::OutsiderSigns { signers, slot } => {
                self.finish(self.body, 0, &no_edit, &|_, d| {
                    let mut args = self.arguments(signers, d)?;
                    args[usize::from(slot - 1)] = self.signed_arg(&self.outsider, d)?;
                    Ok(args)
                })
            }
            Spend::Swapped { signers, a, b } => self.finish(self.body, 0, &no_edit, &|_, d| {
                let mut args = self.arguments(signers, d)?;
                args.swap(usize::from(a - 1), usize::from(b - 1));
                Ok(args)
            }),
            Spend::Corrupted => self.finish(self.body, 0, &no_edit, &|_, d| {
                let mut args = self.arguments(&[1], d)?;
                args[0][100] ^= 0x01;
                Ok(args)
            }),
            Spend::Truncated => self.finish(self.body, 0, &no_edit, &|_, d| {
                // Drop the signature's last byte and keep the hash type byte.
                let mut args = self.arguments(&[1], d)?;
                let hash_type = args[0].pop().expect("a signed argument is not empty");
                args[0].pop();
                args[0].push(hash_type);
                Ok(args)
            }),
            Spend::HashType(byte) => self.finish(self.body, 0, &no_edit, &|_, d| {
                let mut args = self.arguments(&[1], d)?;
                *args[0].last_mut().expect("a signed argument is not empty") = byte;
                Ok(args)
            }),
            Spend::WrongDigest => self.finish(self.body, 0, &no_edit, &|_, d| {
                // A correct signature of this digest with its last bit flipped.
                let mut other = d.to_vec();
                *other.last_mut().expect("a digest is not empty") ^= 0x01;
                Ok(vec![self.signed_arg(&self.keys[0], &other)?])
            }),
            Spend::WrongBody => {
                let mut other_body = Vec::new();
                single_body(&mut other_body, &self.outsider);
                self.finish(&other_body, 0, &no_edit, &|_, d| {
                    Ok(vec![self.signed_arg(&self.outsider, d)?])
                })
            }
            Spend::LowFee => self.signed(&[1], -1),
            Spend::DeltaOffsets { transparent, fee } => {
                let offset = move |tx: &mut Transaction| -> Result<()> {
                    if let Transaction::V7 { v7_fields, .. } = tx {
                        let paid = -i64::from(v7_fields.value_deltas.fee);
                        v7_fields.value_deltas = ValueDeltas {
                            transparent: Amount::<NegativeAllowed>::try_from(paid + transparent)?,
                            fee: Amount::<NegativeAllowed>::try_from(fee - paid)?,
                            ..ValueDeltas::default()
                        };
                    }
                    Ok(())
                };
                self.finish(self.body, 0, &offset, &|_, d| self.arguments(&[1], d))
            }
            Spend::ClaimsFee(claimed) => {
                let claim = move |tx: &mut Transaction| -> Result<()> {
                    if let Transaction::V7 {
                        v7_fields, outputs, ..
                    } = tx
                    {
                        let paid = -i64::from(v7_fields.value_deltas.fee);
                        let value = i64::from(outputs[0].value) + paid + claimed;
                        outputs[0] = Output::new(amount(value)?, outputs[0].lock_script.clone());
                        v7_fields.value_deltas = ValueDeltas {
                            transparent: Amount::<NegativeAllowed>::try_from(-claimed)?,
                            fee: Amount::<NegativeAllowed>::try_from(claimed)?,
                            ..ValueDeltas::default()
                        };
                    }
                    Ok(())
                };
                self.finish(self.body, 0, &claim, &|_, d| self.arguments(&[1], d))
            }
            Spend::OtherNetwork => self.finish(self.body, 0, &no_edit, &|_, d| {
                let mut signature = self.keys[0].sign(d, self.other_context)?;
                signature.push(SIGHASH_ALL_BYTE);
                Ok(vec![signature])
            }),
            Spend::ReusedSignature => {
                let first = RefCell::new(None);
                self.finish(self.body, 0, &no_edit, &|index, d| {
                    if index == 0 {
                        let args = self.arguments(&[1], d)?;
                        *first.borrow_mut() = Some(args.clone());
                        Ok(args)
                    } else {
                        first
                            .borrow()
                            .clone()
                            .ok_or_else(|| eyre!("input 0 is signed first"))
                    }
                })
            }
            Spend::InputPrefix(prefix) => {
                let mut tx = self.signed(&[1], 0)?;
                if let Transaction::V7 { v7_fields, .. } = &mut tx {
                    let input = &mut v7_fields.pq_inputs[0];
                    let script = [prefix, input.unlock_script.as_raw_bytes()].concat();
                    input.unlock_script = Script::new(&script);
                }
                Ok(tx)
            }
            Spend::SameCoinBothKinds => {
                // The repeat is checked before any script, so the legacy input needs no
                // signature and the PQ one need not commit to it.
                let mut tx = self.signed(&[1], 0)?;
                if let Transaction::V7 { inputs, .. } = &mut tx {
                    inputs.push(Input::PrevOut {
                        outpoint: self.coins[0].0,
                        unlock_script: Script::new(&OP_TRUE_UNLOCK),
                        sequence: u32::MAX,
                    });
                }
                Ok(tx)
            }
            Spend::ShortSignature { input_bytes } => {
                // `unlock` pushes the one-byte signature as `OP_1`.
                let fixed = 1 + push(self.body).len();
                let filler = input_bytes
                    .checked_sub(fixed)
                    .filter(|size| is_push_size(*size))
                    .ok_or_else(|| eyre!("no minimal filler makes {input_bytes} bytes"))?;
                self.finish(self.body, 0, &no_edit, &|_, _| {
                    Ok(vec![
                        vec![ITEM_BYTE; data_bytes(filler)],
                        vec![SIGHASH_ALL_BYTE],
                    ])
                })
            }
            Spend::SigopOutputs(count) => {
                let add_outputs = move |tx: &mut Transaction| -> Result<()> {
                    if let Transaction::V7 { outputs, .. } = tx {
                        let paid =
                            i64::from(outputs[0].value) - P2PKH_VALUE * i64::try_from(count)?;
                        outputs[0] = Output::new(amount(paid)?, outputs[0].lock_script.clone());
                        for _ in 0..count {
                            outputs.push(Output::new(
                                amount(P2PKH_VALUE)?,
                                Script::new(&P2PKH_SCRIPT),
                            ));
                        }
                    }
                    Ok(())
                };
                self.finish(self.body, 0, &add_outputs, &|_, d| self.arguments(&[1], d))
            }
            Spend::MixedOverMaxMoney => {
                let lock = self.spent[0].lock;
                let add_output = move |tx: &mut Transaction| -> Result<()> {
                    if let Transaction::V7 {
                        v7_fields, outputs, ..
                    } = tx
                    {
                        let legacy = i64::from(outputs[0].value);
                        v7_fields.pq_outputs.push(PqOutput {
                            value: amount(MAX_MONEY - legacy + 1)?,
                            lock,
                        });
                    }
                    Ok(())
                };
                self.finish(self.body, 0, &add_output, &|_, d| self.arguments(&[1], d))
            }
            Spend::PqOutputValue(value) => {
                let lock = self.spent[0].lock;
                let add_output = move |tx: &mut Transaction| -> Result<()> {
                    if let Transaction::V7 {
                        v7_fields, outputs, ..
                    } = tx
                    {
                        v7_fields.pq_outputs.push(PqOutput {
                            value: amount(value)?,
                            lock,
                        });
                        // Keep the fee: the PQ output's value comes out of the miner's.
                        let paid = i64::from(outputs[0].value) - value;
                        outputs[0] = Output::new(amount(paid)?, outputs[0].lock_script.clone());
                    }
                    Ok(())
                };
                self.finish(self.body, 0, &add_output, &|_, d| self.arguments(&[1], d))
            }
            Spend::InputScriptBytes(size) => {
                let Lock::Padded { drops } = case.lock else {
                    return Err(eyre!("{} needs a padded lock", case.name));
                };
                let fillers = filler_sizes(drops, self.body.len(), size)?;
                self.finish(self.body, 0, &no_edit, &|_, d| {
                    self.padded_arguments(&fillers, d)
                })
            }
            Spend::RepeatedInput => {
                // The repeat is checked before any script, so its copy needs no signature.
                let mut tx = self.signed(&[1], 0)?;
                if let Transaction::V7 { v7_fields, .. } = &mut tx {
                    let first = v7_fields.pq_inputs[0].clone();
                    v7_fields.pq_inputs.push(first);
                }
                Ok(tx)
            }
            Spend::OutputsOverMaxMoney => {
                let lock = self.spent[0].lock;
                let add_outputs = move |tx: &mut Transaction| -> Result<()> {
                    if let Transaction::V7 { v7_fields, .. } = tx {
                        for _ in 0..2 {
                            v7_fields.pq_outputs.push(PqOutput {
                                value: amount(MAX_MONEY)?,
                                lock,
                            });
                        }
                    }
                    Ok(())
                };
                self.finish(self.body, 0, &add_outputs, &|_, d| self.arguments(&[1], d))
            }
            Spend::LockTime { .. } | Spend::LockAt { .. } => {
                let (height, sequence) = match spend {
                    Spend::LockAt { sequence } => (
                        self.lock_height
                            .ok_or_else(|| eyre!("{} needs --lock-height", case.name))?,
                        sequence,
                    ),
                    Spend::LockTime { sequence } => (FUTURE_LOCK_HEIGHT, sequence),
                    _ => unreachable!("matched above"),
                };
                let lock = move |tx: &mut Transaction| -> Result<()> {
                    if let Transaction::V7 {
                        lock_time,
                        v7_fields,
                        ..
                    } = tx
                    {
                        *lock_time = LockTime::Height(Height(height));
                        for input in &mut v7_fields.pq_inputs {
                            input.sequence = sequence;
                        }
                    }
                    Ok(())
                };
                self.finish(self.body, 0, &lock, &|_, d| self.arguments(&[1], d))
            }
            Spend::Items(lengths) => self.finish(self.body, 0, &no_edit, &|_, _| {
                Ok(lengths
                    .iter()
                    .map(|length| vec![ITEM_BYTE; *length])
                    .collect())
            }),
            Spend::OtherCoinValue => {
                let mut off = self.spent.clone();
                let last = off
                    .last_mut()
                    .ok_or_else(|| eyre!("{} spends no coins", case.name))?;
                last.value = amount(i64::from(last.value) + 1)?;
                let spent_for = |index: usize| {
                    if index == 0 {
                        &off[..]
                    } else {
                        &self.spent[..]
                    }
                };
                self.finish_over(&spent_for, self.body, 0, &no_edit, &|_, d| {
                    self.arguments(&[1], d)
                })
            }
            Spend::Twice
            | Spend::WitnessRetry
            | Spend::V5SpendsPq
            | Spend::LegacyInputSpendsPq
            | Spend::PqInputSpendsLegacy
            | Spend::TransactionBytes(_)
            | Spend::OpTrue
            | Spend::WithLegacyCoin => unreachable!("built by `build`"),
        }
    }

    /// Spends both coins of a padded lock, with filler sizes that make the transaction
    /// exactly `size` bytes. The first input script is a fixed size and the second takes
    /// up the rest; script lengths this large always take a 5-byte CompactSize.
    fn transaction_bytes(&self, case: &Case, size: usize) -> Result<Transaction> {
        let Lock::Padded { drops } = case.lock else {
            return Err(eyre!("{} needs a padded lock", case.name));
        };
        let first = filler_sizes(drops, self.body.len(), size / 2)?;
        let mut second_bytes = size / 2;
        for _ in 0..2 {
            let second = filler_sizes(drops, self.body.len(), second_bytes)?;
            let tx = self.finish(self.body, 0, &no_edit, &|index, d| {
                self.padded_arguments(if index == 0 { &first } else { &second }, d)
            })?;
            let actual = tx.zcash_serialize_to_vec()?.len();
            if actual == size {
                return Ok(tx);
            }
            second_bytes = (second_bytes + size)
                .checked_sub(actual)
                .ok_or_else(|| eyre!("the transaction is {actual} bytes, too large for {size}"))?;
        }
        Err(eyre!("could not size the transaction to {size} bytes"))
    }

    /// Fillers of the given push sizes, then the single signature.
    fn padded_arguments(&self, fillers: &[usize], digest: &[u8]) -> Result<Vec<Vec<u8>>> {
        // The body drops the fillers first, so they sit above the signature.
        let mut args: Vec<Vec<u8>> = fillers
            .iter()
            .map(|push_bytes| vec![0x5a; data_bytes(*push_bytes)])
            .collect();
        args.extend(self.arguments(&[1], digest)?);
        Ok(args)
    }

    /// A correct spend signed in the slots `signers`, paying its conventional fee plus
    /// `extra_fee`.
    fn signed(&self, signers: &[u8], extra_fee: i64) -> Result<Transaction> {
        self.finish(self.body, extra_fee, &no_edit, &|_, d| {
            self.arguments(signers, d)
        })
    }

    /// Builds the spend with `body` as every input's pushed script: `edit` adjusts the
    /// unsigned transaction, then `make_args` gives each input's arguments for its digest.
    /// The first pass sizes the input scripts, and the second pays that size's
    /// conventional fee plus `extra_fee`. A fee's value does not change the size.
    fn finish(
        &self,
        body: &[u8],
        extra_fee: i64,
        edit: &Edit<'_>,
        make_args: &MakeArgs<'_>,
    ) -> Result<Transaction> {
        self.finish_over(&|_| &self.spent, body, extra_fee, edit, make_args)
    }

    /// As `finish`, but signs input `index` over `spent_for(index)` as the spent coins.
    fn finish_over<'s>(
        &self,
        spent_for: &dyn Fn(usize) -> &'s [PqOutput],
        body: &[u8],
        extra_fee: i64,
        edit: &Edit<'_>,
        make_args: &MakeArgs<'_>,
    ) -> Result<Transaction> {
        let mut fee = 1;
        for pass in 0..2 {
            let mut tx = self.unsigned(fee)?;
            edit(&mut tx)?;
            let mut unlocks = Vec::new();
            for index in 0..self.coins.len() {
                let digest = digest_over(&tx, spent_for(index), index)?;
                unlocks.push(unlock(&make_args(index, &digest)?, body));
            }
            set_unlocks(&mut tx, unlocks);
            if pass == 1 {
                return Ok(tx);
            }
            fee = conventional_fee(&tx) + extra_fee;
        }
        unreachable!("the second pass returns")
    }

    /// One argument per key slot, slot 1 first: a signature for the slots in `signers`,
    /// an empty item for the rest.
    fn arguments(&self, signers: &[u8], digest: &[u8]) -> Result<Vec<Vec<u8>>> {
        let mut args: Vec<Vec<u8>> = vec![Vec::new(); self.keys.len()];
        for &slot in signers {
            let i = usize::from(slot - 1);
            ensure!(i < self.keys.len(), "slot {slot} is beyond the lock's keys");
            args[i] = self.signed_arg(&self.keys[i], digest)?;
        }
        Ok(args)
    }

    /// The spend of every coin with empty input scripts, paying `fee` and the rest to
    /// the miner.
    fn unsigned(&self, fee: i64) -> Result<Transaction> {
        let total: i64 = self.coins.iter().map(|(_, value)| value).sum();
        ensure!(
            total > fee,
            "the coins' {total} zats do not cover the {fee}-zat fee"
        );
        let inputs = self
            .coins
            .iter()
            .map(|(outpoint, _)| PqInput {
                outpoint: *outpoint,
                sequence: u32::MAX,
                unlock_script: Script::new(&[]),
            })
            .collect();
        v7(
            Vec::new(),
            vec![Output::new(amount(total - fee)?, self.miner.script())],
            inputs,
            Vec::new(),
            fee,
        )
    }

    /// A signature by `key` over `digest` with the `SIGHASH_ALL` byte.
    fn signed_arg(&self, key: &PqKey, digest: &[u8]) -> Result<Vec<u8>> {
        let mut signature = key.sign(digest, self.context)?;
        signature.push(SIGHASH_ALL_BYTE);
        Ok(signature)
    }

    /// A v7 transaction whose legacy input names the PQ coin.
    fn legacy_input_spends_pq(&self) -> Result<Transaction> {
        let (outpoint, value) = self.coins[0];
        let fee = 100_000;
        v7(
            vec![Input::PrevOut {
                outpoint,
                unlock_script: Script::new(&OP_TRUE_UNLOCK),
                sequence: u32::MAX,
            }],
            vec![Output::new(amount(value - fee)?, self.miner.script())],
            Vec::new(),
            Vec::new(),
            fee,
        )
    }

    /// A v5 transaction whose legacy input names the PQ coin.
    fn v5_spends_pq(&self) -> Result<Transaction> {
        let (outpoint, value) = self.coins[0];
        let fee = 100_000;
        Ok(Transaction::V5 {
            network_upgrade: NetworkUpgrade::Nu8,
            lock_time: LockTime::unlocked(),
            expiry_height: Height(0),
            inputs: vec![Input::PrevOut {
                outpoint,
                unlock_script: Script::new(&OP_TRUE_UNLOCK),
                sequence: u32::MAX,
            }],
            outputs: vec![Output::new(amount(value - fee)?, self.miner.script())],
            sapling_shielded_data: None,
            orchard_shielded_data: None,
        })
    }

    /// A correct spend of the PQ coin with the legacy `OP_TRUE` coin `legacy` as input 0,
    /// paying both to the miner less the conventional fee. The PQ signature commits to the
    /// legacy coin too, and its input index counts PQ inputs only.
    fn with_legacy_coin(&self, (outpoint, value): (OutPoint, i64)) -> Result<Transaction> {
        let legacy_spent = [Output::new(amount(value)?, self.miner.script())];
        let mut fee = 1;
        for pass in 0..2 {
            let mut tx = self.unsigned(fee)?;
            if let Transaction::V7 {
                inputs, outputs, ..
            } = &mut tx
            {
                inputs.push(Input::PrevOut {
                    outpoint,
                    unlock_script: Script::new(&OP_TRUE_UNLOCK),
                    sequence: u32::MAX,
                });
                let paid = i64::from(outputs[0].value) + value;
                outputs[0] = Output::new(amount(paid)?, outputs[0].lock_script.clone());
            }
            let digest = tx
                .v7_pq_input_sighash(&legacy_spent, &self.spent, HashType::ALL, 0)
                .ok_or_else(|| eyre!("the PQ input has no signature digest"))?
                .0
                .to_vec();
            set_unlocks(
                &mut tx,
                vec![unlock(&self.arguments(&[1], &digest)?, self.body)],
            );
            if pass == 1 {
                return Ok(tx);
            }
            fee = conventional_fee(&tx);
        }
        unreachable!("the second pass returns")
    }

    /// A v7 transaction whose PQ input names the funding transaction's legacy change,
    /// output 0, which pays the `OP_TRUE` address. The kind check runs before any script.
    fn pq_input_spends_legacy(&self) -> Result<Transaction> {
        let change = OutPoint {
            hash: self.coins[0].0.hash,
            index: 0,
        };
        let placeholder = vec![0; MAX_ARGUMENT_BYTES];
        v7(
            Vec::new(),
            vec![Output::new(amount(10_000)?, self.miner.script())],
            vec![PqInput {
                outpoint: change,
                sequence: u32::MAX,
                unlock_script: Script::new(&unlock(&[placeholder], self.body)),
            }],
            Vec::new(),
            100_000,
        )
    }
}

/// Input `index`'s signature digest, computed over `spent` as the coins the transaction
/// spends.
fn digest_over(tx: &Transaction, spent: &[PqOutput], index: usize) -> Result<Vec<u8>> {
    Ok(tx
        .v7_pq_input_sighash(&[], spent, HashType::ALL, index)
        .ok_or_else(|| eyre!("PQ input {index} has no signature digest"))?
        .0
        .to_vec())
}

/// A v7 transaction that spends the `OP_TRUE` coin at `outpoint` to `miner`, paying its
/// conventional fee. It checks nothing, so it can spend an immature coinbase output.
fn op_true_spend(outpoint: OutPoint, value: i64, miner: &Address) -> Result<Transaction> {
    let build = |fee: i64| -> Result<Transaction> {
        v7(
            vec![Input::PrevOut {
                outpoint,
                unlock_script: Script::new(&OP_TRUE_UNLOCK),
                sequence: u32::MAX,
            }],
            vec![Output::new(amount(value - fee)?, miner.script())],
            Vec::new(),
            Vec::new(),
            fee,
        )
    };
    build(conventional_fee(&build(1)?))
}

/// The push sizes (prefix included) of `drops` fillers that make a padded single-key
/// input script, whose body is `body_bytes` long, exactly `input_bytes` long. Every push
/// is minimal, so a size of 77 or 258 bytes, which no minimal push has, is avoided.
fn filler_sizes(drops: usize, body_bytes: usize, input_bytes: usize) -> Result<Vec<usize>> {
    let body_push = push(&vec![0; body_bytes]).len();
    let mut rest = input_bytes
        .checked_sub(SIGNATURE_PUSH_BYTES + body_push)
        .ok_or_else(|| eyre!("{input_bytes} bytes cannot hold a signature and body"))?;
    let mut sizes = Vec::with_capacity(drops);
    for left in (1..=drops).rev() {
        // Leave the remaining fillers at least 3 bytes each, the smallest push here.
        let max = rest
            .saturating_sub(3 * (left - 1))
            .min(SIGNATURE_PUSH_BYTES);
        let size = (3..=max)
            .rev()
            .find(|size| {
                let after = rest - size;
                is_push_size(*size) && (left > 1 || after == 0) && (left == 1 || after >= 3)
            })
            .ok_or_else(|| eyre!("no minimal pushes fill {rest} bytes"))?;
        sizes.push(size);
        rest -= size;
    }
    ensure!(
        rest == 0,
        "{rest} bytes are left over after {drops} fillers"
    );
    Ok(sizes)
}

/// Whether some minimal push of data at least two bytes long is exactly `size` bytes.
fn is_push_size(size: usize) -> bool {
    matches!(size, 3..=76 | 78..=257 | 259..=SIGNATURE_PUSH_BYTES)
}

/// The data length of a minimal push that is `push_bytes` long in total.
fn data_bytes(push_bytes: usize) -> usize {
    match push_bytes {
        3..=76 => push_bytes - 1,
        78..=257 => push_bytes - 2,
        _ => push_bytes - 3,
    }
}

/// The protocol network type whose PQ signing context `network` uses.
fn network_type(network: NetworkKind) -> NetworkType {
    match network {
        NetworkKind::Mainnet => NetworkType::Main,
        NetworkKind::Testnet => NetworkType::Test,
        NetworkKind::Regtest => NetworkType::Regtest,
    }
}

/// The input script: the arguments with slot 1 on top of the stack, so pushed last, then
/// the body. An empty argument is `OP_0`, and a one-byte argument from 1 to 16 is `OP_N`.
fn unlock(args: &[Vec<u8>], body: &[u8]) -> Vec<u8> {
    let mut script = Vec::new();
    for arg in args.iter().rev() {
        match arg.as_slice() {
            [] => script.push(0x00),
            [n @ 1..=16] => script.push(0x50 + n),
            _ => script.extend(push(arg)),
        }
    }
    script.extend(push(body));
    script
}

fn set_unlocks(tx: &mut Transaction, unlocks: Vec<Vec<u8>>) {
    if let Transaction::V7 { v7_fields, .. } = tx {
        for (input, unlock) in v7_fields.pq_inputs.iter_mut().zip(unlocks) {
            input.unlock_script = Script::new(&unlock);
        }
    }
}

/// The JSON a harness gets for one transaction: its bytes, ID, sizes and PQ output values.
fn describe(label: &str, tx: &Transaction) -> Result<Value> {
    let bytes = tx.zcash_serialize_to_vec()?;
    let input_script_bytes: Vec<usize> = tx
        .pq_inputs()
        .iter()
        .map(|input| input.unlock_script.as_raw_bytes().len())
        .collect();
    let output_values: Vec<i64> = tx
        .pq_outputs()
        .iter()
        .map(|output| i64::from(output.value))
        .collect();
    Ok(json!({
        "label": label,
        "txid": tx.hash().to_string(),
        "raw": hex::encode(&bytes),
        "bytes": bytes.len(),
        "pq_input_script_bytes": input_script_bytes,
        "pq_output_values": output_values,
        "conventional_fee": conventional_fee(tx),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Padded spends hit the requested input script size exactly, with minimal pushes.
    #[test]
    fn fillers_size_input_scripts_exactly() {
        for (drops, size) in [
            (21, MAX_STANDARD_PQ_SCRIPTSIG_SIZE),
            (21, MAX_STANDARD_PQ_SCRIPTSIG_SIZE + 1),
            (15, 124_321),
        ] {
            let body_bytes = drops + 42;
            let fillers = filler_sizes(drops, body_bytes, size).unwrap();
            assert_eq!(fillers.len(), drops);
            let args: Vec<Vec<u8>> = fillers
                .iter()
                .map(|push_bytes| vec![0; data_bytes(*push_bytes)])
                .chain([vec![1; MAX_ARGUMENT_BYTES]])
                .collect();
            for (arg, push_bytes) in args.iter().zip(&fillers) {
                assert_eq!(push(arg).len(), *push_bytes);
            }
            assert_eq!(unlock(&args, &vec![0; body_bytes]).len(), size);
        }
    }
}
