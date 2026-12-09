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

use eyre::{ensure, eyre, Result};
use serde_json::{json, Value};

use zakura_chain::{
    amount::{Amount, NegativeAllowed},
    parameters::NetworkKind,
    serialization::ZcashSerialize,
    transaction::{v7::ValueDeltas, HashType, Transaction},
    transparent::{
        Address, Input, OutPoint, Output, PqAddress, PqInput, PqLock, PqOutput, PqParameters,
        Script,
    },
};
use zakura_script::standard::MAX_STANDARD_PQ_SCRIPTSIG_SIZE;
use zcash_protocol::consensus::NetworkType;
use zcash_script::pq::{MAX_ARGUMENT_BYTES, OP_CHECKPQSIG, OP_CHECKPQSIGADD};
use zcash_transparent::pq::{output, ParameterSet};

use super::{amount, bonsai, conventional_fee, push, v7, PqKey, OP_TRUE_UNLOCK, SIGHASH_ALL_BYTE};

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
    /// A correct spend whose value deltas state one zatoshi more fee than it pays.
    FeeMismatch,
    /// A correct spend that also creates a PQ output of this many zatoshis.
    PqOutputValue(i64),
    /// A legacy input that names the PQ coin.
    LegacyInputSpendsPq,
    /// A PQ input that names the funding transaction's legacy change.
    PqInputSpendsLegacy,
    /// One input whose script is exactly this many bytes.
    InputScriptBytes(usize),
    /// Every coin spent, with the whole transaction exactly this many bytes.
    TransactionBytes(usize),
    /// The legacy `OP_TRUE` coin the harness names, spent to the miner.
    OpTrue,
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
    case("fee-mismatch", Lock::Single, Spend::FeeMismatch),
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
];

/// Prints every case name as a JSON array.
pub fn list() {
    let names: Vec<&str> = CASES.iter().map(|case| case.name).collect();
    println!("{}", json!({ "cases": names }));
}

/// Prints the PQ address that case `name`'s coins must be paid to, for keys from `seed`,
/// with how many coins of what value to fund.
pub fn address(name: &str, seed: u64) -> Result<()> {
    let case = find(name)?;
    let address = match case.lock {
        Lock::None => Value::Null,
        lock => {
            let lock = lock_for(&body(lock, seed)?)?;
            json!(PqAddress::new(NetworkKind::Regtest, lock).to_string())
        }
    };
    println!(
        "{}",
        json!({ "case": name, "address": address, "coins": case.coins, "value": case.value })
    );
    Ok(())
}

/// Prints case `name`'s transactions, which spend `coins` (as `(outpoint, value)`) and pay
/// the rest to `miner`.
pub fn build(name: &str, seed: u64, coins: &[(OutPoint, i64)], miner: &Address) -> Result<()> {
    let case = find(name)?;
    let wanted = if case.coins == 0 { 1 } else { case.coins };
    ensure!(
        coins.len() == usize::try_from(wanted)?,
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
        outsider: PqKey::from_seed(
            seed.wrapping_add(OUTSIDER_SEED_OFFSET),
            bonsai::KeyMode::Regular,
        ),
        miner,
    };

    let txs = match case.spend {
        Spend::Twice => {
            let first = builder.signed(&[1], 0)?;
            // The second spend pays more fee, so its bytes differ from the first's.
            let second = builder.signed(&[1], 1_000)?;
            vec![("first", first), ("second", second)]
        }
        Spend::LegacyInputSpendsPq => vec![("spend", builder.legacy_input_spends_pq()?)],
        Spend::PqInputSpendsLegacy => vec![("spend", builder.pq_input_spends_legacy()?)],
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
        Lock::None => 0,
        Lock::Single | Lock::Padded { .. } => 1,
        Lock::Multi { n, .. } => u64::from(n),
    };
    (0..n)
        .map(|i| PqKey::from_seed(seed.wrapping_add(i), bonsai::KeyMode::Regular))
        .collect()
}

/// The script a lock's coins commit to.
fn body(lock: Lock, seed: u64) -> Result<Vec<u8>> {
    let keys = keys(lock, seed);
    let mut body = Vec::new();
    match lock {
        Lock::None => return Err(eyre!("this case has no PQ lock")),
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

/// The Bonsai lock that commits to `body`.
fn lock_for(body: &[u8]) -> Result<PqLock> {
    let code = zcash_script::script::Code(body.to_vec());
    Ok(PqLock {
        parameters: PqParameters::Bonsai,
        commitment: *output::PqOutput::committing_to(ParameterSet::Bonsai, &code)
            .map_err(|e| eyre!("committing to the case's body: {e:?}"))?
            .commitment(),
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
                    args[usize::from(slot - 1)] = signed_arg(&self.outsider, d)?;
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
                Ok(vec![signed_arg(&self.keys[0], &other)?])
            }),
            Spend::WrongBody => {
                let mut other_body = Vec::new();
                single_body(&mut other_body, &self.outsider);
                self.finish(&other_body, 0, &no_edit, &|_, d| {
                    Ok(vec![signed_arg(&self.outsider, d)?])
                })
            }
            Spend::LowFee => self.signed(&[1], -1),
            Spend::FeeMismatch => {
                let overstate = |tx: &mut Transaction| -> Result<()> {
                    if let Transaction::V7 { v7_fields, .. } = tx {
                        let fee = -i64::from(v7_fields.value_deltas.fee);
                        v7_fields.value_deltas = ValueDeltas {
                            transparent: Amount::<NegativeAllowed>::try_from(fee + 1)?,
                            fee: Amount::<NegativeAllowed>::try_from(-(fee + 1))?,
                            ..ValueDeltas::default()
                        };
                    }
                    Ok(())
                };
                self.finish(self.body, 0, &overstate, &|_, d| self.arguments(&[1], d))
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
            Spend::Twice
            | Spend::LegacyInputSpendsPq
            | Spend::PqInputSpendsLegacy
            | Spend::TransactionBytes(_)
            | Spend::OpTrue => unreachable!("built by `build`"),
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
        let mut fee = 1;
        for pass in 0..2 {
            let mut tx = self.unsigned(fee)?;
            edit(&mut tx)?;
            let mut unlocks = Vec::new();
            for index in 0..self.coins.len() {
                let digest = self.digest(&tx, index)?;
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
            args[i] = signed_arg(&self.keys[i], digest)?;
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

    fn digest(&self, tx: &Transaction, index: usize) -> Result<Vec<u8>> {
        Ok(tx
            .v7_pq_input_sighash(&[], &self.spent, HashType::ALL, index)
            .ok_or_else(|| eyre!("PQ input {index} has no signature digest"))?
            .0
            .to_vec())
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

/// A signature by `key` over `digest` with the `SIGHASH_ALL` byte.
fn signed_arg(key: &PqKey, digest: &[u8]) -> Result<Vec<u8>> {
    let context = output::signing_context(NetworkType::Regtest, ParameterSet::Bonsai);
    let mut signature = key.sign(digest, context)?;
    signature.push(SIGHASH_ALL_BYTE);
    Ok(signature)
}

/// The input script: the arguments with slot 1 on top of the stack, so pushed last, then
/// the body. An empty argument is `OP_0`.
fn unlock(args: &[Vec<u8>], body: &[u8]) -> Vec<u8> {
    let mut script = Vec::new();
    for arg in args.iter().rev() {
        if arg.is_empty() {
            script.push(0x00);
        } else {
            script.extend(push(arg));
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
