//! Post-NU7 v6 coinbase commitment construction and verification (decision-1, decision-9).
//!
//! The proposer adds one zero-value transparent `OP_RETURN` output to its
//! coinbase:
//! ```text
//! script = 6a 23 || ASCII("BP") || version || C
//! C      = T("commit", chain_id || u16(profile) || coding || part_root
//!                      || proposer_node)
//! C2     = T("commit-v2", chain_id || u16(profile) || coding || part_root
//!                         || proposer_node || compact)
//! C3     = T("commit-v3", chain_id || u16(profile) || coding || part_root
//!                         || proposer_node || T("manifest", manifest))
//! ```
//!
//! Verification checks (in order, after headerchain admits the header):
//! - **check-2**: v6 coinbase txid + index-0 Merkle path against `header.merkle_root`
//! - **check-3**: v6 coinbase auth digest + index-0 auth-data path against
//!   `hashAuthDataRoot`, then `hashBlockCommitments` against `header.commitment_bytes`
//! - **check-4**: exactly one recognized commitment output (bpv1-70)
//! - **check-5**: recomputed `C` matches the output's 32-byte commitment

use thiserror::Error;
use zakura_chain::{
    block::{
        merkle::{hash_auth_data_pair, hash_txid_pair, AuthDataRoot, AUTH_DIGEST_PLACEHOLDER},
        Block, ChainHistoryBlockTxAuthCommitmentHash, ChainHistoryMmrRootHash, Header, Height,
    },
    parameters::{Network, NetworkUpgrade},
    serialization::ZcashSerialize,
    transaction::{Transaction, UnminedTxId},
    transparent::Output,
};
use zakura_quic::NodeId;

use super::{
    profile::{Coding, W2_MAX_COINBASE_BYTES},
    tree::{Bpv1Hash, PartTree, COMMIT},
};

/// Exact 5-byte prefix of a version-01 commitment script:
/// `OP_RETURN (0x6a) || PUSH_35 (0x23) || "BP" || 0x01`.
///
/// The byte after the tag is the commitment format version (decision-25).
/// The tag differs from the miner mesh tag `MR`, so one coinbase can carry
/// both outputs.
pub const COMMITMENT_SCRIPT_PREFIX: [u8; 5] = [0x6a, 0x23, b'B', b'P', 0x01];

/// Byte length of the commitment output's null-data push
/// (`"BP" || 0x01 || C`, `3 + 32 = 35`).
pub const COMMITMENT_PAYLOAD_LEN: usize =
    zakura_node_services::bpv1_proposer::BPV1_COMMITMENT_NULL_DATA_LEN;

/// Exact byte length of a version-01 commitment script: `OP_RETURN`, `PUSH_35`,
/// and the payload (`2 + 35 = 37`).
pub const COMMITMENT_SCRIPT_LEN: usize = 2 + COMMITMENT_PAYLOAD_LEN;

const _: () = assert!(COMMITMENT_SCRIPT_PREFIX[1] as usize == COMMITMENT_PAYLOAD_LEN);
const _: () = assert!(COMMITMENT_SCRIPT_LEN == COMMITMENT_SCRIPT_PREFIX.len() + 32);

/// Metadata fields committed by `C`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommitmentFields {
    /// Consensus genesis block hash (raw 32 bytes).
    pub chain_id: [u8; 32],
    /// Exact extension committed by format 02.
    pub compact: Option<super::compact::Compact>,
    /// The pieces committed by format 03, which then leaves `compact` out.
    pub manifest: Option<super::split::Manifest>,
    /// Negotiated profile identifier (W2: `2`).
    pub profile_id: u16,
    /// Block body coding tuple.
    pub coding: Coding,
    /// Root of the BPv1 part Merkle tree.
    pub part_root: [u8; 32],
    /// Transport identity of the proposer (`NodeId`).
    pub proposer_node: NodeId,
}

/// Wire binding carried inside `HeaderMeta` to prove the coinbase commitment.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoinbaseBinding {
    /// Canonical serialized coinbase transaction bytes.
    pub coinbase: Vec<u8>,
    /// Index-0 txid Merkle path siblings (leaf-to-root, `0..=32`).
    pub txid_siblings: Vec<[u8; 32]>,
    /// Index-0 auth-data Merkle path siblings (leaf-to-root, `0..=32`).
    pub auth_siblings: Vec<[u8; 32]>,
    /// `hashLightClientRoot` combined with `hashAuthDataRoot` to recompute
    /// `header.commitment_bytes`.
    pub light_client_root: [u8; 32],
}

/// What a template's coinbase commits to besides the coded body. Each form is
/// one commitment format, and no form's bytes are valid in another.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum MetaForm {
    /// Format 01: nothing more.
    Plain,
    /// Format 02: the whole compact extension.
    Compact,
    /// Format 03: a manifest of the compact extension's pieces.
    Split,
    /// Private format 04 binds the transaction layout and stripe roots.
    Parity,
}

impl MetaForm {
    pub(super) fn of(
        compact: Option<&super::compact::Compact>,
        manifest: Option<&super::split::Manifest>,
    ) -> Self {
        match (manifest, compact) {
            (Some(_), _) => Self::Split,
            (None, Some(_)) => Self::Compact,
            (None, None) => Self::Plain,
        }
    }

    /// The commitment output's format byte.
    pub(super) fn version(self) -> u8 {
        match self {
            Self::Plain => 1,
            Self::Compact => 2,
            Self::Split => 3,
            Self::Parity => 4,
        }
    }

    /// The form of a recognized format byte.
    pub(super) fn from_version(version: u8) -> Self {
        match version {
            4 => Self::Parity,
            3 => Self::Split,
            2 => Self::Compact,
            _ => Self::Plain,
        }
    }
}

/// Computes the ordinary, compact or split commitment for the selected format.
///
/// `C` names no peer: the proposer picks its seed recipients at solve time
/// (decision-19).
pub fn commit_hash(fields: &CommitmentFields) -> [u8; 32] {
    let profile_bytes = fields.profile_id.to_le_bytes();
    let coding_bytes = fields.coding.to_bytes();

    static COMMIT_V2: Bpv1Hash = Bpv1Hash::new("commit-v2");
    static COMMIT_V3: Bpv1Hash = Bpv1Hash::new("commit-v3");
    let manifest = fields.manifest.as_ref().map(|manifest| manifest.digest());
    let (domain, extension): (_, &[u8]) = match (&manifest, &fields.compact) {
        (Some(digest), _) => (&COMMIT_V3, digest),
        (None, Some(data)) => (&COMMIT_V2, &data.0),
        (None, None) => (&COMMIT, &[]),
    };
    domain.hash(&[
        &fields.chain_id,
        &profile_bytes,
        &coding_bytes,
        &fields.part_root,
        fields.proposer_node.as_bytes(),
        extension,
    ])
}

/// Builds the 35-byte null-data push committing `c`: `"BP" || 0x01 || C`.
pub fn commitment_payload(c: [u8; 32]) -> [u8; COMMITMENT_PAYLOAD_LEN] {
    let mut payload = [0u8; COMMITMENT_PAYLOAD_LEN];
    payload.copy_from_slice(&commitment_script(c)[2..]);
    payload
}

/// Builds the exact 37-byte `OP_RETURN` locking script committing `c`.
pub fn commitment_script(c: [u8; 32]) -> [u8; COMMITMENT_SCRIPT_LEN] {
    let mut script = [0u8; COMMITMENT_SCRIPT_LEN];
    script[..COMMITMENT_SCRIPT_PREFIX.len()].copy_from_slice(&COMMITMENT_SCRIPT_PREFIX);
    script[COMMITMENT_SCRIPT_PREFIX.len()..].copy_from_slice(&c);
    script
}

/// Returns the expected index-0 Merkle tree path depth for `tx_count` transactions:
/// `0` when `tx_count <= 1`, else `ceil(log2(tx_count))`.
///
/// Uses `u64` arithmetic so the function is total across the full `u32` domain (`0..=u32::MAX`).
pub const fn expected_tx_path_depth(tx_count: u32) -> usize {
    if tx_count <= 1 {
        0
    } else {
        (tx_count as u64).next_power_of_two().trailing_zeros() as usize
    }
}

/// Verifies a `HeaderMeta`'s coinbase commitment binding against an already
/// headerchain-admitted header (bpv1-2, decision-9). Returns the coinbase and
/// the part tree that the fields' hints describe.
pub fn verify_commitment(
    network: &Network,
    admitted_height: Height,
    header: &Header,
    binding: &CoinbaseBinding,
    fields: &CommitmentFields,
) -> Result<(Transaction, Option<PartTree>), CommitmentError> {
    let (coinbase, found_c) = verify_binding(
        network,
        admitted_height,
        header,
        binding,
        fields.coding.tx_count,
        MetaForm::of(fields.compact.as_ref(), fields.manifest.as_ref()),
    )?;

    // check-5: recompute `C` and compare.
    let expected_c = commit_hash(fields);
    if found_c != expected_c {
        return Err(CommitmentError::CommitmentHashMismatch);
    }

    let mut tree = None;
    if let Some(manifest) = &fields.manifest {
        // The hints follow, and each one verifies against the manifest.
        if !manifest.fits(&fields.coding) {
            return Err(CommitmentError::InvalidCompact);
        }
    } else if let Some(data) = &fields.compact {
        tree = data.checked_tree(&fields.coding, &fields.part_root);
        if tree.is_none() {
            return Err(CommitmentError::InvalidCompact);
        }
    }

    Ok((coinbase, tree))
}

/// Check the fresh binding against an admitted header. Ordinary admission
/// computes the expected digest from metadata. A checked candidate already
/// stores that digest.
pub(super) fn verify_binding(
    network: &Network,
    admitted_height: Height,
    header: &Header,
    binding: &CoinbaseBinding,
    tx_count: u32,
    form: MetaForm,
) -> Result<(Transaction, [u8; 32]), CommitmentError> {
    // decision-9: post-NU7 blocks only (v6 coinbases under NU5+ hashBlockCommitments).
    if NetworkUpgrade::current(network, admitted_height) < NetworkUpgrade::Nu7 {
        return Err(CommitmentError::UnsupportedNetworkUpgrade);
    }

    let coinbase = verify_txid_path(header, binding, tx_count)?;

    check_block_commitments(
        header,
        &coinbase,
        &binding.auth_siblings,
        binding.light_client_root,
    )?;

    // check-4: exactly one recognized commitment output (bpv1-70).
    let (version, found_c) = versioned_commitment(&coinbase)?;
    if version != form.version() {
        return Err(CommitmentError::CommitmentHashMismatch);
    }

    Ok((coinbase, found_c))
}

/// check-2: decodes the binding's coinbase and checks that its txid at index 0
/// reaches `header.merkle_root` through `txid_siblings`.
///
/// Both sibling paths must have the depth that `tx_count` transactions give.
/// The check needs no chain context.
pub fn verify_txid_path(
    header: &Header,
    binding: &CoinbaseBinding,
    tx_count: u32,
) -> Result<Transaction, CommitmentError> {
    // The exact path depth is at most 32 for any `u32` count.
    let expected_depth = expected_tx_path_depth(tx_count);
    if binding.txid_siblings.len() != expected_depth
        || binding.auth_siblings.len() != expected_depth
    {
        return Err(CommitmentError::WrongPathDepth {
            expected: expected_depth,
            txid: binding.txid_siblings.len(),
            auth: binding.auth_siblings.len(),
        });
    }

    let coinbase = decode_coinbase(&binding.coinbase)?;
    check_txid_path(header, &coinbase, &binding.txid_siblings)?;
    Ok(coinbase)
}

/// Checks that `coinbase`'s txid at index 0 reaches `header.merkle_root`
/// through `txid_siblings`.
pub fn check_txid_path(
    header: &Header,
    coinbase: &Transaction,
    txid_siblings: &[[u8; 32]],
) -> Result<(), CommitmentError> {
    let computed_merkle_root = fold_index0(coinbase.hash().0, txid_siblings, hash_txid_pair);
    if computed_merkle_root != header.merkle_root.0 {
        return Err(CommitmentError::TxidPathMismatch);
    }
    Ok(())
}

/// Decodes the coinbase a `HeaderMeta` binds: a canonical v6 or v7 ([ZIP 248])
/// coinbase of at most `W2_MAX_COINBASE_BYTES` (decision-9).
///
/// The check needs no chain context, so it accepts either version at any height
/// [`verify_commitment`] admits. A v7 coinbase decodes only with the NU8 branch ID,
/// and full block validation rejects one in a block before NU8.
///
/// The proposer runs this check before it announces a block, so a coinbase
/// that receivers refuse never leaves through BPv1.
///
/// [ZIP 248]: https://zips.z.cash/zip-0248
pub fn decode_coinbase(bytes: &[u8]) -> Result<Transaction, CommitmentError> {
    // The byte bound also bounds the parsed coinbase's outputs and script bytes.
    if bytes.is_empty() || bytes.len() > W2_MAX_COINBASE_BYTES {
        return Err(CommitmentError::CoinbaseOutOfBounds);
    }
    let mut cursor = bytes;
    let coinbase = Transaction::zcash_deserialize_bounded(&mut cursor)
        .map_err(|_| CommitmentError::InvalidCoinbaseEncoding)?;
    if !cursor.is_empty() {
        return Err(CommitmentError::TrailingCoinbaseBytes);
    }
    // Both formats commit to the coinbase through a non-malleable txid and an auth
    // digest, which check-2 and check-3 need.
    if !matches!(coinbase, Transaction::V6 { .. } | Transaction::V7 { .. }) {
        return Err(CommitmentError::UnsupportedCoinbaseVersion);
    }
    if !coinbase.is_coinbase() {
        return Err(CommitmentError::NotCoinbase);
    }
    Ok(coinbase)
}

/// check-3: the coinbase auth digest at index 0 reaches `hashAuthDataRoot`
/// through `auth_siblings`, and `hashBlockCommitments(light_client_root,
/// hashAuthDataRoot)` equals `header.commitment_bytes`.
pub fn check_block_commitments(
    header: &Header,
    coinbase: &Transaction,
    auth_siblings: &[[u8; 32]],
    light_client_root: [u8; 32],
) -> Result<(), CommitmentError> {
    let auth_digest = coinbase
        .auth_digest()
        .ok_or(CommitmentError::UnsupportedCoinbaseVersion)?
        .0;
    let auth_data_root =
        AuthDataRoot::from(fold_index0(auth_digest, auth_siblings, hash_auth_data_pair));
    let expected_commitment = ChainHistoryBlockTxAuthCommitmentHash::from_commitments(
        &ChainHistoryMmrRootHash::from(light_client_root),
        &auth_data_root,
    );
    if <[u8; 32]>::from(expected_commitment) != *header.commitment_bytes {
        return Err(CommitmentError::BlockCommitmentMismatch);
    }
    Ok(())
}

/// Returns `C` from the coinbase's only recognized commitment output (check-4,
/// bpv1-70).
///
/// Only private parity nodes recognize format 04. With no
/// commitment, or with two or more, the coinbase has no binding.
pub fn extract_single_commitment(coinbase: &Transaction) -> Result<[u8; 32], CommitmentError> {
    versioned_commitment(coinbase).map(|(_, hash)| hash)
}

pub(super) fn versioned_commitment(
    coinbase: &Transaction,
) -> Result<(u8, [u8; 32]), CommitmentError> {
    let mut commitments = coinbase.outputs().iter().filter_map(commitment_from_output);
    let c = commitments
        .next()
        .ok_or(CommitmentError::MissingCommitmentOutput)?;
    if commitments.next().is_some() {
        return Err(CommitmentError::MultipleCommitmentOutputs);
    }
    Ok(c)
}

/// Returns `C` if `output` is a recognized commitment: value zero and a script
/// of exactly `6a 23 || "BP" || version || C` (decision-25).
///
/// Every other output is not a commitment, including another version, length,
/// push encoding, or value.
fn commitment_from_output(output: &Output) -> Option<(u8, [u8; 32])> {
    if !output.value.is_zero() {
        return None;
    }
    let [version @ 1..=4, hash @ ..] = output
        .lock_script
        .as_raw_bytes()
        .strip_prefix(&COMMITMENT_SCRIPT_PREFIX[..4])?
    else {
        return None;
    };
    if *version == 4 && !super::overlap::parity_enabled() {
        return None;
    }
    Some((*version, hash.try_into().ok()?))
}

/// A block's serialized coinbase and its index-0 txid and auth-data Merkle paths.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoinbasePaths {
    /// Serialized coinbase transaction.
    pub coinbase: Vec<u8>,
    /// Txid Merkle siblings for index 0.
    pub txid_siblings: Vec<[u8; 32]>,
    /// ZIP 244 auth-data Merkle siblings for index 0.
    pub auth_siblings: Vec<[u8; 32]>,
}

/// Serializes `block`'s coinbase and builds its index-0 Merkle paths.
pub fn coinbase_paths(block: &Block) -> Result<CoinbasePaths, CommitmentError> {
    let coinbase = block
        .transactions
        .first()
        .ok_or(CommitmentError::NotCoinbase)?;
    let coinbase_bytes = coinbase
        .zcash_serialize_to_vec()
        .map_err(|_| CommitmentError::InvalidCoinbaseEncoding)?;

    // One ZIP 244 pass per transaction gives both leaves.
    let leaves = block.transactions.iter().map(|tx| {
        let (txid, auth_digest) = tx.txid_and_auth_digest();
        (txid.0, auth_digest.unwrap_or(AUTH_DIGEST_PLACEHOLDER).0)
    });
    let (txid_siblings, auth_siblings) = index0_paths(leaves);

    Ok(CoinbasePaths {
        coinbase: coinbase_bytes,
        txid_siblings,
        auth_siblings,
    })
}

/// Builds the index-0 txid and auth-data Merkle paths of a block whose
/// transactions after the coinbase have the IDs `after_coinbase`.
///
/// No sibling on a path from leaf 0 covers leaf 0, so the paths hold for every
/// coinbase. A mining template builds them before its coinbase exists.
pub fn template_paths(after_coinbase: &[UnminedTxId]) -> (Vec<[u8; 32]>, Vec<[u8; 32]>) {
    // Leaf 0 is a placeholder for the coinbase, which no sibling reads.
    let coinbase = ([0; 32], [0; 32]);
    let leaves = after_coinbase.iter().map(|id| {
        let auth_digest = id.auth_digest().unwrap_or(AUTH_DIGEST_PLACEHOLDER);
        (id.mined_id().0, auth_digest.0)
    });
    index0_paths(std::iter::once(coinbase).chain(leaves))
}

/// Builds the index-0 txid and auth-data Merkle paths from each transaction's
/// `(txid, auth digest)` leaves, in block order.
fn index0_paths(
    leaves: impl Iterator<Item = ([u8; 32], [u8; 32])>,
) -> (Vec<[u8; 32]>, Vec<[u8; 32]>) {
    let (txids, mut auth_digests): (Vec<_>, Vec<_>) = leaves.unzip();
    let txid_siblings = index0_path(txids, hash_txid_pair);
    // ZIP 244 pads the auth-data leaves with zeros to a power of two.
    auth_digests.resize(auth_digests.len().next_power_of_two(), [0; 32]);
    let auth_siblings = index0_path(auth_digests, hash_auth_data_pair);
    (txid_siblings, auth_siblings)
}

/// Folds leaf 0 up its sibling path, joining nodes with `node`.
fn fold_index0(leaf: [u8; 32], siblings: &[[u8; 32]], node: MerkleNode) -> [u8; 32] {
    siblings
        .iter()
        .fold(leaf, |cur, sibling| node(&cur, sibling))
}

/// The sibling path from leaf 0 to the root of the Merkle tree over `level`.
/// Nodes join with `node`, and an odd last node joins with itself, as in the
/// transaction tree.
fn index0_path(mut level: Vec<[u8; 32]>, node: MerkleNode) -> Vec<[u8; 32]> {
    let mut siblings = Vec::new();
    while level.len() > 1 {
        siblings.push(level[1]);
        level = level
            .chunks(2)
            .map(|pair| node(&pair[0], pair.last().expect("chunks(2) are never empty")))
            .collect();
    }
    siblings
}

/// Joins two Merkle tree nodes into their parent.
type MerkleNode = fn(&[u8; 32], &[u8; 32]) -> [u8; 32];

/// Errors produced when building or verifying a BPv1 coinbase commitment.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Error)]
pub enum CommitmentError {
    /// Block height is below NU7 (decision-9).
    #[error("BPv1 commitment binding supports post-NU7 blocks only")]
    UnsupportedNetworkUpgrade,
    /// The coinbase is empty or longer than the W2 coinbase bound.
    #[error("coinbase exceeds profile bounds")]
    CoinbaseOutOfBounds,
    /// Merkle path depth did not match `ceil(log2(tx_count))`.
    #[error("expected Merkle path depth {expected}, got txid={txid} auth={auth}")]
    WrongPathDepth {
        /// Expected depth from `coding.tx_count`.
        expected: usize,
        /// Supplied txid sibling count.
        txid: usize,
        /// Supplied auth-data sibling count.
        auth: usize,
    },
    /// Coinbase transaction failed bounded canonical deserialization.
    #[error("coinbase transaction failed bounded deserialization")]
    InvalidCoinbaseEncoding,
    /// Trailing bytes remained after parsing the coinbase transaction.
    #[error("trailing bytes after coinbase transaction")]
    TrailingCoinbaseBytes,
    /// Coinbase is not a v6 or v7 transaction (decision-9).
    #[error("coinbase must be a v6 or v7 transaction")]
    UnsupportedCoinbaseVersion,
    /// Supplied transaction is not a coinbase transaction.
    #[error("transaction is not a coinbase")]
    NotCoinbase,
    /// Index-0 txid Merkle path did not reproduce `header.merkle_root`.
    #[error("coinbase txid Merkle path mismatch")]
    TxidPathMismatch,
    /// Recomputed `hashBlockCommitments` did not match `header.commitment_bytes`.
    #[error("header block commitment mismatch")]
    BlockCommitmentMismatch,
    /// The coinbase holds no recognized commitment output.
    #[error("coinbase has no BPv1 commitment output")]
    MissingCommitmentOutput,
    /// The coinbase holds two or more recognized commitment outputs.
    #[error("coinbase has multiple BPv1 commitment outputs")]
    MultipleCommitmentOutputs,
    /// Recomputed commitment hash `C` did not equal the coinbase output's `C`.
    #[error("recomputed commitment hash C mismatch")]
    CommitmentHashMismatch,
    /// The entry lengths or the part tree disagree with the layout.
    #[error("invalid compact BPv1 metadata")]
    InvalidCompact,
}
