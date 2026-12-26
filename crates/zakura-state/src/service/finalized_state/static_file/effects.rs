//! Read effect data from finalized rows. Only the recovery decoder can use
//! these bytes, because skipped proof and signature ranges are zero-filled.
//! Offsets are checked by BatchPlan before splitting a buffer across workers.

use super::read_exact_at;
use std::{fs::File, io, sync::LazyLock};
use zakura_chain::recovery_tree::layout;
use zakura_chain::serialization::{CompactSizeMessage, ZcashDeserialize};

// Below this size the additional requests rarely pay for themselves.
const SPLIT_ROW: u64 = 96 * 1024;
const MIN_GAP: usize = 64 * 1024;
const READ_AHEAD: usize = 4096;
// A row of many transparent inputs or outputs has a length every few hundred
// bytes. Reading further ahead for each one keeps such a row to a few requests.
// Stopping at the smallest skipped gap bounds how much of a proof this loads.
const MAX_READ_AHEAD: usize = MIN_GAP;
const PARTITION_BYTES: usize = 2 * 1024 * 1024;

// Share the sparse I/O workers across all in-flight batches. Splitting at
// row boundaries lets independent disk requests overlap without copying.
static READERS: LazyLock<Option<rayon::ThreadPool>> = LazyLock::new(|| {
    rayon::ThreadPoolBuilder::new()
        .num_threads(16)
        .thread_name(|i| format!("recovery-io-{i}"))
        .build()
        .inspect_err(|error| {
            tracing::warn!(?error, "can't start threads to read archived transactions")
        })
        .ok()
});

/// What a sparse read asked the file for.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Requested {
    /// The bytes requested. Skipped proofs and signatures make this less than the batch.
    pub(super) bytes: usize,
    /// The separate requests.
    pub(super) reads: usize,
}

impl Requested {
    fn and(self, other: Self) -> Self {
        Self {
            bytes: self.bytes + other.bytes,
            reads: self.reads + other.reads,
        }
    }
}

/// The cost of reading each short row separately exceeds the bytes saved.
/// Keep them in one contiguous read, even between two large transactions.
pub(super) fn read(file: &File, offsets: &[u64], bytes: &mut [u8]) -> io::Result<Requested> {
    if !offsets
        .windows(2)
        .any(|pair| pair[1] - pair[0] >= SPLIT_ROW)
    {
        read_exact_at(file, bytes, offsets[0])?;
        return Ok(Requested {
            bytes: bytes.len(),
            reads: 1,
        });
    }
    // This handle is private to this batch. Do not change the node's readahead.
    #[cfg(target_os = "linux")]
    let _ = rustix::fs::fadvise(file, 0, None, rustix::fs::Advice::Random);
    match READERS.as_ref() {
        Some(pool) => pool.install(|| partition(file, offsets, bytes)),
        None => read_rows(file, offsets, bytes),
    }
}

/// Where `offset` is in a buffer that starts at the file offset `base`.
fn buffer_index(base: u64, offset: u64) -> usize {
    // The plan checked that the offsets increase and end where the buffer does,
    // and the length of a buffer is a `usize`, so this cast keeps the value.
    (offset - base) as usize
}

fn partition(file: &File, offsets: &[u64], bytes: &mut [u8]) -> io::Result<Requested> {
    if bytes.len() <= PARTITION_BYTES || offsets.len() <= 2 {
        return read_rows(file, offsets, bytes);
    }
    // A `usize` has at most 64 bits on every supported target, so this cast keeps the value.
    let halfway = offsets[0] + (bytes.len() / 2) as u64;
    let mid = offsets
        .partition_point(|&offset| offset < halfway)
        .min(offsets.len() - 2);
    let (left, right) = bytes.split_at_mut(buffer_index(offsets[0], offsets[mid]));
    let (a, b) = rayon::join(
        || partition(file, &offsets[..=mid], left),
        || partition(file, &offsets[mid..], right),
    );
    Ok(a?.and(b?))
}

fn read_rows(file: &File, offsets: &[u64], bytes: &mut [u8]) -> io::Result<Requested> {
    let base = offsets[0];
    let mut reader = Reader {
        file,
        base,
        bytes,
        next_read: 0,
        pos: 0,
        end: 0,
        ahead: READ_AHEAD,
        requested: Requested::default(),
    };
    for pair in offsets.windows(2) {
        if pair[1] - pair[0] >= SPLIT_ROW {
            reader.pos = buffer_index(base, pair[0]);
            reader.end = buffer_index(base, pair[1]);
            reader.transaction()?;
        }
    }
    reader.fill_to(reader.bytes.len())?;
    Ok(reader.requested)
}

fn malformed() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid finalized transaction length",
    )
}

/// Walk the layout in order. Advancing pos defers a read. Only inspecting a
/// count or crossing a large authorization gap forces the pending bytes in.
struct Reader<'a> {
    file: &'a File,
    base: u64,
    bytes: &'a mut [u8],
    next_read: usize,
    pos: usize,
    end: usize,
    /// How far past the bytes it needs the next request reads.
    ahead: usize,
    requested: Requested,
}
impl Reader<'_> {
    fn fill_to(&mut self, end: usize) -> io::Result<()> {
        if self.next_read < end {
            let stop = (end + self.ahead).min(self.bytes.len());
            read_exact_at(
                self.file,
                &mut self.bytes[self.next_read..stop],
                // A `usize` has at most 64 bits on every supported target, so this cast keeps the value.
                self.base + self.next_read as u64,
            )?;
            self.requested.bytes += stop - self.next_read;
            self.requested.reads += 1;
            self.next_read = stop;
        }
        Ok(())
    }

    fn advance(&mut self, n: usize) -> io::Result<()> {
        if n > self.end - self.pos {
            return Err(malformed());
        }
        self.pos += n;
        Ok(())
    }

    fn count(&mut self) -> io::Result<usize> {
        // A valid CompactSizeMessage is at most five bytes.
        let needed = (self.pos + 5).min(self.end);
        if self.next_read < needed {
            self.fill_to(needed)?;
            // Only a run of lengths asks for bytes here again and again.
            self.ahead = (self.ahead * 2).min(MAX_READ_AHEAD);
        }
        let stop = self.next_read.min(self.end);
        let mut input = &self.bytes[self.pos..stop];
        let count = CompactSizeMessage::zcash_deserialize_from_slice(&mut input)
            .map_err(|_| malformed())?;
        self.pos = stop - input.len();
        Ok(count.into())
    }

    fn authorization(&mut self, len: usize) -> io::Result<()> {
        let start = self.pos;
        self.advance(len)?;
        if len >= MIN_GAP {
            self.fill_to(start)?;
            self.next_read = self.next_read.max(self.pos);
            // Another gap can follow, so read little of it.
            self.ahead = READ_AHEAD;
        }
        Ok(())
    }

    fn transaction(&mut self) -> io::Result<()> {
        // SPLIT_ROW guarantees a complete header. Unknown formats are read whole.
        // Large action bundles typically fit their effects and proof length
        // in the first 27% of a row. This is only a read hint. Counts below
        // determine which bytes to retain even when the estimate is wrong.
        self.ahead = READ_AHEAD;
        let prefix = (self.end - self.pos) * 27 / 100;
        self.fill_to(self.pos + prefix.saturating_sub(READ_AHEAD).max(layout::HEADER))?;
        let bundles = match &self.bytes[self.pos..self.pos + 4] {
            [5, 0, 0, 128] => 1,
            [6, 0, 0, 128] => 2,
            _ => return Ok(()),
        };
        self.advance(layout::HEADER)?;
        for _ in 0..self.count()? {
            self.advance(36)?;
            let script = self.count()?;
            self.advance(script + 4)?;
        }
        for _ in 0..self.count()? {
            self.advance(8)?;
            let script = self.count()?;
            self.advance(script)?;
        }
        let spends = self.count()?;
        self.advance(layout::SPEND * spends)?;
        let outputs = self.count()?;
        self.advance(layout::OUTPUT * outputs)?;
        if spends + outputs > 0 {
            self.advance(8 + 32 * usize::from(spends > 0))?;
            self.authorization(layout::sapling_authorization(spends, outputs))?;
        }
        for _ in 0..bundles {
            let actions = self.count()?;
            if actions > 0 {
                self.advance(layout::ACTION * actions + layout::ACTION_TAIL)?;
                let proof = self.count()?;
                self.authorization(layout::action_authorization(actions, proof))?;
            }
        }
        if self.pos != self.end {
            return Err(malformed());
        }
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn short_gaps_are_merged_and_large_proofs_are_skipped() {
        // A synthetic v6 row with one Sapling output and two large action bundles.
        let mut tx = vec![0; 20];
        tx[..4].copy_from_slice(&0x80000006u32.to_le_bytes());
        tx.extend([0, 0, 0, 1]);
        tx.extend(vec![1; 756 + 8 + 192 + 64]);
        let mut proofs = vec![];
        for _ in 0..2 {
            tx.push(100);
            tx.extend(vec![2; 820 * 100 + 41]);
            tx.push(254);
            tx.extend(229920u32.to_le_bytes());
            proofs.push(tx.len());
            tx.extend(vec![3; 229920 + 64 * 101]);
        }
        let mut file = tempfile::tempfile().unwrap();
        let mut bytes = vec![7; 5000];
        bytes.extend(&tx);
        bytes.extend(vec![9; 4000]);
        file.write_all(&bytes).unwrap();
        let mut readback = vec![0; bytes.len()];
        read(
            &file,
            &[0, 5000, (5000 + tx.len()) as u64, bytes.len() as u64],
            &mut readback,
        )
        .unwrap();
        assert_eq!(&readback[..5000 + proofs[0]], &bytes[..5000 + proofs[0]]);
        for offset in proofs {
            assert_eq!(readback[5000 + offset + 150_000], 0);
            assert_eq!(readback[5000 + offset - 6], 2);
        }
        assert_eq!(&readback[5000 + tx.len()..], &bytes[5000 + tx.len()..]);
        let mut short = vec![0; 9000];
        read(&file, &[0, 5000, 9000], &mut short).unwrap();
        assert_eq!(&short, &bytes[..9000]);
    }
    use zakura_chain::{
        block::{Block, Height},
        parameters::NetworkUpgrade::Nu6_3,
        recovery_tree::{Ironwood, Orchard, RecoveryLeaves, RecoveryPool, Sapling},
        serialization::{ZcashDeserializeInto, ZcashSerialize},
        transaction::{LockTime, Transaction},
    };
    use zakura_test::vectors::{MAINNET_BLOCKS, TESTNET_BLOCKS};

    #[test]
    fn sparse_replay_with_all_three_pools() {
        let mut sapling = None;
        let mut orchard = None;
        let mut actions = Vec::new();
        for bytes in MAINNET_BLOCKS.values().chain(TESTNET_BLOCKS.values()) {
            let block = bytes.zcash_deserialize_into::<Block>().unwrap();
            for tx in block.transactions {
                if let Transaction::V5 {
                    sapling_shielded_data,
                    orchard_shielded_data,
                    ..
                } = tx.as_ref()
                {
                    if tx.sapling_outputs().count() > 0 {
                        sapling = sapling_shielded_data.clone();
                    }
                    if let Some(bundle) = orchard_shielded_data {
                        orchard = Some(bundle.clone());
                        for action in bundle.actions.iter() {
                            if actions.len() == 4 {
                                break;
                            }
                            if !actions.contains(action) {
                                actions.push(action.clone());
                            }
                        }
                    }
                }
            }
            if sapling.is_some() && actions.len() >= 4 {
                break;
            }
        }
        // Give each pool a different pair of alternating actions so a swap
        // or reversal changes the expected leaves. Both proofs span a hole.
        let mut bundle = *orchard.expect("vector containing an Orchard bundle");
        bundle.proof.0 = vec![3; orchard::Proof::expected_proof_size(100)];
        let large_bundle = |pair: &[zakura_chain::orchard::AuthorizedAction]| {
            let mut data = bundle.clone();
            data.actions = pair
                .iter()
                .cycle()
                .take(100)
                .cloned()
                .collect::<Vec<_>>()
                .try_into()
                .unwrap();
            data
        };
        let tx = Transaction::V6 {
            network_upgrade: Nu6_3,
            lock_time: LockTime::unlocked(),
            expiry_height: Height(1),
            inputs: vec![],
            outputs: vec![],
            sapling_shielded_data: Some(sapling.expect("vector containing a Sapling output")),
            orchard_shielded_data: Some(Box::new(large_bundle(&actions[..2]))),
            ironwood_shielded_data: Some(large_bundle(&actions[2..4])),
        };
        let bytes = tx.zcash_serialize_to_vec().unwrap();
        let original = RecoveryLeaves {
            sapling: Sapling::leaves(&tx).collect(),
            orchard: Orchard::leaves(&tx).collect(),
            ironwood: Ironwood::leaves(&tx).collect(),
        };
        assert!(!original.sapling.is_empty());
        assert_ne!(original.orchard.first(), original.orchard.last());
        assert_ne!(original.ironwood.first(), original.ironwood.last());
        assert_ne!(&original.orchard[0][..64], &original.ironwood[0]);
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(&bytes).unwrap();
        let mut buf = vec![0; bytes.len()];
        let loaded = read(&file, &[0, bytes.len() as u64], &mut buf).unwrap();
        assert!(loaded.bytes < bytes.len());
        assert_ne!(&buf[bytes.len() - 64..], &bytes[bytes.len() - 64..]);

        let root = std::iter::once(tx.hash()).collect();
        let decode = |row: &[u8]| RecoveryLeaves::from_finalized_block(root, std::iter::once(row));
        assert_eq!(decode(&buf).unwrap(), original);
        let index = buf
            .windows(116)
            .position(|w| w == original.sapling[0])
            .unwrap();
        buf[index] ^= 1;
        assert!(decode(&buf).is_err());
    }

    #[test]
    fn corrupt_lengths_cannot_consume_the_next_row() {
        let size = SPLIT_ROW as usize;
        let mut bytes = vec![0; size + 2048];
        bytes[..4].copy_from_slice(&0x80000005u32.to_le_bytes());
        bytes[20..25].copy_from_slice(&[254, 0, 0, 1, 0]);
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(&bytes).unwrap();
        let err = read(&file, &[0, SPLIT_ROW, bytes.len() as u64], &mut bytes).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn adjacent_rows_survive_partitioning_at_a_nonzero_offset() {
        let mut file = tempfile::tempfile().unwrap();
        let bytes = vec![7; PARTITION_BYTES + 789];
        file.write_all(&bytes).unwrap();
        let mut copy = vec![0; bytes.len() - 17];
        let offsets = [17, 18, 19, PARTITION_BYTES as u64, bytes.len() as u64];
        assert_eq!(read(&file, &offsets, &mut copy).unwrap().bytes, copy.len());
        assert_eq!(copy, &bytes[17..]);
    }

    #[test]
    fn a_row_of_many_transparent_inputs_takes_few_reads() {
        // 13,000 inputs put a script length every 152 bytes of a 1.9 MiB row.
        let mut tx = vec![0; 20];
        tx[..4].copy_from_slice(&0x80000005u32.to_le_bytes());
        tx.push(253);
        tx.extend(13_000u16.to_le_bytes());
        for _ in 0..13_000 {
            tx.extend([1; 36]);
            tx.push(107);
            tx.extend([2; 107 + 4]);
        }
        // No outputs, Sapling spends, Sapling outputs or actions.
        tx.extend([0; 4]);
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(&tx).unwrap();
        let mut buf = vec![0; tx.len()];
        let loaded = read(&file, &[0, tx.len() as u64], &mut buf).unwrap();
        assert_eq!(buf, tx);
        assert_eq!(loaded.bytes, tx.len());
        // A fixed read-ahead of 4 KiB took 340 requests.
        assert!(loaded.reads <= 40, "{} requests", loaded.reads);
    }
}
