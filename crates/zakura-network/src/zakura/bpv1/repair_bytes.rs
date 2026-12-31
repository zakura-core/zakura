//! What each byte that a receiver got for a block's parts was good for.

use std::{collections::HashMap, time::Instant};

use super::{
    boundary::Repair,
    slices::{has, Layout},
    wire::{PartForm, SLICES_HEAD_BYTES},
};
use crate::zakura::FRAME_HEADER_BYTES;

/// One receiver's repair traffic for one block, in bytes. The first five fields
/// after the misses add up to `wire`.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct RepairBytes {
    transactions: usize,
    missing_transactions: usize,
    body: usize,
    /// The body bytes that the pool lacked.
    pub(super) missing: usize,
    /// The first copy of missing bytes, and the parity that stands in for them.
    pub(super) useful: usize,
    /// Bytes that came before, in any form.
    pub(super) duplicate: usize,
    /// Bytes that the pool held, and parity past what its stripe lacked.
    pub(super) excess: usize,
    pub(super) proofs: usize,
    /// Frame headers, block and request ids, and masks.
    pub(super) framing: usize,
    /// All received part frames.
    pub(super) wire: usize,
    /// All sent requests and interest messages.
    requests: usize,
    whole_parts: usize,
    parity_parts: usize,
    slices: usize,
    /// Parts that came whole after some of their slices.
    fallbacks: usize,
    /// Part frames past what the trace records. The counts are too low if there
    /// are any.
    unrecorded: usize,
    first_useful: Option<Instant>,
}

impl RepairBytes {
    /// Counts `repair` for a receiver whose pool `holds` some of the block's
    /// transactions, by their place after the coinbase.
    pub(super) fn count(layout: &Layout, repair: &Repair, holds: impl Fn(usize) -> bool) -> Self {
        let coding = layout.coding();
        let mut count = Self {
            requests: repair.request_bytes,
            unrecorded: repair.unrecorded,
            ..Self::default()
        };
        // The missing bytes of each stripe, and its distinct parity.
        let mut stripes = HashMap::<u32, (usize, usize)>::new();
        // Per part, whether each of its transactions still lacks its bytes.
        let mut lacks = HashMap::<u32, Vec<bool>>::new();
        let mut last = None;
        for index in 0..coding.total_parts().unwrap() {
            let Some(part) = layout.part(index) else {
                continue;
            };
            let (stripe, _) = coding.split_index(index).unwrap();
            count.body += part.len();
            for tx in layout.span(&part) {
                let lacks_tx = !holds(tx);
                lacks.entry(index).or_default().push(lacks_tx);
                if lacks_tx {
                    let bytes = layout.cut(&part, tx).len();
                    count.missing += bytes;
                    stripes.entry(stripe).or_default().0 += bytes;
                }
            }
            last = last.max(Some(layout.span(&part).end));
        }
        count.transactions = last.unwrap_or(0);
        count.missing_transactions = (0..count.transactions).filter(|tx| !holds(*tx)).count();

        // The transactions of each part whose bytes came.
        let mut came = HashMap::<u32, Vec<bool>>::new();
        let mut sliced = HashMap::<u32, bool>::new();
        for frame in &repair.frames {
            count.wire += frame.bytes;
            let (stripe, slot) = coding.split_index(frame.index).unwrap();
            let mut head = FRAME_HEADER_BYTES + 36;
            let payload = coding.wire_len(frame.index).unwrap() as usize;
            if frame.form == PartForm::Proven {
                count.proofs += frame.bytes - head - payload;
            }
            if slot >= coding.k {
                count.framing += head;
                count.parity_parts += 1;
                if came.insert(frame.index, Vec::new()).is_some() {
                    count.duplicate += payload;
                } else {
                    stripes.entry(stripe).or_default().1 += payload;
                }
                continue;
            }
            let part = layout.part(frame.index).unwrap();
            let span = layout.span(&part);
            let slices = frame.form == PartForm::Slices;
            if slices {
                head = FRAME_HEADER_BYTES + SLICES_HEAD_BYTES + span.len().div_ceil(8);
                count.slices += 1;
                sliced.entry(frame.index).or_insert(true);
            } else {
                count.whole_parts += 1;
                let after = sliced.get_mut(&frame.index);
                count.fallbacks += usize::from(after.is_some_and(std::mem::take));
            }
            count.framing += head;
            let came = came
                .entry(frame.index)
                .or_insert_with(|| vec![false; span.len()]);
            for (at, tx) in span.enumerate() {
                if slices && !has(&frame.mask, at) {
                    continue;
                }
                let bytes = layout.cut(&part, tx).len();
                if std::mem::replace(&mut came[at], true) {
                    count.duplicate += bytes;
                } else if lacks[&frame.index][at] {
                    count.useful += bytes;
                    count.first_useful = count.first_useful.or(Some(frame.at.into_std()));
                    stripes.entry(stripe).or_default().0 -= bytes;
                } else {
                    count.excess += bytes;
                }
            }
        }
        // Parity stands in for the bytes that no source brought.
        for (missing, parity) in stripes.values() {
            let useful = parity.min(missing);
            count.useful += useful;
            count.excess += parity - useful;
        }
        count
    }

    /// Whether the receiver neither asked for parts nor got any.
    pub(super) fn is_empty(&self) -> bool {
        self.wire == 0 && self.requests == 0
    }

    /// The JSON fields of these counts, each after a comma.
    pub(super) fn json(&self, start: Instant) -> String {
        let count = |part: usize, whole: usize| 1.0 - part as f64 / whole.max(1) as f64;
        let first = self.first_useful.map_or("null".to_owned(), |at| {
            let ms = at.saturating_duration_since(start).as_secs_f64() * 1e3;
            format!("{ms:.3}")
        });
        format!(
            ",\"first_useful\":{first},\"overlap_txs\":{:.4},\"overlap_bytes\":{:.4},\
             \"repair\":{{\"missing\":{},\"useful\":{},\"duplicate\":{},\"excess\":{},\
             \"proofs\":{},\"framing\":{},\"wire\":{},\"requests\":{},\"whole_parts\":{},\
             \"parity_parts\":{},\"slices\":{},\"fallbacks\":{},\"unrecorded\":{}}}",
            count(self.missing_transactions, self.transactions),
            count(self.missing, self.body),
            self.missing,
            self.useful,
            self.duplicate,
            self.excess,
            self.proofs,
            self.framing,
            self.wire,
            self.requests,
            self.whole_parts,
            self.parity_parts,
            self.slices,
            self.fallbacks,
            self.unrecorded
        )
    }
}
