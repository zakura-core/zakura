//! Private parity v6. P authenticates forwarded symbols independently of the
//! source roots S and the ordered transaction lengths and hints T.
use super::{digest, Digest, Layout, Stripe, MAX_AFTER_COINBASE, MAX_BYTES};
use zakura_rt::collections::HashMap;

const PARITY: u8 = 5;
const SOURCE: u8 = 6;
const TRANSACTIONS: u8 = 7;
const PARENT: u8 = 8;
pub(in crate::zakura::bpv1) const DESCRIPTOR_BYTES: usize = 3 * 32;

#[derive(Clone, Copy)]
pub(in crate::zakura::bpv1) struct Descriptor([u8; DESCRIPTOR_BYTES]);

pub(in crate::zakura::bpv1) struct Sections {
    pub(in crate::zakura::bpv1) descriptor: Descriptor,
    pub(in crate::zakura::bpv1) parity: Vec<u8>,
    pub(in crate::zakura::bpv1) metadata: Vec<u8>,
    pub(in crate::zakura::bpv1) width: usize,
}

impl Sections {
    pub(in crate::zakura::bpv1) fn new(
        layout: &Layout,
        stripes: &[Stripe],
        width: usize,
    ) -> Option<Self> {
        if stripes.len() != layout.stripes || !matches!(width, 5 | 6 | 8) {
            return None;
        }
        let parity = stripes.iter().flat_map(|s| s.tree[1]).collect::<Vec<_>>();
        let mut metadata = stripes.iter().flat_map(|s| s.source).collect::<Vec<_>>();
        let tx_start = metadata.len();
        metadata.extend_from_slice(&transactions(layout, width)?);
        if metadata.len() > MAX_BYTES || metadata.len().checked_add(33)? > 600_000 {
            return None;
        }
        let (sources, tx) = metadata.split_at(tx_start);
        let descriptor = Descriptor::new(&parity, sources, tx);
        Some(Self {
            descriptor,
            parity,
            metadata,
            width,
        })
    }
}

impl Descriptor {
    fn new(parity: &[u8], sources: &[u8], tx: &[u8]) -> Self {
        let mut bytes = [0; DESCRIPTOR_BYTES];
        bytes[..32].copy_from_slice(&digest(PARITY, &[parity]));
        bytes[32..64].copy_from_slice(&digest(SOURCE, &[sources]));
        bytes[64..].copy_from_slice(&digest(TRANSACTIONS, &[tx]));
        Self(bytes)
    }

    pub(in crate::zakura::bpv1) fn root(&self) -> Digest {
        digest(PARENT, &[&self.0])
    }

    pub(in crate::zakura::bpv1) fn append(&self, header: &mut Vec<u8>) {
        header.extend_from_slice(&self.0);
    }

    pub(in crate::zakura::bpv1) fn split(envelope: &[u8]) -> Option<(&[u8], Self)> {
        let (header, tail) = envelope.split_at(envelope.len().checked_sub(DESCRIPTOR_BYTES)?);
        Some((header, Self(tail.try_into().ok()?)))
    }

    pub(in crate::zakura::bpv1) fn parity(
        &self,
        bytes: &[u8],
        stripes: usize,
    ) -> Option<Vec<Digest>> {
        if bytes.len() != stripes.checked_mul(32)? || digest(PARITY, &[bytes]) != self.0[..32] {
            return None;
        }
        roots(bytes)
    }

    pub(in crate::zakura::bpv1) fn metadata(
        &self,
        bytes: &[u8],
        stripes: usize,
        count: usize,
        body: usize,
        r: usize,
    ) -> Option<(Layout, Vec<Digest>)> {
        if bytes.len() > MAX_BYTES {
            return None;
        }
        let (sources, tx) = bytes.split_at_checked(stripes.checked_mul(32)?)?;
        if digest(SOURCE, &[sources]) != self.0[32..64]
            || digest(TRANSACTIONS, &[tx]) != self.0[64..]
        {
            return None;
        }
        let layout = parse_transactions(tx, count, body, r)?;
        if layout.stripes != stripes {
            return None;
        }
        Some((layout, roots(sources)?))
    }
}

fn roots(bytes: &[u8]) -> Option<Vec<Digest>> {
    bytes.chunks_exact(32).map(|b| b.try_into().ok()).collect()
}

fn leb_size(n: u32) -> usize {
    usize::try_from((32 - n.leading_zeros()).max(1).div_ceil(7))
        .expect("u32 needs at most five bytes")
}

/// Choose the shortest encoding. A lower mode wins a size tie.
fn choose(lengths: &[u32]) -> Option<(u8, u32, usize)> {
    let first = *lengths.first()?;
    if lengths.iter().all(|&n| n == first) {
        let size = leb_size(first) * lengths.len();
        return Some((if size < 4 { 2 } else { 0 }, first, 0));
    }
    let mut frequency = HashMap::new();
    let mut leb = 0;
    let mut common = first;
    let mut most = 0;
    for &n in lengths {
        leb += leb_size(n);
        let count = frequency.entry(n).or_insert(0usize);
        *count += 1;
        if *count > most || (*count == most && n < common) {
            most = *count;
            common = n;
        }
    }
    let exceptions = lengths.len() - most;
    let (_, mode) = [(8 + 8 * exceptions, 1), (leb, 2), (4 * lengths.len(), 3)]
        .into_iter()
        .min()?;
    Some((mode, common, exceptions))
}

fn transactions(layout: &Layout, width: usize) -> Option<Vec<u8>> {
    let lengths = layout
        .hints
        .iter()
        .map(|(len, _)| u32::try_from(*len).ok())
        .collect::<Option<Vec<_>>>()?;
    let (mode, common, exceptions) = choose(&lengths)?;
    let mut tx = Vec::with_capacity(2 + lengths.len() * (4 + width));
    tx.extend([u8::try_from(width).ok()?, mode]);
    match mode {
        0 => tx.extend(common.to_le_bytes()),
        1 => {
            tx.extend(common.to_le_bytes());
            tx.extend(u32::try_from(exceptions).ok()?.to_le_bytes());
            for (i, n) in lengths.into_iter().enumerate() {
                if n != common {
                    tx.extend(u32::try_from(i).ok()?.to_le_bytes());
                    tx.extend(n.to_le_bytes());
                }
            }
        }
        2 => {
            for mut n in lengths {
                while n >= 128 {
                    tx.push(n.to_le_bytes()[0] | 128);
                    n >>= 7;
                }
                tx.push(n.to_le_bytes()[0]);
            }
        }
        3 => {
            for n in lengths {
                tx.extend(n.to_le_bytes());
            }
        }
        _ => return None,
    }
    for (_, hint) in &layout.hints {
        tx.extend_from_slice(&hint[..width]);
    }
    Some(tx)
}

fn read_u32(bytes: &mut &[u8]) -> Option<u32> {
    let (word, tail) = bytes.split_first_chunk()?;
    *bytes = tail;
    Some(u32::from_le_bytes(*word))
}

fn read_leb(bytes: &mut &[u8]) -> Option<u32> {
    let mut n = 0;
    for shift in (0..=28).step_by(7) {
        let b = *bytes.split_off_first()?;
        if shift == 28 && b > 15 {
            return None;
        }
        n |= u32::from(b & 127) << shift;
        if b < 128 {
            return (shift == 0 || b != 0).then_some(n);
        }
    }
    None
}

fn parse_transactions(bytes: &[u8], count: usize, body: usize, r: usize) -> Option<Layout> {
    if count == 0 || count > usize::try_from(MAX_AFTER_COINBASE).ok()? {
        return None;
    }
    let (&[width, mode], payload) = bytes.split_first_chunk()?;
    let width = usize::from(width);
    if !matches!(width, 5 | 6 | 8) {
        return None;
    }
    let (mut lens, hints) = payload.split_at(payload.len().checked_sub(count.checked_mul(width)?)?);
    let mut default = None;
    let lengths: Vec<u32> = match mode {
        0 => vec![read_u32(&mut lens)?; count],
        1 => {
            let common = read_u32(&mut lens)?;
            default = Some(common);
            let n = usize::try_from(read_u32(&mut lens)?).ok()?;
            if n > count || lens.len() != n.checked_mul(8)? {
                return None;
            }
            let mut lengths = vec![common; count];
            let mut next = 0;
            for _ in 0..n {
                let i = usize::try_from(read_u32(&mut lens)?).ok()?;
                let value = read_u32(&mut lens)?;
                if i < next || i >= count || value == common {
                    return None;
                }
                lengths[i] = value;
                next = i + 1;
            }
            lengths
        }
        2 => (0..count)
            .map(|_| read_leb(&mut lens))
            .collect::<Option<_>>()?,
        3 => (0..count)
            .map(|_| read_u32(&mut lens))
            .collect::<Option<_>>()?,
        _ => return None,
    };
    if !lens.is_empty() {
        return None;
    }
    let (canonical, common, _) = choose(&lengths)?;
    if canonical != mode || default.is_some_and(|n| n != common) {
        return None;
    }
    let mut sum = 0usize;
    let entries = hints
        .chunks_exact(width)
        .zip(lengths)
        .map(|(prefix, len)| {
            let mut hint = [0; 8];
            hint[..width].copy_from_slice(prefix);
            let n = usize::try_from(len).ok()?;
            sum = sum.checked_add(n)?;
            Some((n, hint))
        })
        .collect::<Option<_>>()?;
    if sum != body {
        return None;
    }
    let mut layout = Layout::new(64, r, entries, body)?;
    layout.hint_width = width;
    Some(layout)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn layout(lengths: &[usize]) -> Layout {
        Layout::new(
            64,
            64,
            lengths
                .iter()
                .enumerate()
                .map(|(j, &n)| (n, j.to_le_bytes()))
                .collect(),
            lengths.iter().sum(),
        )
        .unwrap()
    }

    #[test]
    fn descriptor_golden_vector_and_tampering() {
        let d = Descriptor::new(&[1; 32], &[2; 32], &[3; 32]);
        assert_eq!(
            d.root(),
            [
                252, 86, 159, 238, 186, 128, 6, 73, 144, 245, 122, 37, 16, 6, 232, 26, 84, 212,
                235, 141, 66, 147, 169, 50, 49, 66, 1, 1, 68, 214, 208, 111
            ]
        );
        let mut envelope = vec![0, 1];
        d.append(&mut envelope);
        assert_eq!(Descriptor::split(&envelope).unwrap().0, &[0, 1]);
        for offset in [2, 34, 66] {
            envelope[offset] ^= 1;
            assert_ne!(Descriptor::split(&envelope).unwrap().1.root(), d.root());
            envelope[offset] ^= 1;
        }
        assert!(Descriptor::split(&[0; 95]).is_none());
        assert!(d.parity(&[1; 31], 1).is_none());
        assert!(d.parity(&[2; 32], 1).is_none());
    }

    #[test]
    fn encoding_modes_and_malformed_lengths() {
        assert_eq!(choose(&[128, 128]), Some((0, 128, 0)));
        assert_eq!(choose(&[129, 128]), Some((2, 128, 1)));
        assert_eq!(choose(&[u32::MAX, u32::MAX - 1]).unwrap().0, 3);
        let mut lengths = [7990; 20];
        lengths[1] = 7991;
        lengths[4] = 7992;
        let mut bytes = transactions(&layout(&lengths), 6).unwrap();
        assert_eq!(&bytes[..10], &[6, 1, 54, 31, 0, 0, 2, 0, 0, 0]);
        let valid = |data: &[u8]| parse_transactions(data, 20, lengths.iter().sum(), 64).is_some();
        assert!(valid(&bytes));
        for (index, bad) in [(0, 7), (1, 4), (6, 21), (18, 1), (18, 20), (14, 54)] {
            let mut wrong = bytes.clone();
            wrong[index] = bad;
            assert!(!valid(&wrong));
        }
        assert!(!valid(&bytes[1..]));
        bytes.push(0);
        assert!(!valid(&bytes));
        assert_eq!(read_leb(&mut &[128, 1][..]), Some(128));
        assert_eq!(read_leb(&mut &[255, 255, 255, 255, 15][..]), Some(u32::MAX));
        for bad in [&[128, 0][..], &[128], &[255, 255, 255, 255, 16]] {
            assert_eq!(read_leb(&mut &bad[..]), None);
        }
    }

    #[test]
    fn sections_rebuild_packed_and_spanning_layout() {
        let sizes = [120, 147, 8192, 18900, 7990];
        let l = layout(&sizes);
        for width in [5, 6, 8] {
            let tx = transactions(&l, width).unwrap();
            assert_eq!(&tx[..5], &[u8::try_from(width).unwrap(), 2, 120, 147, 1]);
            let d = Descriptor::new(&[7; 32], &[8; 32], &tx);
            let mut meta = [[8; 32].as_slice(), &tx].concat();
            let parse = |bytes: &[u8]| d.metadata(bytes, 1, sizes.len(), sizes.iter().sum(), 64);
            assert_eq!(d.parity(&[7; 32], 1).unwrap(), vec![[7; 32]]);
            let (out, roots) = parse(&meta).unwrap();
            assert_eq!(roots, vec![[8; 32]]);
            assert_eq!(out.hints, l.hints);
            assert_eq!(out.symbols, l.symbols);
            assert_eq!(out.hint_width, width);
            assert!(d.metadata(&meta, 1, sizes.len(), 1, 64).is_none());
            for i in [0, 32, meta.len() - 1] {
                meta[i] ^= 1;
                assert!(parse(&meta).is_none());
                meta[i] ^= 1;
            }
        }
    }

    #[test]
    fn workload_lengths_and_hint_sizes() {
        if MAX_AFTER_COINBASE < 32_039 {
            return;
        }
        let l = layout(&vec![7990; 32_039]);
        for (width, total) in [(8, 288382), (6, 224304), (5, 192265)] {
            let tx = transactions(&l, width).unwrap();
            assert_eq!(&tx[..6], &[u8::try_from(width).unwrap(), 0, 54, 31, 0, 0]);
            assert_eq!(tx.len() + l.stripes * 64, total);
            assert_eq!(
                parse_transactions(&tx, 32039, 32039 * 7990, 64)
                    .unwrap()
                    .hints,
                l.hints
            );
        }
    }
}
