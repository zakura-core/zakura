//! Parity v6. P authenticates forwarded symbols independently of the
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
}

impl Sections {
    pub(in crate::zakura::bpv1) fn new(layout: &Layout, stripes: &[Stripe]) -> Option<Self> {
        if stripes.len() != layout.stripes {
            return None;
        }
        let parity = stripes.iter().flat_map(|s| s.tree[1]).collect::<Vec<_>>();
        let mut metadata = stripes.iter().flat_map(|s| s.source).collect::<Vec<_>>();
        let tx_start = metadata.len();
        metadata.extend_from_slice(&transactions(layout)?);
        if metadata.len() > MAX_BYTES || metadata.len().checked_add(33)? > 600_000 {
            return None;
        }
        let (sources, tx) = metadata.split_at(tx_start);
        let descriptor = Descriptor::new(&parity, sources, tx);
        Some(Self {
            descriptor,
            parity,
            metadata,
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

    pub(in crate::zakura::bpv1) fn matches_parity(&self, bytes: &[u8], stripes: usize) -> bool {
        stripes.checked_mul(32) == Some(bytes.len()) && digest(PARITY, &[bytes]) == self.0[..32]
    }

    pub(in crate::zakura::bpv1) fn parity(
        &self,
        bytes: &[u8],
        stripes: usize,
    ) -> Option<Vec<Digest>> {
        self.matches_parity(bytes, stripes).then(|| roots(bytes))?
    }

    pub(in crate::zakura::bpv1) fn checked_metadata<'a>(
        &self,
        bytes: &'a [u8],
        stripes: usize,
    ) -> Option<(&'a [u8], &'a [u8])> {
        if bytes.len() > MAX_BYTES {
            return None;
        }
        let (sources, tx) = bytes.split_at_checked(stripes.checked_mul(32)?)?;
        if digest(SOURCE, &[sources]) != self.0[32..64]
            || digest(TRANSACTIONS, &[tx]) != self.0[64..]
        {
            return None;
        }
        Some((sources, tx))
    }

    pub(in crate::zakura::bpv1) fn metadata(
        &self,
        bytes: &[u8],
        stripes: usize,
        count: usize,
        body: usize,
        r: usize,
    ) -> Option<(Layout, Vec<Digest>)> {
        let (sources, tx) = self.checked_metadata(bytes, stripes)?;
        let layout = parse_transactions(tx, count, body, r)?;
        if layout.stripes != stripes {
            return None;
        }
        Some((layout, roots(sources)?))
    }
}

fn roots(bytes: &[u8]) -> Option<Vec<Digest>> {
    let (roots, tail) = bytes.as_chunks::<32>();
    tail.is_empty().then(|| roots.to_vec())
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

fn transactions(layout: &Layout) -> Option<Vec<u8>> {
    let lengths = layout
        .hints
        .iter()
        .map(|(len, _)| u32::try_from(*len).ok())
        .collect::<Option<Vec<_>>>()?;
    let (mode, common, exceptions) = choose(&lengths)?;
    let mut tx = Vec::with_capacity(2 + lengths.len() * 10);
    tx.extend([6, mode]);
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
        tx.extend_from_slice(hint);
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
    if width != 6 {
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
            let hint = prefix.try_into().ok()?;
            let n = usize::try_from(len).ok()?;
            sum = sum.checked_add(n)?;
            Some((n, hint))
        })
        .collect::<Option<_>>()?;
    if sum != body {
        return None;
    }
    Layout::new(64, r, entries, body)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn layout(lengths: &[usize]) -> Layout {
        Layout::new(
            64,
            68,
            lengths
                .iter()
                .enumerate()
                .map(|(j, &n)| (n, j.to_le_bytes()[..6].try_into().unwrap()))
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
        let mut bytes = transactions(&layout(&lengths)).unwrap();
        assert_eq!(&bytes[..10], &[6, 1, 54, 31, 0, 0, 2, 0, 0, 0]);
        let valid = |data: &[u8]| parse_transactions(data, 20, lengths.iter().sum(), 68).is_some();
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
        {
            let width = 6;
            let tx = transactions(&l).unwrap();
            assert_eq!(&tx[..5], &[u8::try_from(width).unwrap(), 2, 120, 147, 1]);
            let d = Descriptor::new(&[7; 32], &[8; 32], &tx);
            let mut meta = [[8; 32].as_slice(), &tx].concat();
            let parse = |bytes: &[u8]| d.metadata(bytes, 1, sizes.len(), sizes.iter().sum(), 68);
            assert_eq!(d.parity(&[7; 32], 1).unwrap(), vec![[7; 32]]);
            let (out, roots) = parse(&meta).unwrap();
            assert_eq!(roots, vec![[8; 32]]);
            assert_eq!(out.hints, l.hints);
            assert_eq!(out.symbols, l.symbols);
            assert!(d.metadata(&meta, 1, sizes.len(), 1, 68).is_none());
            for i in [0, 32, meta.len() - 1] {
                meta[i] ^= 1;
                assert!(parse(&meta).is_none());
                meta[i] ^= 1;
            }
        }
    }

    #[test]
    fn metadata_limits_bound_transaction_count_and_payload() {
        let count = (MAX_AFTER_COINBASE as usize / 2).min(32_039);
        let l = layout(&vec![120; count]);
        let tx = transactions(&l).unwrap();
        assert_eq!(tx.len(), 6 + 6 * count);
        let roots = vec![8; 32 * l.stripes];
        let d = Descriptor::new(&roots, &roots, &tx);
        let meta = [roots, tx].concat();
        let (out, _) = d
            .metadata(&meta, l.stripes, count, count * 120, 68)
            .unwrap();
        assert_eq!(out.hints, l.hints);
        assert!(d
            .metadata(
                &meta,
                l.stripes,
                MAX_AFTER_COINBASE as usize + 1,
                count * 120,
                68
            )
            .is_none());
        assert!(d
            .metadata(&vec![0; MAX_BYTES + 1], l.stripes, count, count * 120, 68)
            .is_none());
        assert!(Layout::new(64, 68, vec![], 0).is_none());
        assert!(Layout::new(
            64,
            68,
            vec![(120, [0; 6]); MAX_AFTER_COINBASE as usize + 1],
            usize::MAX
        )
        .is_none());
    }
}
