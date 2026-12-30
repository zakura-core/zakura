//! AVX-512 GFNI byte transforms for the private W2 decoder and re-encode check.
//!
//! The butterfly order follows reed-solomon-simd 3.1.0 engine_avx2.rs.
//! See LICENSE-rs512 for its MIT and BSD-3-Clause terms.
use core::arch::x86_64::*;
use reed_solomon_simd::engine::{
    tables::{self, Mul128, Multiply128lutT, Skew},
    Engine, ShardsRefMut, GF_MODULUS,
};

pub(super) struct Wide {
    mul: &'static Mul128,
    skew: &'static Skew,
}

impl Wide {
    pub(super) fn detect() -> Option<Self> {
        if is_x86_feature_detected!("avx512f")
            && is_x86_feature_detected!("avx512bw")
            && is_x86_feature_detected!("gfni")
        {
            Some(Self {
                mul: tables::get_mul128(),
                skew: tables::get_skew(),
            })
        } else {
            None
        }
    }
}

#[allow(
    unsafe_code,
    reason = "SIMD calls use the features guarded by Wide::detect"
)]
impl Engine for Wide {
    fn fft(&self, d: &mut ShardsRefMut<'_>, pos: usize, size: usize, n: usize, skew: usize) {
        // SAFETY: Only detect constructs Wide after checking the target features.
        unsafe { self.transform::<false>(d, pos, size, n, skew) }
    }

    fn ifft(&self, d: &mut ShardsRefMut<'_>, pos: usize, size: usize, n: usize, skew: usize) {
        // SAFETY: Only detect constructs Wide after checking the target features.
        unsafe { self.transform::<true>(d, pos, size, n, skew) }
    }

    fn mul(&self, d: &mut [[u8; 64]], m: u16) {
        // SAFETY: Only detect constructs Wide after checking the target features.
        unsafe { self.multiply(d, m) }
    }
}

type Block = [u8; 64];

#[inline]
#[target_feature(enable = "avx512f,avx512bw,gfni")]
#[allow(unsafe_code, reason = "Unaligned 64-byte SIMD load")]
fn load(block: &Block) -> __m512i {
    // SAFETY: The unaligned load reads exactly this 64-byte block.
    unsafe { _mm512_loadu_si512(block.as_ptr().cast()) }
}

#[inline]
#[target_feature(enable = "avx512f,avx512bw,gfni")]
#[allow(unsafe_code, reason = "Unaligned 64-byte SIMD store")]
fn store(block: &mut Block, value: __m512i) {
    // SAFETY: The unaligned store writes exactly this exclusive 64-byte block.
    unsafe { _mm512_storeu_si512(block.as_mut_ptr().cast(), value) }
}

struct Product {
    same: __m512i,
    other: __m512i,
}

impl Product {
    #[inline]
    #[target_feature(enable = "avx512f,avx512bw,gfni")]
    #[allow(unsafe_code, reason = "Unaligned 64-byte SIMD table loads")]
    fn new(t: &Multiply128lutT) -> Self {
        // Pull out the eight one-bit inputs for each input and output byte
        // from the same nibble tables used by the AVX2 engine.
        let mask = _mm512_set1_epi32(0x0102_0408);
        // SAFETY: Each [u128; 4] has 64 readable bytes. Unaligned loads are valid.
        let (lo, hi) = unsafe {
            (
                _mm512_loadu_si512(t.lo.as_ptr().cast()),
                _mm512_loadu_si512(t.hi.as_ptr().cast()),
            )
        };
        let words = _mm512_permutex2var_epi32(
            _mm512_shuffle_epi8(lo, mask),
            _mm512_setr_epi32(4, 0, 12, 8, 20, 16, 28, 24, 4, 0, 12, 8, 20, 16, 28, 24),
            _mm512_shuffle_epi8(hi, mask),
        );
        // GFNI takes matrix rows in reverse order. Transpose each block of
        // eight columns, keeping that order for the rows.
        let bits = _mm512_set1_epi64(0x0102_0408_1020_4080);
        let rows = _mm512_gf2p8affine_epi64_epi8::<0>(bits, words);
        Self {
            same: _mm512_permutexvar_epi64(_mm512_setr_epi64(0, 0, 0, 0, 3, 3, 3, 3), rows),
            other: _mm512_permutexvar_epi64(_mm512_setr_epi64(2, 2, 2, 2, 1, 1, 1, 1), rows),
        }
    }

    #[inline]
    #[target_feature(enable = "avx512f,avx512bw,gfni")]
    fn apply(&self, v: __m512i) -> __m512i {
        // A block holds 32 low bytes followed by 32 high bytes.
        let same = _mm512_gf2p8affine_epi64_epi8::<0>(v, self.same);
        let other = _mm512_gf2p8affine_epi64_epi8::<0>(v, self.other);
        _mm512_xor_si512(same, _mm512_shuffle_i64x2::<0x4e>(other, other))
    }
    #[inline]
    #[target_feature(enable = "avx512f,avx512bw,gfni")]
    fn step<const INVERSE: bool>(&self, left: &mut __m512i, right: &mut __m512i) {
        if INVERSE {
            *right = _mm512_xor_si512(*right, *left);
        }
        *left = _mm512_xor_si512(*left, self.apply(*right));
        if !INVERSE {
            *right = _mm512_xor_si512(*right, *left);
        }
    }
}

impl Wide {
    #[target_feature(enable = "avx512f,avx512bw,gfni")]
    fn multiply(&self, blocks: &mut [Block], m: u16) {
        let product = Product::new(&self.mul[usize::from(m)]);
        for b in blocks {
            let v = load(b);
            store(b, product.apply(v));
        }
    }

    #[inline]
    #[target_feature(enable = "avx512f,avx512bw,gfni")]
    fn factor(&self, m: u16) -> Product {
        if m == GF_MODULUS {
            // The reference butterfly skips multiplication for this sentinel.
            return Product {
                same: _mm512_setzero_si512(),
                other: _mm512_setzero_si512(),
            };
        }
        Product::new(&self.mul[usize::from(m)])
    }

    #[inline]
    #[target_feature(enable = "avx512f,avx512bw,gfni")]
    fn butterfly<const INVERSE: bool>(a: &mut [Block], b: &mut [Block], m: &Product) {
        for (x, y) in a.iter_mut().zip(b) {
            let (mut left, mut right) = (load(x), load(y));
            m.step::<INVERSE>(&mut left, &mut right);
            store(x, left);
            store(y, right);
        }
    }

    #[target_feature(enable = "avx512f,avx512bw,gfni")]
    fn transform<const INVERSE: bool>(
        &self,
        d: &mut ShardsRefMut<'_>,
        pos: usize,
        size: usize,
        n: usize,
        skew: usize,
    ) {
        let mut dist = if INVERSE { 1 } else { size / 4 };
        while dist > 0 && dist <= size / 4 {
            for r in (0..n).step_by(4 * dist) {
                let base = r + dist + skew - 1;
                let lo = self.factor(self.skew[base]);
                let mid = self.factor(self.skew[base + dist]);
                let hi = self.factor(self.skew[base + dist * 2]);
                // Keep four 64-byte blocks in registers across both layers.
                for i in r..r + dist {
                    let (a, b, c, e) = d.dist4_mut(pos + i, dist);
                    for (((a, b), c), e) in a.iter_mut().zip(b).zip(c).zip(e) {
                        let (mut x, mut y, mut z, mut w) = (load(a), load(b), load(c), load(e));
                        if INVERSE {
                            lo.step::<true>(&mut x, &mut y);
                            hi.step::<true>(&mut z, &mut w);
                        }
                        mid.step::<INVERSE>(&mut x, &mut z);
                        mid.step::<INVERSE>(&mut y, &mut w);
                        if !INVERSE {
                            lo.step::<false>(&mut x, &mut y);
                            hi.step::<false>(&mut z, &mut w);
                        }
                        store(a, x);
                        store(b, y);
                        store(c, z);
                        store(e, w);
                    }
                }
            }
            dist = if INVERSE { dist * 4 } else { dist / 4 };
        }
        if INVERSE && dist < size {
            let m = self.factor(self.skew[dist + skew - 1]);
            for i in 0..dist {
                let (a, b) = d.dist2_mut(pos + i, dist);
                Self::butterfly::<true>(a, b, &m);
            }
        } else if !INVERSE && size.trailing_zeros() % 2 == 1 {
            for r in (0..n).step_by(2) {
                let (a, b) = d.dist2_mut(pos + r, 1);
                Self::butterfly::<false>(a, b, &self.factor(self.skew[r + skew]));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reed_solomon_simd::engine::DefaultEngine;

    #[test]
    fn all_multipliers_match_the_library() {
        let Some(wide) = Wide::detect() else { return };
        let reference = DefaultEngine::new();
        let input = core::array::from_fn::<_, 16, _>(|i| {
            core::array::from_fn(|j| {
                // Cover every byte value in each half, with the other half zero.
                if j / 32 == i / 8 {
                    u8::try_from(32 * (i % 8) + j % 32).unwrap()
                } else {
                    0
                }
            })
        });
        for m in 0..=u16::MAX {
            let mut expected = input;
            let mut actual = input;
            reference.mul(&mut expected, m);
            wide.mul(&mut actual, m);
            assert_eq!(actual, expected, "multiplier {m}");
        }
    }

    #[test]
    fn both_directions_match_truncated_and_padded_transforms() {
        let Some(wide) = Wide::detect() else { return };
        let reference = DefaultEngine::new();
        let mut state = 1234_u32;
        let mut data = vec![[0; 64]; 3 * (128 + 2)];
        for byte in data.iter_mut().flatten() {
            state = state.wrapping_mul(1664525).wrapping_add(1013904223);
            *byte = state.to_be_bytes()[0];
        }
        for size in [1, 2, 4, 8, 16, 32, 64, 128] {
            for n in 0..=size {
                for skew in [0, 32, 128] {
                    for inverse in [true, false] {
                        let run = |engine: &dyn Engine| {
                            let mut v = data.clone();
                            let mut d = ShardsRefMut::new(130, 3, &mut v);
                            if inverse {
                                engine.ifft(&mut d, 1, size, n, skew);
                            } else {
                                engine.fft(&mut d, 1, size, n, skew);
                            }
                            v
                        };
                        assert_eq!(
                            run(&wide),
                            run(&reference),
                            "size {size} prefix {n} skew {skew} inverse {inverse}"
                        );
                    }
                }
            }
        }
    }
}
