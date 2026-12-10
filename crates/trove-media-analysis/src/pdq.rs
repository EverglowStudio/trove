//! Pure-Rust Meta PDQ 256-bit perceptual image hasher.
//!
//! Ported from Meta Platforms, Inc. ThreatExchange PDQ (`pdq/cpp/hashing/pdqhashing.cpp`,
//! `pdq/cpp/downscaling/downscaling.cpp`, `pdq/cpp/hashing/torben.cpp`).
//!
//! ---
//! BSD 3-Clause License (ThreatExchange software)
//!
//! Copyright (c) Meta Platforms, Inc. and affiliates.
//!
//! Redistribution and use in source and binary forms, with or without modification,
//! are permitted provided that the following conditions are met:
//!
//! * Redistributions of source code must retain the above copyright notice, this
//!   list of conditions and the following disclaimer.
//!
//! * Redistributions in binary form must reproduce the above copyright notice,
//!   this list of conditions and the following disclaimer in the documentation
//!   and/or other materials provided with the distribution.
//!
//! * Neither the name Facebook nor the names of its contributors may be used to
//!   endorse or promote products derived from this software without specific
//!   prior written permission.
//!
//! THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS" AND
//! ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
//! WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
//! DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE FOR
//! ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
//! (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
//! LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON
//! ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
//! (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF THIS
//! SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
//!
//! Torben median algorithm by Torben Mogensen (implementation by N. Devillard,
//! public domain).
//! ---
//!
//! Algorithm pipeline:
//! 1. 2-pass Jarosz separable tent filter + center-aligned decimation to 64x64 luma
//!    (fast-path copy when input is already 64x64).
//! 2. Image-domain gradient quality score (`0..=100`).
//! 3. 2D 64x64 -> 16x16 DCT (frequencies 1..=16).
//! 4. Torben median thresholding -> 256-bit hash in canonical big-endian hex order.
//! 5. Exact horizontal-mirror (`flip_y`) hash computed directly in DCT space.

use std::f64::consts::PI;
use std::fmt;
use std::sync::OnceLock;
use thiserror::Error;

/// Minimum width and height accepted by Meta PDQ.
pub const MIN_HASHABLE_DIM: usize = 5;

const PDQ_NUM_JAROSZ_XY_PASSES: usize = 2;
const LUMA_R: f32 = 0.299;
const LUMA_G: f32 = 0.587;
const LUMA_B: f32 = 0.114;

/// Errors returned when parsing a PDQ hash or hashing invalid buffers.
#[derive(Debug, Error)]
pub enum PdqError {
    #[error("invalid PDQ hex length: expected 64 hex chars, got {0}")]
    InvalidHexLength(usize),
    #[error("invalid PDQ hex encoding: {0}")]
    InvalidHex(#[from] hex::FromHexError),
    #[error("buffer too small: expected at least {expected} bytes, got {actual}")]
    BufferTooSmall { expected: usize, actual: usize },
}

/// 256-bit Meta PDQ hash stored in canonical big-endian display byte order
/// (so `hex::encode(bytes)` matches Meta's `Hash256::format()` bit-for-bit).
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PdqHash(pub [u8; 32]);

impl PdqHash {
    pub const ZERO: Self = Self([0u8; 32]);

    /// Construct from raw big-endian bytes.
    #[inline]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Return canonical big-endian bytes.
    #[inline]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Set PDQ bit index `k` (`0..256`), matching Meta's `Hash256::setBit(k)`.
    #[inline]
    pub fn set_bit(&mut self, k: usize) {
        debug_assert!(k < 256);
        let k = k & 255;
        let byte_idx = 31 - (k >> 3);
        let bit_idx = k & 7;
        self.0[byte_idx] |= 1u8 << bit_idx;
    }

    /// Read PDQ bit index `k` (`0..256`).
    #[inline]
    pub fn get_bit(&self, k: usize) -> bool {
        let k = k & 255;
        let byte_idx = 31 - (k >> 3);
        let bit_idx = k & 7;
        ((self.0[byte_idx] >> bit_idx) & 1) != 0
    }

    /// Fast popcount-based Hamming distance across 4x `u64` words.
    #[inline]
    pub fn hamming_distance(&self, other: &Self) -> u32 {
        let a = self.as_u64_words();
        let b = other.as_u64_words();
        (a[0] ^ b[0]).count_ones()
            + (a[1] ^ b[1]).count_ones()
            + (a[2] ^ b[2]).count_ones()
            + (a[3] ^ b[3]).count_ones()
    }

    /// Count of set bits (`0..=256`).
    #[inline]
    pub fn hamming_norm(&self) -> u32 {
        let a = self.as_u64_words();
        a[0].count_ones() + a[1].count_ones() + a[2].count_ones() + a[3].count_ones()
    }

    #[inline]
    fn as_u64_words(&self) -> [u64; 4] {
        [
            u64::from_ne_bytes(self.0[0..8].try_into().unwrap()),
            u64::from_ne_bytes(self.0[8..16].try_into().unwrap()),
            u64::from_ne_bytes(self.0[16..24].try_into().unwrap()),
            u64::from_ne_bytes(self.0[24..32].try_into().unwrap()),
        ]
    }

    /// Split into 16 big-endian 16-bit slots for Multi-Index Hashing (MIH).
    #[inline]
    pub fn words16(&self) -> [u16; 16] {
        let mut out = [0u16; 16];
        for (i, slot) in out.iter_mut().enumerate() {
            *slot = u16::from_be_bytes([self.0[i * 2], self.0[i * 2 + 1]]);
        }
        out
    }

    /// Format as 64 lowercase hexadecimal characters.
    pub fn to_hex(&self) -> String {
        hex::encode(self.0)
    }

    /// Parse a 64-character hexadecimal string.
    pub fn from_hex(s: &str) -> Result<Self, PdqError> {
        let trimmed = s.trim();
        if trimmed.len() != 64 {
            return Err(PdqError::InvalidHexLength(trimmed.len()));
        }
        let mut bytes = [0u8; 32];
        hex::decode_to_slice(trimmed, &mut bytes)?;
        Ok(Self(bytes))
    }
}

impl fmt::Debug for PdqHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("PdqHash").field(&self.to_hex()).finish()
    }
}

impl fmt::Display for PdqHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_hex())
    }
}

/// Output of hashing a single frame or image.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PdqResult {
    /// Original orientation 256-bit PDQ hash.
    pub hash: PdqHash,
    /// Horizontal-mirror (`flip_y`, left-right flip) 256-bit PDQ hash computed in DCT space.
    pub flip_y: PdqHash,
    /// Image-domain gradient quality score (`0..=100`).
    pub quality: u8,
}

/// Reusable scratch buffers for zero-allocation-per-frame PDQ hashing.
pub struct PdqHasher {
    buf1: Vec<f32>,
    buf2: Vec<f32>,
    buf64: [[f32; 64]; 64],
    dct_tmp: [[f32; 64]; 16],
    dct16: [[f32; 16]; 16],
    dct16_flip: [[f32; 16]; 16],
}

impl Default for PdqHasher {
    fn default() -> Self {
        Self {
            buf1: Vec::new(),
            buf2: Vec::new(),
            buf64: [[0.0; 64]; 64],
            dct_tmp: [[0.0; 64]; 16],
            dct16: [[0.0; 16]; 16],
            dct16_flip: [[0.0; 16]; 16],
        }
    }
}

impl PdqHasher {
    pub fn new() -> Self {
        Self::default()
    }

    /// Compute PDQ hash, `flip_y` mirror hash, and quality from a row-major
    /// 8-bit grayscale (`Y`) plane of dimensions `width x height`.
    pub fn hash_luma_u8(
        &mut self,
        luma: &[u8],
        width: usize,
        height: usize,
    ) -> Result<PdqResult, PdqError> {
        let expected = width.saturating_mul(height);
        if luma.len() < expected {
            return Err(PdqError::BufferTooSmall {
                expected,
                actual: luma.len(),
            });
        }
        if width < MIN_HASHABLE_DIM || height < MIN_HASHABLE_DIM {
            return Ok(PdqResult {
                hash: PdqHash::ZERO,
                flip_y: PdqHash::ZERO,
                quality: 0,
            });
        }

        self.ensure_capacity(expected);
        for (dst, &src) in self.buf1[..expected].iter_mut().zip(&luma[..expected]) {
            *dst = f32::from(src);
        }
        Ok(self.hash_from_buf1(width, height))
    }

    /// Compute PDQ hash, `flip_y` mirror hash, and quality from packed RGB24
    /// bytes using exact BT.601 luma coefficients (`0.299 R + 0.587 G + 0.114 B`).
    pub fn hash_rgb_u8(
        &mut self,
        rgb: &[u8],
        width: usize,
        height: usize,
    ) -> Result<PdqResult, PdqError> {
        let pixels = width.saturating_mul(height);
        let expected = pixels.saturating_mul(3);
        if rgb.len() < expected {
            return Err(PdqError::BufferTooSmall {
                expected,
                actual: rgb.len(),
            });
        }
        if width < MIN_HASHABLE_DIM || height < MIN_HASHABLE_DIM {
            return Ok(PdqResult {
                hash: PdqHash::ZERO,
                flip_y: PdqHash::ZERO,
                quality: 0,
            });
        }

        self.ensure_capacity(pixels);
        for (dst, px) in self.buf1[..pixels]
            .iter_mut()
            .zip(rgb[..expected].as_chunks::<3>().0)
        {
            *dst =
                LUMA_R * f32::from(px[0]) + LUMA_G * f32::from(px[1]) + LUMA_B * f32::from(px[2]);
        }
        Ok(self.hash_from_buf1(width, height))
    }

    fn ensure_capacity(&mut self, len: usize) {
        if self.buf1.len() < len {
            self.buf1.resize(len, 0.0);
        }
        if self.buf2.len() < len {
            self.buf2.resize(len, 0.0);
        }
    }

    fn hash_from_buf1(&mut self, width: usize, height: usize) -> PdqResult {
        let num_rows = height;
        let num_cols = width;
        let n = num_rows * num_cols;

        if num_rows == 64 && num_cols == 64 {
            for i in 0..64 {
                let row = &self.buf1[i * 64..(i + 1) * 64];
                self.buf64[i].copy_from_slice(row);
            }
        } else {
            let win_rows = compute_jarosz_window_size(num_cols, 64).clamp(1, num_cols);
            let win_cols = compute_jarosz_window_size(num_rows, 64).clamp(1, num_rows);
            jarosz_filter_float(
                &mut self.buf1[..n],
                &mut self.buf2[..n],
                num_rows,
                num_cols,
                win_rows,
                win_cols,
                PDQ_NUM_JAROSZ_XY_PASSES,
            );
            decimate_float(&self.buf1[..n], num_rows, num_cols, &mut self.buf64);
        }

        let quality = pdq_image_domain_quality_metric(&self.buf64);
        dct64_to_16(&self.buf64, &mut self.dct_tmp, &mut self.dct16);
        let hash = pdq_buffer_16x16_to_bits(&self.dct16);
        dct16_original_to_flip_y(&self.dct16, &mut self.dct16_flip);
        let flip_y = pdq_buffer_16x16_to_bits(&self.dct16_flip);

        PdqResult {
            hash,
            flip_y,
            quality,
        }
    }
}

/// Convenience one-shot helper for 8-bit grayscale (`Y`) frames.
pub fn hash_luma_u8(luma: &[u8], width: usize, height: usize) -> Result<PdqResult, PdqError> {
    let mut hasher = PdqHasher::new();
    hasher.hash_luma_u8(luma, width, height)
}

/// Convenience one-shot helper for packed RGB24 images.
pub fn hash_rgb_u8(rgb: &[u8], width: usize, height: usize) -> Result<PdqResult, PdqError> {
    let mut hasher = PdqHasher::new();
    hasher.hash_rgb_u8(rgb, width, height)
}

/// Compute Jarosz 1D box window size matching Meta PDQ (`ceil(old / (2 * new))`).
#[inline]
pub fn compute_jarosz_window_size(old_dim: usize, new_dim: usize) -> usize {
    old_dim.div_ceil(2 * new_dim)
}

fn jarosz_filter_float(
    buf1: &mut [f32],
    buf2: &mut [f32],
    num_rows: usize,
    num_cols: usize,
    window_along_rows: usize,
    window_along_cols: usize,
    nreps: usize,
) {
    for _ in 0..nreps {
        box_along_rows_float(buf1, buf2, num_rows, num_cols, window_along_rows);
        box_along_cols_float(buf2, buf1, num_rows, num_cols, window_along_cols);
    }
}

fn box_along_rows_float(
    input: &[f32],
    output: &mut [f32],
    num_rows: usize,
    num_cols: usize,
    window_size: usize,
) {
    for i in 0..num_rows {
        let base = i * num_cols;
        box_1d_float(
            &input[base..base + num_cols],
            &mut output[base..base + num_cols],
            num_cols,
            1,
            window_size,
        );
    }
}

fn box_along_cols_float(
    input: &[f32],
    output: &mut [f32],
    num_rows: usize,
    num_cols: usize,
    window_size: usize,
) {
    for j in 0..num_cols {
        box_1d_float(
            &input[j..],
            &mut output[j..],
            num_rows,
            num_cols,
            window_size,
        );
    }
}

fn box_1d_float(
    invec: &[f32],
    outvec: &mut [f32],
    vector_length: usize,
    stride: usize,
    full_window_size: usize,
) {
    let full_window_size = full_window_size.clamp(1, vector_length);
    let half_window_size = (full_window_size + 2) / 2;

    let phase_1_nreps = half_window_size - 1;
    let phase_2_nreps = full_window_size - half_window_size + 1;
    let phase_3_nreps = vector_length - full_window_size;
    let phase_4_nreps = half_window_size - 1;

    let mut li = 0usize;
    let mut ri = 0usize;
    let mut oi = 0usize;
    let mut sum = 0.0f32;
    let mut current_window_size = 0usize;

    // Phase 1: accumulate initial window with no writes.
    for _ in 0..phase_1_nreps {
        sum += invec[ri];
        current_window_size += 1;
        ri += stride;
    }

    // Phase 2: growing window writes.
    for _ in 0..phase_2_nreps {
        sum += invec[ri];
        current_window_size += 1;
        outvec[oi] = sum / (current_window_size as f32);
        ri += stride;
        oi += stride;
    }

    // Phase 3: steady full window writes.
    for _ in 0..phase_3_nreps {
        sum += invec[ri];
        sum -= invec[li];
        outvec[oi] = sum / (current_window_size as f32);
        li += stride;
        ri += stride;
        oi += stride;
    }

    // Phase 4: shrinking tail writes.
    for _ in 0..phase_4_nreps {
        sum -= invec[li];
        current_window_size -= 1;
        outvec[oi] = sum / (current_window_size as f32);
        li += stride;
        oi += stride;
    }
}

fn decimate_float(input: &[f32], in_rows: usize, in_cols: usize, out: &mut [[f32; 64]; 64]) {
    for (out_i, out_row) in out.iter_mut().enumerate() {
        let in_i = ((((out_i as f64) + 0.5) * (in_rows as f64)) / 64.0) as usize;
        let in_i = in_i.min(in_rows - 1);
        let row_base = in_i * in_cols;
        for (out_j, slot) in out_row.iter_mut().enumerate() {
            let in_j = ((((out_j as f64) + 0.5) * (in_cols as f64)) / 64.0) as usize;
            let in_j = in_j.min(in_cols - 1);
            *slot = input[row_base + in_j];
        }
    }
}

/// Meta PDQ image-domain gradient quality metric (`0..=100`).
pub fn pdq_image_domain_quality_metric(buf: &[[f32; 64]; 64]) -> u8 {
    let mut gradient_sum: i32 = 0;

    for i in 0..63 {
        for (&u, &v) in buf[i].iter().zip(&buf[i + 1]) {
            let d = (((u - v) * 100.0) / 255.0) as i32;
            gradient_sum += d.abs();
        }
    }
    for row in buf {
        for j in 0..63 {
            let u = row[j];
            let v = row[j + 1];
            let d = (((u - v) * 100.0) / 255.0) as i32;
            gradient_sum += d.abs();
        }
    }

    (gradient_sum / 90).clamp(0, 100) as u8
}

fn dct_matrix_64() -> &'static [[f32; 64]; 16] {
    static MATRIX: OnceLock<[[f32; 64]; 16]> = OnceLock::new();
    MATRIX.get_or_init(|| {
        let scale = (2.0_f64 / 64.0).sqrt() as f32;
        let mut mat = [[0.0f32; 64]; 16];
        for (i, row) in mat.iter_mut().enumerate() {
            for (j, cell) in row.iter_mut().enumerate() {
                let angle = (PI / 128.0) * ((i + 1) as f64) * ((2 * j + 1) as f64);
                *cell = (f64::from(scale) * angle.cos()) as f32;
            }
        }
        mat
    })
}

fn dct64_to_16(a: &[[f32; 64]; 64], tmp: &mut [[f32; 64]; 16], b: &mut [[f32; 16]; 16]) {
    let d = dct_matrix_64();

    // T = D * A
    for i in 0..16 {
        let d_row = &d[i];
        for j in 0..64 {
            let mut sum = 0.0f32;
            for k in 0..64 {
                sum += d_row[k] * a[k][j];
            }
            tmp[i][j] = sum;
        }
    }

    // B = T * D^T
    for i in 0..16 {
        let t_row = &tmp[i];
        for j in 0..16 {
            let d_row = &d[j];
            let mut sum = 0.0f32;
            for k in 0..64 {
                sum += t_row[k] * d_row[k];
            }
            b[i][j] = sum;
        }
    }
}

/// Exact horizontal-mirror transform in 16x16 DCT space (Meta `dct16OriginalToFlipY`).
///
/// Indices `0..16` correspond to DCT frequencies `1..=16`, so even 0-based
/// column indices (`j & 1 == 0`) are odd spatial frequencies and negate under
/// horizontal reflection.
fn dct16_original_to_flip_y(a: &[[f32; 16]; 16], b: &mut [[f32; 16]; 16]) {
    for i in 0..16 {
        for j in 0..16 {
            b[i][j] = if (j & 1) != 0 { a[i][j] } else { -a[i][j] };
        }
    }
}

fn pdq_buffer_16x16_to_bits(dct: &[[f32; 16]; 16]) -> PdqHash {
    let mut flat = [0.0f32; 256];
    for i in 0..16 {
        flat[i * 16..(i + 1) * 16].copy_from_slice(&dct[i]);
    }
    let median = torben_median(&flat);
    let mut hash = PdqHash::ZERO;
    for (i, row) in dct.iter().enumerate() {
        for (j, &val) in row.iter().enumerate() {
            if val > median {
                hash.set_bit(i * 16 + j);
            }
        }
    }
    hash
}

/// Torben Mogensen's exact lower-median algorithm (matching Meta PDQ `torben.cpp`).
pub fn torben_median(m: &[f32]) -> f32 {
    if m.is_empty() {
        return 0.0;
    }
    let n = m.len();
    let half = n.div_ceil(2);

    let mut min = m[0];
    let mut max = m[0];
    for &v in &m[1..] {
        if v < min {
            min = v;
        }
        if v > max {
            max = v;
        }
    }
    if !min.is_finite() || !max.is_finite() || min == max {
        return min;
    }

    for _ in 0..128 {
        let guess = (min + max) * 0.5;
        let mut less = 0usize;
        let mut greater = 0usize;
        let mut equal = 0usize;
        let mut maxltguess = min;
        let mut mingtguess = max;

        for &v in m {
            if v < guess {
                less += 1;
                if v > maxltguess {
                    maxltguess = v;
                }
            } else if v > guess {
                greater += 1;
                if v < mingtguess {
                    mingtguess = v;
                }
            } else {
                equal += 1;
            }
        }

        if less <= half && greater <= half {
            return if less >= half {
                maxltguess
            } else if less + equal >= half {
                guess
            } else {
                mingtguess
            };
        } else if less > greater {
            if max == maxltguess {
                return maxltguess;
            }
            max = maxltguess;
        } else {
            if min == mingtguess {
                return mingtguess;
            }
            min = mingtguess;
        }
    }

    // Fallback for degenerate float-precision convergence.
    let mut sorted = m.to_vec();
    sorted.sort_by(f32::total_cmp);
    sorted[half - 1]
}
