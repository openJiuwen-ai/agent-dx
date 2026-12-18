//! CRC32C of raw transfer bytes.

pub(crate) fn checksum(bytes: &[u8]) -> u32 {
    #[cfg(target_arch = "aarch64")]
    if std::arch::is_aarch64_feature_detected!("crc") {
        // SAFETY: runtime detection guarantees ARM CRC instructions are available.
        return unsafe { crc_arm(bytes) };
    }
    crc32c::crc32c(bytes)
}

#[cfg(target_arch = "aarch64")]
const BLOCK: usize = 32 * 1024;

#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "crc")]
unsafe fn crc_arm(mut bytes: &[u8]) -> u32 {
    use std::arch::aarch64::{__crc32cb, __crc32cd};

    let mut crc = !0u32;
    if bytes.len() >= BLOCK {
        let (blocks, tail) = bytes.as_chunks::<BLOCK>();
        crc = crc_blocks(blocks);
        bytes = tail;
    }
    while let Some((word, rest)) = bytes.split_first_chunk::<8>() {
        crc = __crc32cd(crc, u64::from_le_bytes(*word));
        bytes = rest;
    }
    for &byte in bytes {
        crc = __crc32cb(crc, byte);
    }
    !crc
}

// Keep the four-lane loop and its register pressure off the short-input path.
#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "crc")]
#[inline(never)]
fn crc_blocks(blocks: &[[u8; BLOCK]]) -> u32 {
    const STRIPE: usize = BLOCK / 4;
    const WORDS: usize = STRIPE / 8;
    static SHIFT: std::sync::OnceLock<[u32; 32]> = std::sync::OnceLock::new();
    let shift = SHIFT.get_or_init(|| crc_shift(STRIPE));
    let mut crc = !0u32;
    for block in blocks {
        // CRC updates are linear over GF(2). Only the first stripe carries
        // the incoming state; the others contribute their raw zero-seeded CRC.
        let mut parts = [crc, 0, 0, 0];
        let (words, _) = block.as_chunks::<8>();
        for offset in 0..WORDS {
            for (lane, part) in parts.iter_mut().enumerate() {
                let word = words[lane * WORDS + offset];
                *part = std::arch::aarch64::__crc32cd(*part, u64::from_le_bytes(word));
            }
        }
        crc = parts[0];
        for &part in &parts[1..] {
            crc = combine_fixed(shift, crc, part);
        }
    }
    crc
}

#[cfg(target_arch = "aarch64")]
/// Build the fixed-length CRC32C shift with one combine rather than 32.
/// A reflected zero-bit step maps basis bit i to i-1 and commutes with the
/// shift by `len` bytes. Use the reflected Castagnoli polynomial for feedback.
fn crc_shift(len: usize) -> [u32; 32] {
    let mut shift = [0; 32];
    shift[31] = crc32c::crc32c_combine(1 << 31, 0, len);
    for i in (1..32).rev() {
        let crc = shift[i];
        shift[i - 1] = (crc >> 1) ^ if crc & 1 == 0 { 0 } else { 0x82f6_3b78 };
    }
    shift
}

#[cfg(target_arch = "aarch64")]
fn combine_fixed(shift: &[u32; 32], prefix: u32, part: u32) -> u32 {
    let mut remaining = prefix;
    let mut combined = part;
    while remaining != 0 {
        combined ^= shift[remaining.trailing_zeros() as usize];
        remaining &= remaining - 1;
    }
    combined
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32c_matches_reference_across_segments_and_unaligned_tails() {
        const SEGMENT: usize = 32 * 1024;
        const MIB: usize = 1024 * 1024;
        let mut state = 0x752e_43a1_u32;
        let data: Vec<_> = (0..4 * MIB + 16)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state.to_le_bytes()[0]
            })
            .collect();
        for len in [
            0,
            1,
            7,
            8,
            9,
            SEGMENT - 1,
            SEGMENT,
            SEGMENT + 1,
            2 * SEGMENT - 1,
            2 * SEGMENT,
            3 * SEGMENT + 13,
            MIB - 1,
            MIB,
            MIB + 13,
            4 * MIB,
        ] {
            for start in [0, 1, 7] {
                let bytes = &data[start..start + len];
                assert_eq!(
                    checksum(bytes),
                    crc32c::crc32c(bytes),
                    "start={start} len={len}"
                );
            }
        }
    }
}
