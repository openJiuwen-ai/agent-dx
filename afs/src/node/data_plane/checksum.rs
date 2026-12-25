//! CRC32C of raw transfer bytes.

pub(crate) fn checksum(bytes: &[u8]) -> u32 {
    // crc-fast 1.10 selects ARM fusion by AES, but the kernels also require CRC.
    // On CRC-only CPUs, crc32c can still use hardware instead of software tables.
    #[cfg(target_arch = "aarch64")]
    if !(std::arch::is_aarch64_feature_detected!("crc")
        && std::arch::is_aarch64_feature_detected!("aes"))
    {
        return crc32c::crc32c(bytes);
    }
    // CRC-32/ISCSI is CRC32C (Castagnoli), not IEEE CRC32.
    crc_fast::crc32_iscsi(bytes)
}

#[cfg(test)]
mod tests {
    use super::checksum;

    #[test]
    fn crc32c_matches_existing_format_for_unaligned_ranges() {
        const MIB: usize = 1024 * 1024;
        let data: Vec<_> = (0_u32..)
            .flat_map(u32::to_le_bytes)
            .take(4 * MIB + 8)
            .collect();
        // Sweep the short-input kernel transitions as well as larger segment boundaries.
        let large = [8191, 8192, 8193, 32767, 32768, 32769, MIB + 13, 4 * MIB];
        for start in [0, 1, 7] {
            for len in (0..=4096).chain(large) {
                let bytes = &data[start..start + len];
                assert_eq!(checksum(bytes), crc32c::crc32c(bytes), "{start}:{len}");
            }
        }
    }
}
