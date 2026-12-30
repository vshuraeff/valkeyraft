//! the two ends of an RDB of valkey 9.2 and its checksum. nothing here reads what stands between them.

/// magic and version of the only RDB that a take accepts
pub(crate) const START: &[u8; 9] = b"VALKEY081";
/// the end code, in front of the checksum
pub(crate) const END: u8 = 0xff;
/// the CRC64 of all bytes before it, little endian. zero when the backend runs with `rdbchecksum no`
pub(crate) const SUM_LEN: usize = 8;

/// 0xad93d23594c935a9 (Jones) with its bits in the other order
const POLYNOMIAL: u64 = 0x95ac_9329_ac4b_c9b5;
/// `TABLES[n][b]`: the checksum of the byte b with n zero bytes behind it
static TABLES: [[u64; 256]; 8] = tables();

const fn tables() -> [[u64; 256]; 8] {
    let mut tables = [[0; 256]; 8];
    let mut byte = 0;
    while byte < 256 {
        let mut crc = byte as u64;
        let mut bit = 0;
        while bit < 8 {
            crc = (crc >> 1) ^ (POLYNOMIAL * (crc & 1));
            bit += 1;
        }
        tables[0][byte] = crc;
        byte += 1;
    }
    let mut n = 1;
    while n < 8 {
        let mut byte = 0;
        while byte < 256 {
            let crc = tables[n - 1][byte];
            tables[n][byte] = (crc >> 8) ^ tables[0][(crc & 0xff) as usize];
            byte += 1;
        }
        n += 1;
    }
    tables
}

/// the CRC64 of valkey over the bytes that `crc` stands for and `bytes` behind them; 0 for no bytes
pub fn crc64(mut crc: u64, bytes: &[u8]) -> u64 {
    let (words, rest) = bytes.as_chunks::<8>();
    for word in words {
        let mixed = (crc ^ u64::from_le_bytes(*word)).to_le_bytes();
        crc = 0;
        for (table, byte) in TABLES.iter().rev().zip(mixed) {
            crc ^= table[usize::from(byte)];
        }
    }
    for byte in rest {
        crc = (crc >> 8) ^ TABLES[0][usize::from(crc as u8 ^ byte)];
    }
    crc
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bit_by_bit(bytes: &[u8]) -> u64 {
        bytes.iter().fold(0, |crc, &byte| {
            (0..8).fold(crc ^ u64::from(byte), |crc, _| {
                (crc >> 1) ^ (POLYNOMIAL * (crc & 1))
            })
        })
    }

    #[test]
    fn the_checksum_is_that_of_valkey() {
        // the self test of crc64.c
        assert_eq!(crc64(0, b"123456789"), 0xe9c6_d914_c4b8_d9ca);
        assert_eq!(POLYNOMIAL, 0xad93_d235_94c9_35a9_u64.reverse_bits());
    }

    #[test]
    fn the_checksum_does_not_depend_on_the_cuts() {
        let bytes: Vec<u8> = (0..100u8).map(|n| n.wrapping_mul(151) ^ 0x5a).collect();
        for len in 0..bytes.len() {
            let whole = bit_by_bit(&bytes[..len]);
            for cut in 0..=len {
                let (head, tail) = bytes[..len].split_at(cut);
                assert_eq!(crc64(crc64(0, head), tail), whole, "{len} cut at {cut}");
            }
        }
    }
}
