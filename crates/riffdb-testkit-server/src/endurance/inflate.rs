//! A bounded gzip and zlib decoder (RFC 1950, 1951, 1952) for the committed
//! check, so a topology description cannot hide in a compressed file. It
//! decodes at most a caller-given number of bytes and refuses anything
//! malformed; it never verifies checksums, since a corrupt stream is refused
//! by its structure or simply decodes to bytes that are scanned.

/// Why a stream did not decode.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InflateError {
    /// The stream is malformed or truncated.
    Malformed,
    /// The decoded bytes would exceed the caller's bound.
    TooLarge,
}

/// Whether `bytes` start with the gzip magic.
#[must_use]
pub fn is_gzip(bytes: &[u8]) -> bool {
    bytes.len() >= 18 && bytes[0] == 0x1f && bytes[1] == 0x8b
}

/// Whether `bytes` start with a zlib header (deflate, a valid check).
#[must_use]
pub fn is_zlib(bytes: &[u8]) -> bool {
    bytes.len() >= 6
        && bytes[0] & 0x0f == 8
        && bytes[0] >> 4 <= 7
        && bytes[1] & 0x20 == 0
        && (u16::from(bytes[0]) << 8 | u16::from(bytes[1])) % 31 == 0
}

/// Decodes the first gzip member of `bytes`, at most `limit` bytes.
///
/// # Errors
///
/// Fails on a malformed header or stream, or past `limit`.
pub fn gunzip(bytes: &[u8], limit: usize) -> Result<Vec<u8>, InflateError> {
    if !is_gzip(bytes) || bytes[2] != 8 {
        return Err(InflateError::Malformed);
    }
    let flags = bytes[3];
    let mut at = 10;
    let byte = |i: usize| bytes.get(i).copied().ok_or(InflateError::Malformed);
    if flags & 0x04 != 0 {
        let extra = usize::from(byte(at)?) | usize::from(byte(at + 1)?) << 8;
        at += 2 + extra;
    }
    for flag in [0x08, 0x10] {
        if flags & flag != 0 {
            while byte(at)? != 0 {
                at += 1;
            }
            at += 1;
        }
    }
    if flags & 0x02 != 0 {
        at += 2;
    }
    inflate(bytes.get(at..).ok_or(InflateError::Malformed)?, limit)
}

/// Decodes a zlib stream, at most `limit` bytes.
///
/// # Errors
///
/// Fails on a malformed header or stream, or past `limit`.
pub fn unzlib(bytes: &[u8], limit: usize) -> Result<Vec<u8>, InflateError> {
    if !is_zlib(bytes) {
        return Err(InflateError::Malformed);
    }
    inflate(&bytes[2..], limit)
}

struct Bits<'a> {
    bytes: &'a [u8],
    at: usize,
    bit: u32,
}

impl Bits<'_> {
    fn bit(&mut self) -> Result<u32, InflateError> {
        let byte = *self.bytes.get(self.at).ok_or(InflateError::Malformed)?;
        let value = u32::from(byte >> self.bit) & 1;
        self.bit += 1;
        if self.bit == 8 {
            self.bit = 0;
            self.at += 1;
        }
        Ok(value)
    }

    fn bits(&mut self, count: u32) -> Result<u32, InflateError> {
        let mut value = 0;
        for i in 0..count {
            value |= self.bit()? << i;
        }
        Ok(value)
    }

    fn align(&mut self) {
        if self.bit != 0 {
            self.bit = 0;
            self.at += 1;
        }
    }
}

/// A canonical Huffman code: counts per length and symbols in order.
struct Huffman {
    counts: [u16; 16],
    symbols: Vec<u16>,
}

impl Huffman {
    fn new(lengths: &[u8]) -> Result<Self, InflateError> {
        let mut counts = [0_u16; 16];
        for &length in lengths {
            counts[usize::from(length)] += 1;
        }
        counts[0] = 0;
        let mut left = 1_i32;
        for &count in &counts[1..] {
            left = (left << 1) - i32::from(count);
            if left < 0 {
                return Err(InflateError::Malformed);
            }
        }
        let mut offsets = [0_u16; 16];
        for length in 1..15 {
            offsets[length + 1] = offsets[length] + counts[length];
        }
        let mut symbols = vec![0_u16; lengths.len()];
        for (symbol, &length) in lengths.iter().enumerate() {
            if length != 0 {
                let slot = &mut offsets[usize::from(length)];
                symbols[usize::from(*slot)] =
                    u16::try_from(symbol).map_err(|_| InflateError::Malformed)?;
                *slot += 1;
            }
        }
        Ok(Self { counts, symbols })
    }

    fn decode(&self, bits: &mut Bits<'_>) -> Result<u16, InflateError> {
        let mut code = 0_i32;
        let mut first = 0_i32;
        let mut index = 0_i32;
        for length in 1..16 {
            code |= i32::try_from(bits.bit()?).unwrap_or(0);
            let count = i32::from(self.counts[length]);
            if code - count < first {
                let at =
                    usize::try_from(index + (code - first)).map_err(|_| InflateError::Malformed)?;
                return self.symbols.get(at).copied().ok_or(InflateError::Malformed);
            }
            index += count;
            first += count;
            first <<= 1;
            code <<= 1;
        }
        Err(InflateError::Malformed)
    }
}

const LENGTH_BASE: [u16; 29] = [
    3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115, 131,
    163, 195, 227, 258,
];
const LENGTH_EXTRA: [u8; 29] = [
    0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0,
];
const DISTANCE_BASE: [u16; 30] = [
    1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1025, 1537,
    2049, 3073, 4097, 6145, 8193, 12289, 16385, 24577,
];
const DISTANCE_EXTRA: [u8; 30] = [
    0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11, 12, 12, 13,
    13,
];

/// Decodes a raw deflate stream, at most `limit` bytes.
///
/// # Errors
///
/// Fails on a malformed or truncated stream, or past `limit`.
pub fn inflate(bytes: &[u8], limit: usize) -> Result<Vec<u8>, InflateError> {
    let mut bits = Bits {
        bytes,
        at: 0,
        bit: 0,
    };
    let mut out = Vec::new();
    loop {
        let last = bits.bit()? == 1;
        match bits.bits(2)? {
            0 => {
                bits.align();
                let header = bytes
                    .get(bits.at..bits.at + 4)
                    .ok_or(InflateError::Malformed)?;
                let length = usize::from(u16::from_le_bytes([header[0], header[1]]));
                let check = u16::from_le_bytes([header[2], header[3]]);
                if check != !u16::from_le_bytes([header[0], header[1]]) {
                    return Err(InflateError::Malformed);
                }
                bits.at += 4;
                let block = bytes
                    .get(bits.at..bits.at + length)
                    .ok_or(InflateError::Malformed)?;
                if out.len() + length > limit {
                    return Err(InflateError::TooLarge);
                }
                out.extend_from_slice(block);
                bits.at += length;
            }
            1 => {
                let mut lengths = [0_u8; 288];
                lengths[..144].fill(8);
                lengths[144..256].fill(9);
                lengths[256..280].fill(7);
                lengths[280..].fill(8);
                let literal = Huffman::new(&lengths)?;
                let distance = Huffman::new(&[5_u8; 30])?;
                block(&mut bits, &literal, &distance, &mut out, limit)?;
            }
            2 => {
                let literals = usize::try_from(bits.bits(5)?).unwrap_or(0) + 257;
                let distances = usize::try_from(bits.bits(5)?).unwrap_or(0) + 1;
                let codes = usize::try_from(bits.bits(4)?).unwrap_or(0) + 4;
                const ORDER: [usize; 19] = [
                    16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15,
                ];
                let mut code_lengths = [0_u8; 19];
                for &index in &ORDER[..codes] {
                    code_lengths[index] = u8::try_from(bits.bits(3)?).unwrap_or(0);
                }
                let code = Huffman::new(&code_lengths)?;
                let mut lengths = vec![0_u8; literals + distances];
                let mut index = 0;
                while index < lengths.len() {
                    let symbol = code.decode(&mut bits)?;
                    let (value, repeat) = match symbol {
                        0..=15 => (u8::try_from(symbol).unwrap_or(0), 1),
                        16 => {
                            let previous = *lengths
                                .get(index.wrapping_sub(1))
                                .filter(|_| index > 0)
                                .ok_or(InflateError::Malformed)?;
                            (previous, 3 + bits.bits(2)? as usize)
                        }
                        17 => (0, 3 + bits.bits(3)? as usize),
                        18 => (0, 11 + bits.bits(7)? as usize),
                        _ => return Err(InflateError::Malformed),
                    };
                    if index + repeat > lengths.len() {
                        return Err(InflateError::Malformed);
                    }
                    lengths[index..index + repeat].fill(value);
                    index += repeat;
                }
                let literal = Huffman::new(&lengths[..literals])?;
                let distance = Huffman::new(&lengths[literals..])?;
                block(&mut bits, &literal, &distance, &mut out, limit)?;
            }
            _ => return Err(InflateError::Malformed),
        }
        if last {
            return Ok(out);
        }
    }
}

fn block(
    bits: &mut Bits<'_>,
    literal: &Huffman,
    distance: &Huffman,
    out: &mut Vec<u8>,
    limit: usize,
) -> Result<(), InflateError> {
    loop {
        let symbol = literal.decode(bits)?;
        match symbol {
            0..=255 => {
                if out.len() >= limit {
                    return Err(InflateError::TooLarge);
                }
                out.push(u8::try_from(symbol).unwrap_or(0));
            }
            256 => return Ok(()),
            257..=285 => {
                let index = usize::from(symbol - 257);
                let length = usize::from(LENGTH_BASE[index])
                    + bits.bits(u32::from(LENGTH_EXTRA[index]))? as usize;
                let code = usize::from(distance.decode(bits)?);
                if code >= 30 {
                    return Err(InflateError::Malformed);
                }
                let back = usize::from(DISTANCE_BASE[code])
                    + bits.bits(u32::from(DISTANCE_EXTRA[code]))? as usize;
                if back > out.len() {
                    return Err(InflateError::Malformed);
                }
                if out.len() + length > limit {
                    return Err(InflateError::TooLarge);
                }
                let start = out.len() - back;
                for i in 0..length {
                    let byte = out[start + i];
                    out.push(byte);
                }
            }
            _ => return Err(InflateError::Malformed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_and_fixed_blocks_decode() {
        // A stored block holding "hi".
        let stored = [0x01, 0x02, 0x00, 0xfd, 0xff, b'h', b'i'];
        assert_eq!(inflate(&stored, 16).unwrap(), b"hi");
        assert_eq!(inflate(&stored, 1), Err(InflateError::TooLarge));
        // A fixed-Huffman block of "a" (one literal and the end symbol).
        let fixed = [0x4b, 0x04, 0x00];
        assert_eq!(inflate(&fixed, 16).unwrap(), b"a");
        assert!(inflate(&[0x07], 16).is_err());
    }

    #[test]
    fn a_dynamic_block_decodes_to_its_text() {
        // zlib level 9, raw deflate, of the text below: one dynamic block.
        let compressed = [
            0xcd, 0xcc, 0x55, 0x12, 0x82, 0x50, 0x14, 0x00, 0xd0, 0xad, 0x5c, 0xbb, 0xbb, 0xb1,
            0xbb, 0xbb, 0x5b, 0x04, 0x14, 0x14, 0x78, 0xca, 0x03, 0x05, 0x8c, 0xb5, 0x3b, 0xe3,
            0x8f, 0x5b, 0xf0, 0xfb, 0xcc, 0x1c, 0x81, 0xa4, 0x58, 0x4e, 0x64, 0x30, 0x90, 0x22,
            0x0d, 0x98, 0x47, 0x32, 0x26, 0x40, 0x66, 0x19, 0xb8, 0x2a, 0x1c, 0x75, 0x86, 0xbd,
            0x84, 0xee, 0x22, 0x1c, 0x90, 0x0a, 0x27, 0x45, 0xb8, 0x60, 0x40, 0x37, 0x46, 0xfa,
            0x32, 0x4f, 0xea, 0x1a, 0xd0, 0xe8, 0x08, 0xfe, 0x40, 0x30, 0x14, 0x8e, 0x44, 0x63,
            0xf1, 0x04, 0x08, 0x7f, 0x59, 0x81, 0xc1, 0x68, 0x32, 0x5b, 0xac, 0x36, 0xbb, 0xc3,
            0xe9, 0x72, 0x7b, 0xbc, 0xbe, 0x1f, 0x11, 0xc9, 0x54, 0x3a, 0x93, 0xcd, 0xe5, 0x0b,
            0xc5, 0x52, 0xb9, 0x52, 0xad, 0xd5, 0x1b, 0xcd, 0x56, 0xbb, 0xd3, 0xed, 0xf5, 0x07,
            0xc3, 0xd1, 0x78, 0x32, 0x9d, 0xcd, 0x17, 0xcb, 0xd5, 0x7a, 0xb3, 0xdd, 0x91, 0x7b,
            0x8a, 0x66, 0x0e, 0x47, 0x96, 0x3b, 0x9d, 0x79, 0x41, 0x44, 0x97, 0xab, 0x84, 0x65,
            0xe5, 0x76, 0x57, 0x35, 0xfd, 0xf1, 0x7c, 0xbd, 0x3f,
        ];
        let mut text =
            b"machines and slots: the quick brown fox jumps over the lazy dog 0123456789 "
                .repeat(3);
        text.extend(32_u8..127);
        assert_eq!(inflate(&compressed, 4096).unwrap(), text);
        assert_eq!(inflate(&compressed, 100), Err(InflateError::TooLarge));
        assert!(inflate(&compressed[..80], 4096).is_err());
    }
}
