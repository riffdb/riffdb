//! Deterministic, `#![forbid(unsafe_code)]`, strictly bounded LZ4 raw block
//! codec for `ADR-0435` physical journal extent frames (`EXTENT_FRAME_VERSION_V4`).
//!
//! Encoder output is deterministic for identical input bytes and returns `None`
//! unless the compressed representation is strictly shorter than the input.
//! Decoding enforces an explicit upper bound (`max_len`), exact output length,
//! zero trailing bytes, and fails closed on every malformed sequence.

const HASH_LOG: usize = 12;
const HASH_TABLE_SIZE: usize = 1 << HASH_LOG;
const HASH_MULTIPLIER: u32 = 2_654_435_761;
const MIN_MATCH: usize = 4;
const MAX_DISTANCE: usize = 65_535;
const LAST_LITERALS: usize = 5;
const MF_LIMIT: usize = 12;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Lz4Error {
    Corrupt,
}

#[inline]
fn hash4(bytes: &[u8], pos: usize) -> usize {
    let word = u32::from_le_bytes([bytes[pos], bytes[pos + 1], bytes[pos + 2], bytes[pos + 3]]);
    (word.wrapping_mul(HASH_MULTIPLIER) >> (32 - HASH_LOG)) as usize
}

#[inline]
fn push_length(out: &mut Vec<u8>, mut extra: usize) {
    while extra >= 255 {
        out.push(255);
        extra -= 255;
    }
    out.push(extra as u8);
}

/// Compresses `input` into a raw LZ4 block.
///
/// Returns `Some(compressed)` strictly when `compressed.len() < input.len()`.
/// Returns `None` for empty, short, or incompressible inputs.
pub(crate) fn compress_block(input: &[u8]) -> Option<Vec<u8>> {
    let len = input.len();
    if len <= MF_LIMIT || len > u32::MAX as usize {
        return None;
    }
    let mut out = Vec::with_capacity(len);
    let mut table = [u32::MAX; HASH_TABLE_SIZE];
    let match_limit = len - LAST_LITERALS;
    let mf_limit = len - MF_LIMIT;

    let mut anchor = 0_usize;
    let mut ip = 0_usize;

    while ip <= mf_limit {
        let h = hash4(input, ip);
        let prev = table[h];
        table[h] = ip as u32;

        let candidate = prev as usize;
        if prev != u32::MAX
            && ip > candidate
            && ip - candidate <= MAX_DISTANCE
            && input[candidate..candidate + MIN_MATCH] == input[ip..ip + MIN_MATCH]
        {
            // Extend match greedily up to `match_limit`.
            let mut match_len = MIN_MATCH;
            while ip + match_len < match_limit
                && input[candidate + match_len] == input[ip + match_len]
            {
                match_len += 1;
            }

            let lit_len = ip - anchor;
            let extra_match = match_len - MIN_MATCH;
            let lit_token = lit_len.min(15) as u8;
            let match_token = extra_match.min(15) as u8;
            let token = (lit_token << 4) | match_token;

            // Check output size early to abort incompressible inputs quickly.
            let extra_lit_bytes = if lit_len >= 15 {
                (lit_len - 15) / 255 + 1
            } else {
                0
            };
            let extra_match_bytes = if extra_match >= 15 {
                (extra_match - 15) / 255 + 1
            } else {
                0
            };
            let seq_bytes = 1 + extra_lit_bytes + lit_len + 2 + extra_match_bytes;
            if out.len().saturating_add(seq_bytes) >= len {
                return None;
            }

            out.push(token);
            if lit_len >= 15 {
                push_length(&mut out, lit_len - 15);
            }
            out.extend_from_slice(&input[anchor..ip]);
            let offset = (ip - candidate) as u16;
            out.extend_from_slice(&offset.to_le_bytes());
            if extra_match >= 15 {
                push_length(&mut out, extra_match - 15);
            }

            ip += match_len;
            anchor = ip;
            if ip <= mf_limit {
                let back = ip - 2;
                table[hash4(input, back)] = back as u32;
            }
            continue;
        }
        ip += 1;
    }

    // Emit final literals sequence (no offset/match).
    let lit_len = len - anchor;
    let lit_token = lit_len.min(15) as u8;
    let extra_lit_bytes = if lit_len >= 15 {
        (lit_len - 15) / 255 + 1
    } else {
        0
    };
    let tail_bytes = 1 + extra_lit_bytes + lit_len;
    if out.len().saturating_add(tail_bytes) >= len {
        return None;
    }
    out.push(lit_token << 4);
    if lit_len >= 15 {
        push_length(&mut out, lit_len - 15);
    }
    out.extend_from_slice(&input[anchor..len]);
    debug_assert!(out.len() < len);
    Some(out)
}

/// Decompresses a raw LZ4 block into `out`, clearing `out` first.
///
/// Enforces `1 <= expected_len <= max_len`, exact decoded length, zero trailing
/// bytes, and rejects every out-of-bounds offset or truncated sequence.
pub(crate) fn decompress_block_into(
    input: &[u8],
    expected_len: usize,
    max_len: usize,
    out: &mut Vec<u8>,
) -> Result<(), Lz4Error> {
    out.clear();
    if input.is_empty() || expected_len == 0 || expected_len > max_len {
        return Err(Lz4Error::Corrupt);
    }
    if out.capacity() < expected_len {
        out.reserve_exact(expected_len - out.len());
    }

    let mut pos = 0_usize;
    let in_len = input.len();

    loop {
        let token = *input.get(pos).ok_or(Lz4Error::Corrupt)?;
        pos += 1;

        let mut lit_len = usize::from(token >> 4);
        if lit_len == 15 {
            loop {
                let extra = *input.get(pos).ok_or(Lz4Error::Corrupt)?;
                pos += 1;
                lit_len = lit_len
                    .checked_add(usize::from(extra))
                    .ok_or(Lz4Error::Corrupt)?;
                if lit_len > expected_len {
                    return Err(Lz4Error::Corrupt);
                }
                if extra != 255 {
                    break;
                }
            }
        }

        let lit_end = pos.checked_add(lit_len).ok_or(Lz4Error::Corrupt)?;
        if lit_end > in_len {
            return Err(Lz4Error::Corrupt);
        }
        let next_out = out.len().checked_add(lit_len).ok_or(Lz4Error::Corrupt)?;
        if next_out > expected_len {
            return Err(Lz4Error::Corrupt);
        }
        out.extend_from_slice(&input[pos..lit_end]);
        pos = lit_end;

        if pos == in_len {
            if (token & 0x0f) != 0 {
                out.clear();
                return Err(Lz4Error::Corrupt);
            }
            break;
        }

        let offset_end = pos.checked_add(2).ok_or(Lz4Error::Corrupt)?;
        if offset_end > in_len {
            return Err(Lz4Error::Corrupt);
        }
        let offset = usize::from(u16::from_le_bytes([input[pos], input[pos + 1]]));
        pos = offset_end;
        if offset == 0 || offset > out.len() {
            return Err(Lz4Error::Corrupt);
        }

        let mut match_len = usize::from(token & 0x0f) + MIN_MATCH;
        if (token & 0x0f) == 15 {
            loop {
                let extra = *input.get(pos).ok_or(Lz4Error::Corrupt)?;
                pos += 1;
                match_len = match_len
                    .checked_add(usize::from(extra))
                    .ok_or(Lz4Error::Corrupt)?;
                if match_len > expected_len {
                    return Err(Lz4Error::Corrupt);
                }
                if extra != 255 {
                    break;
                }
            }
        }

        let target_out = out.len().checked_add(match_len).ok_or(Lz4Error::Corrupt)?;
        if target_out > expected_len {
            return Err(Lz4Error::Corrupt);
        }
        let match_start = out.len() - offset;
        if offset >= match_len {
            out.extend_from_within(match_start..match_start + match_len);
        } else {
            // Overlapping RLE copy.
            for index in 0..match_len {
                let byte = out[match_start + index];
                out.push(byte);
            }
        }
    }

    if out.len() != expected_len {
        out.clear();
        return Err(Lz4Error::Corrupt);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_repetitive_rle_and_mixed_payloads_deterministically() {
        let mut mixed = Vec::new();
        for idx in 0..128_u32 {
            mixed.extend_from_slice(b"riffdb-command-envelope-v3-org-acme-ticket-");
            mixed.extend_from_slice(&idx.to_be_bytes());
            mixed.extend_from_slice(&[0xaa; 37]);
        }
        let compressed_a = compress_block(&mixed).expect("mixed payload compresses");
        let compressed_b = compress_block(&mixed).expect("deterministic compression");
        assert_eq!(compressed_a, compressed_b);
        assert!(compressed_a.len() < mixed.len() / 2);

        let mut decoded = Vec::new();
        decompress_block_into(&compressed_a, mixed.len(), mixed.len(), &mut decoded)
            .expect("decompress mixed");
        assert_eq!(decoded, mixed);

        // Overlapping RLE match (offset = 1).
        let rle = vec![0x42_u8; 8192];
        let compressed_rle = compress_block(&rle).expect("rle compresses");
        assert!(compressed_rle.len() < 128);
        decompress_block_into(&compressed_rle, rle.len(), rle.len(), &mut decoded)
            .expect("decompress rle");
        assert_eq!(decoded, rle);
    }

    #[test]
    fn rejects_incompressible_and_malformed_inputs_fail_closed() {
        // Pseudo-random incompressible bytes return None.
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let random: Vec<u8> = (0..1024)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state & 0xff) as u8
            })
            .collect();
        assert!(compress_block(&random).is_none());

        let mut out = Vec::new();
        // Empty input or zero/oversized expected length.
        assert_eq!(
            decompress_block_into(&[], 10, 1024, &mut out),
            Err(Lz4Error::Corrupt)
        );
        assert_eq!(
            decompress_block_into(&[0x10, b'a'], 0, 1024, &mut out),
            Err(Lz4Error::Corrupt)
        );
        assert_eq!(
            decompress_block_into(&[0x10, b'a'], 2048, 1024, &mut out),
            Err(Lz4Error::Corrupt)
        );
        // Zero match offset.
        assert_eq!(
            decompress_block_into(&[0x10, b'a', 0x00, 0x00], 5, 1024, &mut out),
            Err(Lz4Error::Corrupt)
        );
        // Match offset beyond decoded output.
        assert_eq!(
            decompress_block_into(&[0x10, b'a', 0x05, 0x00], 5, 1024, &mut out),
            Err(Lz4Error::Corrupt)
        );
        // Truncated literal payload.
        assert_eq!(
            decompress_block_into(&[0x40, b'a', b'b'], 4, 1024, &mut out),
            Err(Lz4Error::Corrupt)
        );
        // Output length mismatch (shorter than expected).
        assert_eq!(
            decompress_block_into(&[0x20, b'a', b'b'], 4, 1024, &mut out),
            Err(Lz4Error::Corrupt)
        );
        // Output length overflow (longer than expected).
        assert_eq!(
            decompress_block_into(&[0x30, b'a', b'b', b'c'], 2, 1024, &mut out),
            Err(Lz4Error::Corrupt)
        );
    }
}
