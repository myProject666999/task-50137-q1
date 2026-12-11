//! Strict Avro zig-zag LEB128 variable-length integer decoding.
//!
//! Avro encodes `int` as a zig-zag encoded 32-bit value and `long` as a
//! zig-zag encoded 64-bit value, both using unsigned LEB128 groups (7 payload
//! bits per byte, MSB = continuation).  A conforming `int` uses at most 5
//! bytes and a conforming `long` at most 10 bytes; the last byte may only
//! carry the value bits that fit the target width.  Encodings past those
//! limits are a hard error (the task contract calls this out explicitly).

/// Internal decoder failure.  `More` means the slice ended in the middle of
/// the construct; the caller must supply more bytes and retry the record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DErr {
    More,
    /// The byte at `at` is the first byte that conclusively makes the
    /// encoding illegal (continuation on the final allowed byte, or payload
    /// bits beyond the target width).
    VarintTooLong { at: usize },
}

/// Read an unsigned LEB128 value bounded to `width_bits` (32 or 64).
///
/// Returns `(unsigned value, position after the varint)`.  `pos` is the start
/// of the varint inside `buf`.
#[inline]
pub(crate) fn read_uleb(buf: &[u8], pos: usize, width_bits: u32) -> Result<(u64, usize), DErr> {
    let max_bytes = (width_bits + 6) / 7; // 5 for int, 10 for long
    let mut result: u64 = 0;
    let mut p = pos;
    for i in 0..max_bytes {
        if p >= buf.len() {
            return Err(DErr::More);
        }
        let b = buf[p];
        let payload = (b & 0x7f) as u64;
        let is_last_allowed = i + 1 == max_bytes;
        if is_last_allowed {
            // A continuation bit here promises another byte beyond the spec
            // allowed length: this byte is the earliest condemnable one.
            if b & 0x80 != 0 {
                return Err(DErr::VarintTooLong { at: p });
            }
            let valid_bits = width_bits - 7 * i as u32; // 4 for int's 5th byte, 1 for long's 10th
            let mask = if valid_bits >= 64 { u64::MAX } else { (1u64 << valid_bits) - 1 };
            if payload & !mask != 0 {
                return Err(DErr::VarintTooLong { at: p });
            }
        }
        result |= payload << (7 * i);
        p += 1;
        if b & 0x80 == 0 {
            return Ok((result, p));
        }
    }
    // The loop only falls through if the final byte had its continuation bit
    // set, which is handled above; keep this as a defensive error.
    Err(DErr::VarintTooLong { at: p })
}

/// Read a zig-zag `int` (32-bit).  Returns the signed value and new position.
#[inline]
pub(crate) fn read_zigzag_i32(buf: &[u8], pos: usize) -> Result<(i32, usize), DErr> {
    let (u, np) = read_uleb(buf, pos, 32)?;
    let u = u as u32;
    let v = ((u >> 1) as i32) ^ -((u & 1) as i32);
    Ok((v, np))
}

/// Read a zig-zag `long` (64-bit).  Returns the signed value and new position.
#[inline]
pub(crate) fn read_zigzag_i64(buf: &[u8], pos: usize) -> Result<(i64, usize), DErr> {
    let (u, np) = read_uleb(buf, pos, 64)?;
    let v = (u >> 1) as i64 ^ -((u & 1) as i64);
    Ok((v, np))
}

/// Zig-zag encode an i64 to its unsigned LEB128 representation (used by the
/// in-crate corpus builder / tests).
#[allow(dead_code)]
pub(crate) fn zigzag_encode_i64(v: i64) -> u64 {
    ((v as u64) << 1) ^ ((v >> 63) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn enc(mut u: u64) -> Vec<u8> {
        let mut out = Vec::new();
        loop {
            let mut b = (u & 0x7f) as u8;
            u >>= 7;
            if u != 0 {
                b |= 0x80;
            }
            out.push(b);
            if u == 0 {
                break;
            }
        }
        out
    }

    #[test]
    fn zigzag_roundtrip_examples() {
        for v in [0i64, -1, 1, -2, 2, -64, 63, 64, i32::MIN as i64, i32::MAX as i64] {
            let u = zigzag_encode_i64(v);
            let bytes = enc(u);
            let (got, np) = read_zigzag_i64(&bytes, 0).unwrap();
            assert_eq!(got, v);
            assert_eq!(np, bytes.len());
        }
    }

    #[test]
    fn int_rejects_six_byte_varint() {
        // A 6-byte LEB128 for a 32-bit value: bytes 0x80 0x80 0x80 0x80 0x80 0x00
        // (five continuation bytes then terminal).  The 5th allowed byte
        // (index 4, 0x80) still has continuation set -> condemn at pos 4.
        let buf = [0x80u8, 0x80, 0x80, 0x80, 0x80, 0x00];
        match read_zigzag_i32(&buf, 0) {
            Err(DErr::VarintTooLong { at }) => assert_eq!(at, 4),
            other => panic!("expected TooLong, got {:?}", other),
        }
    }

    #[test]
    fn int_rejects_overflow_payload_in_fifth_byte() {
        // 5-byte varint: four continuation bytes then a terminal 5th byte
        // carrying payload bit 4 (value bit 32): 0x10.
        let buf = [0x80u8, 0x80, 0x80, 0x80, 0x10];
        match read_zigzag_i32(&buf, 0) {
            Err(DErr::VarintTooLong { at }) => assert_eq!(at, 4),
            other => panic!("expected TooLong/overflow, got {:?}", other),
        }
    }

    #[test]
    fn long_allows_ten_bytes_only_with_top_bit() {
        // Max legal u64 zigzag-ish: 10 bytes, 10th byte = 0x01.
        let mut buf = vec![0xffu8; 9];
        buf.push(0x01);
        let (u, np) = read_uleb(&buf, 0, 64).unwrap();
        assert_eq!(u, u64::MAX);
        assert_eq!(np, 10);
        // 10th byte with extra payload bit -> overflow.
        let mut buf2 = vec![0xffu8; 9];
        buf2.push(0x03);
        assert!(matches!(
            read_uleb(&buf2, 0, 64),
            Err(DErr::VarintTooLong { at: 9 })
        ));
        // 11th byte needed (10th has continuation).
        let mut buf3 = vec![0xffu8; 10];
        buf3.push(0x00);
        assert!(matches!(
            read_uleb(&buf3, 0, 64),
            Err(DErr::VarintTooLong { at: 9 })
        ));
    }

    #[test]
    fn truncated_returns_more() {
        assert_eq!(read_zigzag_i64(&[0x80], 0), Err(DErr::More));
        assert_eq!(read_zigzag_i32(&[], 0), Err(DErr::More));
    }

    #[test]
    fn non_minimal_within_cap_accepted() {
        // 0 encoded as 0x80 0x00 (2 bytes) is within the int cap.
        let (v, np) = read_zigzag_i32(&[0x80, 0x00], 0).unwrap();
        assert_eq!(v, 0);
        assert_eq!(np, 2);
    }
}
