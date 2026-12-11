//! The decoded Avro value model and the sink interface.
//!
//! Floating point values keep their raw IEEE-754 bit patterns (`FloatBits` /
//! `DoubleBits`) so NaN payloads and signed zeros survive unchanged; logical
//! types are never applied (the decoder follows the underlying schema type).

use std::io::Write;

/// A decoded Avro value.  Records and maps keep their wire/schema order.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Boolean(bool),
    Int(i32),
    Long(i64),
    /// Raw `f32` bits (preserves every NaN payload).
    FloatBits(u32),
    /// Raw `f64` bits.
    DoubleBits(u64),
    Bytes(Vec<u8>),
    String(String),
    Enum {
        index: u32,
        symbol: String,
    },
    Array(Vec<Value>),
    /// Compact dense primitive arrays (the 768-float vector fast path keeps
    /// each element at its on-wire width instead of a full `Value` enum).
    Floats(Vec<u32>),
    Doubles(Vec<u64>),
    Ints(Vec<i32>),
    Longs(Vec<i64>),
    Bools(Vec<bool>),
    Map(Vec<(String, Value)>),
    /// Record fields in schema declaration order: `(field name, value)`.
    Record(Vec<(String, Value)>),
    Union {
        branch: u32,
        /// Name of the branch schema as used in Avro JSON encoding.
        branch_name: String,
        value: Box<Value>,
    },
    Fixed(Vec<u8>),
}

/// Receives every fully decoded record as soon as its last byte has arrived.
/// Implementations must not assume records are buffered in bulk.
pub trait RecordSink {
    fn on_record(&mut self, record: Value);
}

/// A sink that collects records into a `Vec` (for tests and whole-file use).
#[derive(Debug, Default)]
pub struct VecSink(pub Vec<Value>);

impl RecordSink for VecSink {
    #[inline]
    fn on_record(&mut self, record: Value) {
        self.0.push(record);
    }
}

/// A sink that only counts records (for throughput/latency benchmarks).
#[derive(Debug, Default, Clone)]
pub struct CountSink {
    pub count: u64,
}

impl RecordSink for CountSink {
    #[inline]
    fn on_record(&mut self, _record: Value) {
        self.count += 1;
    }
}

// ---------------------------------------------------------------------------
// JSON Lines emission (the CLI's machine-readable format)
// ---------------------------------------------------------------------------

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Write a byte slice as standard padded base64 directly to `w`.
pub fn write_base64<W: Write>(w: &mut W, bytes: &[u8]) -> std::io::Result<()> {
    let mut chunk = [0u8; 3];
    let mut i = 0;
    while i + 3 <= bytes.len() {
        chunk.copy_from_slice(&bytes[i..i + 3]);
        let n = ((chunk[0] as u32) << 16) | ((chunk[1] as u32) << 8) | chunk[2] as u32;
        w.write_all(&[
            B64[((n >> 18) & 63) as usize],
            B64[((n >> 12) & 63) as usize],
            B64[((n >> 6) & 63) as usize],
            B64[(n & 63) as usize],
        ])?;
        i += 3;
    }
    let rem = bytes.len() - i;
    if rem == 1 {
        let n = (bytes[i] as u32) << 16;
        w.write_all(&[
            B64[((n >> 18) & 63) as usize],
            B64[((n >> 12) & 63) as usize],
            b'=',
            b'=',
        ])?;
    } else if rem == 2 {
        let n = ((bytes[i] as u32) << 16) | ((bytes[i + 1] as u32) << 8);
        w.write_all(&[
            B64[((n >> 18) & 63) as usize],
            B64[((n >> 12) & 63) as usize],
            B64[((n >> 6) & 63) as usize],
            b'=',
        ])?;
    }
    Ok(())
}

/// Write a dense f32 bit-array as a JSON array, preserving NaN tokens and the
/// sign of negative zero via the same token rules as scalars.
fn write_dense_f32<W: Write>(w: &mut W, bits: &[u32]) -> std::io::Result<()> {
    w.write_all(b"[")?;
    for (i, b) in bits.iter().enumerate() {
        if i > 0 {
            w.write_all(b",")?;
        }
        let f = f32::from_bits(*b);
        if f.is_finite() {
            write_float_token(w, &format!("{f}"))?;
        } else if f.is_nan() {
            w.write_all(b"NaN")?;
        } else if f > 0.0 {
            w.write_all(b"Infinity")?;
        } else {
            w.write_all(b"-Infinity")?;
        }
    }
    w.write_all(b"]")
}

/// Same for f64 bit arrays.
fn write_dense_f64<W: Write>(w: &mut W, bits: &[u64]) -> std::io::Result<()> {
    w.write_all(b"[")?;
    for (i, b) in bits.iter().enumerate() {
        if i > 0 {
            w.write_all(b",")?;
        }
        let f = f64::from_bits(*b);
        if f.is_finite() {
            write_float_token(w, &format!("{f}"))?;
        } else if f.is_nan() {
            w.write_all(b"NaN")?;
        } else if f > 0.0 {
            w.write_all(b"Infinity")?;
        } else {
            w.write_all(b"-Infinity")?;
        }
    }
    w.write_all(b"]")
}

/// Write a shortest-round-trip float rendering, guaranteeing a JSON float
/// token (a trailing `.0` for integer-like renderings such as `-0` or `1`) so
/// downstream parsers preserve the sign of negative zero.
fn write_float_token<W: Write>(w: &mut W, rendered: &str) -> std::io::Result<()> {
    w.write_all(rendered.as_bytes())?;
    if !rendered.contains('.') && !rendered.contains('e') && !rendered.contains('E') {
        w.write_all(b".0")?;
    }
    Ok(())
}

fn write_json_string<W: Write>(w: &mut W, s: &str) -> std::io::Result<()> {
    w.write_all(b"\"")?;
    let bytes = s.as_bytes();
    let mut start = 0;
    for (i, &b) in bytes.iter().enumerate() {
        match b {
            b'"' => {
                w.write_all(&bytes[start..i])?;
                w.write_all(b"\\\"")?;
                start = i + 1;
            }
            b'\\' => {
                w.write_all(&bytes[start..i])?;
                w.write_all(b"\\\\")?;
                start = i + 1;
            }
            0x08 => {
                w.write_all(&bytes[start..i])?;
                w.write_all(b"\\b")?;
                start = i + 1;
            }
            0x0C => {
                w.write_all(&bytes[start..i])?;
                w.write_all(b"\\f")?;
                start = i + 1;
            }
            b'\n' => {
                w.write_all(&bytes[start..i])?;
                w.write_all(b"\\n")?;
                start = i + 1;
            }
            b'\r' => {
                w.write_all(&bytes[start..i])?;
                w.write_all(b"\\r")?;
                start = i + 1;
            }
            b'\t' => {
                w.write_all(&bytes[start..i])?;
                w.write_all(b"\\t")?;
                start = i + 1;
            }
            b if b < 0x20 => {
                w.write_all(&bytes[start..i])?;
                write!(w, "\\u{:04x}", b)?;
                start = i + 1;
            }
            _ => {}
        }
    }
    w.write_all(&bytes[start..])?;
    w.write_all(b"\"")?;
    Ok(())
}

/// Emit the canonical JSON Lines representation of a value.
///
/// Mapping (documented in README):
/// * integers as JSON numbers;
/// * floats as shortest round-trip JSON numbers, with `NaN`/`Infinity`/
///   `-Infinity` tokens for non-finite bit patterns (Python `json` reads
///   these by default);
/// * `bytes`/`fixed` as standard base64 strings;
/// * `enum` as its symbol string;
/// * `record` as an object keyed by field name in schema order;
/// * `map` as a JSON object in wire order;
/// * `array` as a JSON array;
/// * union `null` branch as `null`, other branches as
///   `{"<branch name>": <value>}` (Avro JSON convention).
pub fn write_json<W: Write>(w: &mut W, v: &Value) -> std::io::Result<()> {
    match v {
        Value::Null => w.write_all(b"null"),
        Value::Boolean(b) => w.write_all(if *b { b"true" } else { b"false" }),
        Value::Int(i) => write!(w, "{i}"),
        Value::Long(i) => write!(w, "{i}"),
        Value::FloatBits(bits) => {
            let f = f32::from_bits(*bits);
            if f.is_finite() {
                write_float_token(w, &format!("{f}"))
            } else if f.is_nan() {
                w.write_all(b"NaN")
            } else if f > 0.0 {
                w.write_all(b"Infinity")
            } else {
                w.write_all(b"-Infinity")
            }
        }
        Value::DoubleBits(bits) => {
            let f = f64::from_bits(*bits);
            if f.is_finite() {
                write_float_token(w, &format!("{f}"))
            } else if f.is_nan() {
                w.write_all(b"NaN")
            } else if f > 0.0 {
                w.write_all(b"Infinity")
            } else {
                w.write_all(b"-Infinity")
            }
        }
        Value::Bytes(b) | Value::Fixed(b) => {
            w.write_all(b"\"")?;
            write_base64(w, b)?;
            w.write_all(b"\"")
        }
        Value::String(s) | Value::Enum { symbol: s, .. } => write_json_string(w, s),
        Value::Array(items) => {
            w.write_all(b"[")?;
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    w.write_all(b",")?;
                }
                write_json(w, item)?;
            }
            w.write_all(b"]")
        }
        Value::Floats(bits) => write_dense_f32(w, bits),
        Value::Doubles(bits) => write_dense_f64(w, bits),
        Value::Ints(vals) => {
            w.write_all(b"[")?;
            for (i, v) in vals.iter().enumerate() {
                if i > 0 {
                    w.write_all(b",")?;
                }
                write!(w, "{v}")?;
            }
            w.write_all(b"]")
        }
        Value::Longs(vals) => {
            w.write_all(b"[")?;
            for (i, v) in vals.iter().enumerate() {
                if i > 0 {
                    w.write_all(b",")?;
                }
                write!(w, "{v}")?;
            }
            w.write_all(b"]")
        }
        Value::Bools(vals) => {
            w.write_all(b"[")?;
            for (i, v) in vals.iter().enumerate() {
                if i > 0 {
                    w.write_all(b",")?;
                }
                w.write_all(if *v { b"true" } else { b"false" })?;
            }
            w.write_all(b"]")
        }
        Value::Map(pairs) => {
            w.write_all(b"{")?;
            for (i, (k, val)) in pairs.iter().enumerate() {
                if i > 0 {
                    w.write_all(b",")?;
                }
                write_json_string(w, k)?;
                w.write_all(b":")?;
                write_json(w, val)?;
            }
            w.write_all(b"}")
        }
        Value::Record(fields) => {
            w.write_all(b"{")?;
            for (i, (name, val)) in fields.iter().enumerate() {
                if i > 0 {
                    w.write_all(b",")?;
                }
                write_json_string(w, name)?;
                w.write_all(b":")?;
                write_json(w, val)?;
            }
            w.write_all(b"}")
        }
        Value::Union { branch: _, branch_name, value } => {
            if matches!(value.as_ref(), Value::Null) {
                w.write_all(b"null")
            } else {
                w.write_all(b"{")?;
                write_json_string(w, branch_name)?;
                w.write_all(b":")?;
                write_json(w, value)?;
                w.write_all(b"}")
            }
        }
    }
}

/// Convenience: render a value to an owned JSON line (without newline).
pub fn to_json_string(v: &Value) -> String {
    let mut buf = Vec::new();
    write_json(&mut buf, v).expect("writing to Vec cannot fail");
    String::from_utf8(buf).expect("JSON output is valid UTF-8")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_vectors() {
        for (raw, expected) in [
            (&b""[..], ""),
            (b"f", "Zg=="),
            (b"fo", "Zm8="),
            (b"foo", "Zm9v"),
            (b"foob", "Zm9vYg=="),
            (b"fooba", "Zm9vYmE="),
            (b"foobar", "Zm9vYmFy"),
        ] {
            let mut out = Vec::new();
            write_base64(&mut out, raw).unwrap();
            assert_eq!(String::from_utf8(out).unwrap(), expected);
        }
    }

    #[test]
    fn nan_bits_preserved_and_emitted_as_token() {
        let v = Value::FloatBits(0x7fc0_1234); // quiet NaN with payload
        let s = to_json_string(&v);
        assert_eq!(s, "NaN");
        // The bit pattern itself is what the library hands out.
        if let Value::FloatBits(b) = v {
            assert_eq!(b, 0x7fc0_1234);
        }
        let v64 = Value::DoubleBits(0x7ff8_0000_0000_0001);
        assert_eq!(to_json_string(&v64), "NaN");
    }

    #[test]
    fn json_escaping() {
        let v = Value::String("a\"b\\c\n\t \u{0001}é".to_string());
        let s = to_json_string(&v);
        assert!(
            s.contains(r#"a\"b\\c\n\t \u0001é"#),
            "got {s}"
        );
    }
}
