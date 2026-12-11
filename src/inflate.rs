//! Incremental raw DEFLATE (RFC 1951) decoding for one Avro `deflate` block.
//!
//! The decoder is fed compressed slices as they arrive and writes decompressed
//! bytes into a caller-provided staging buffer; it never materializes the
//! whole (up to 64 MiB) block at once.

use miniz_oxide::inflate::stream::{inflate, InflateState};
use miniz_oxide::{DataFormat, MZFlush, MZStatus};

pub(crate) struct RawInflate {
    state: InflateState,
    pub stream_end: bool,
}

pub(crate) struct PumpResult {
    pub consumed: usize,
    pub written: usize,
    pub status: Result<MZStatus, miniz_oxide::MZError>,
}

impl RawInflate {
    pub fn new() -> Self {
        Self { state: InflateState::new(DataFormat::Raw), stream_end: false }
    }

    /// Feed `input`, decode into `output`.  Safe to call repeatedly with more
    /// input and/or fresh output space.
    pub fn pump(&mut self, input: &[u8], output: &mut [u8]) -> PumpResult {
        let r = inflate(&mut self.state, input, output, MZFlush::None);
        if matches!(r.status, Ok(MZStatus::StreamEnd)) {
            self.stream_end = true;
        }
        PumpResult { consumed: r.bytes_consumed, written: r.bytes_written, status: r.status }
    }
}

impl Default for RawInflate {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use miniz_oxide::deflate::compress_to_vec;

    /// Pump `compressed` through the streaming decoder with a tiny output
    /// buffer (forcing output-buffer cycling) and arbitrary input cuts.
    fn pump_chunked(compressed: &[u8], input_cut: usize, out_cap: usize) -> Vec<u8> {
        let mut dec = RawInflate::new();
        let mut out = Vec::new();
        let mut staging = vec![0u8; out_cap];
        let mut pos = 0;
        while pos < compressed.len() {
            let end = (pos + input_cut).min(compressed.len());
            let r = dec.pump(&compressed[pos..end], &mut staging);
            out.extend_from_slice(&staging[..r.written]);
            pos += r.consumed;
            if r.consumed == 0 && r.written == 0 {
                // The decoder wants more input than this cut offered; advance
                // by the cut window so the next iteration feeds fresh bytes.
                pos = end;
            }
            if dec.stream_end {
                break;
            }
        }
        // Drain any trailing output with empty input.
        loop {
            let r = dec.pump(&[], &mut staging);
            out.extend_from_slice(&staging[..r.written]);
            if r.written == 0 || dec.stream_end {
                break;
            }
        }
        out
    }

    #[test]
    fn decodes_raw_deflate() {
        let raw = b"the quick brown fox jumps over the lazy dog. ".repeat(4096);
        let compressed = compress_to_vec(&raw, 6);
        for cut in [1usize, 2, 3, 7, 64, 4096] {
            let got = pump_chunked(&compressed, cut, 128);
            assert_eq!(got, raw, "cut={cut}");
        }
    }
}
