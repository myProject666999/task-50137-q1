//! Shared test infrastructure: a deterministic Avro container builder,
//! fragmentation schedules, and drive helpers.  This module is compiled as
//! part of every integration test crate via `mod support;`.

#![allow(dead_code)]

use avro_stream::{AvroReader, Error, Limits, Value, VecSink};

// ---------------------------------------------------------------------------
// Low-level Avro binary writer
// ---------------------------------------------------------------------------

#[derive(Default)]
pub struct B {
    pub out: Vec<u8>,
}

impl B {
    pub fn new() -> Self {
        B { out: Vec::new() }
    }
    pub fn byte(&mut self, b: u8) {
        self.out.push(b);
    }
    pub fn bytes(&mut self, b: &[u8]) {
        self.out.extend_from_slice(b);
    }
    pub fn uleb(&mut self, mut u: u64) {
        loop {
            let mut b = (u & 0x7f) as u8;
            u >>= 7;
            if u != 0 {
                b |= 0x80;
            }
            self.out.push(b);
            if u == 0 {
                break;
            }
        }
    }
    pub fn z32(&mut self, v: i32) {
        self.z64(v as i64);
    }
    pub fn z64(&mut self, v: i64) {
        let u = ((v as u64) << 1) ^ ((v >> 63) as u64);
        self.uleb(u);
    }
    pub fn boolean(&mut self, v: bool) {
        self.byte(if v { 1 } else { 0 });
    }
    pub fn f32bits(&mut self, bits: u32) {
        self.out.extend_from_slice(&bits.to_le_bytes());
    }
    pub fn f64bits(&mut self, bits: u64) {
        self.out.extend_from_slice(&bits.to_le_bytes());
    }
    pub fn string(&mut self, s: &str) {
        let b = s.as_bytes();
        self.z64(b.len() as i64);
        self.bytes(b);
    }
    pub fn raw(&mut self, b: &[u8]) {
        self.z64(b.len() as i64);
        self.bytes(b);
    }
    pub fn enum_idx(&mut self, idx: i32) {
        self.z32(idx);
    }
    pub fn union_idx(&mut self, idx: i32) {
        self.z32(idx);
    }
    /// Positive blocked array/map header: one block of `n` then terminator.
    pub fn block_count(&mut self, n: i64) {
        self.z64(n);
    }
    pub fn end_blocks(&mut self) {
        self.z64(0);
    }
    /// Negative block count form: `-n` followed by the block byte size.
    pub fn neg_block_count(&mut self, n: i64, block_size: u64) {
        self.z64(-n);
        self.z64(block_size as i64);
    }
    pub fn into_vec(self) -> Vec<u8> {
        self.out
    }
}

// ---------------------------------------------------------------------------
// Container builder
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct BlockSpec {
    /// Declared record count in the block header.
    pub count: i64,
    /// Exact on-wire payload bytes (raw for null, raw-deflate for deflate).
    pub wire_payload: Vec<u8>,
    /// Override the declared payload size (defaults to wire_payload.len()).
    pub size_override: Option<u64>,
    /// Override the trailing sync marker (defaults to the file sync).
    pub sync_override: Option<[u8; 16]>,
    /// If true, omit the 16 sync bytes entirely (truncation tests).
    pub omit_sync: bool,
    /// If set, append this many extra bytes after the sync (next-block junk).
    pub trailing: Vec<u8>,
}

pub struct ContainerBuilder {
    pub schema_json: Vec<u8>,
    pub codec: &'static str,
    pub sync: [u8; 16],
    pub blocks: Vec<BlockSpec>,
    /// If set, replace the header sync entry with these bytes.
    pub header_sync_override: Option<[u8; 16]>,
    /// Omit the avro.sync metadata entry.
    pub omit_header_sync: bool,
    /// Use a negative-count form for the metadata map (test header parsing).
    pub header_map_negative: bool,
}

pub fn deterministic_sync(seed: u8) -> [u8; 16] {
    let mut s = [0u8; 16];
    let mut x = (seed as u64).wrapping_mul(6364136223846793005).wrapping_add(1);
    for b in s.iter_mut() {
        x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        *b = (x >> 33) as u8;
    }
    s
}

impl ContainerBuilder {
    pub fn new(schema_json: impl Into<Vec<u8>>, codec: &'static str) -> Self {
        ContainerBuilder {
            schema_json: schema_json.into(),
            codec,
            sync: deterministic_sync(0x51),
            blocks: Vec::new(),
            header_sync_override: None,
            omit_header_sync: false,
            header_map_negative: false,
        }
    }

    /// Add a block whose payload is already encoded (and compressed if the
    /// codec is deflate — see helpers [`null_block`] / [`deflate_block`]).
    pub fn raw_block(&mut self, count: i64, wire_payload: Vec<u8>) -> &mut BlockSpec {
        self.blocks.push(BlockSpec {
            count,
            wire_payload,
            size_override: None,
            sync_override: None,
            omit_sync: false,
            trailing: Vec::new(),
        });
        self.blocks.last_mut().unwrap()
    }

    pub fn null_block(&mut self, count: u64, record_bytes: Vec<u8>) {
        self.raw_block(count as i64, record_bytes);
    }

    pub fn deflate_block<'a>(
        &'a mut self,
        count: u64,
        uncompressed: &[u8],
        level: u8,
    ) -> &'a mut BlockSpec {
        let compressed = miniz_oxide::deflate::compress_to_vec(uncompressed, level);
        self.raw_block(count as i64, compressed)
    }

    pub fn build(&self) -> Vec<u8> {
        let mut out = B::new();
        out.bytes(b"Obj\x01");
        let sync = self.header_sync_override.unwrap_or(self.sync);

        // Metadata map<string,bytes> with 3 entries (schema, codec, sync).
        let entries: Vec<(&str, &[u8])> = {
            let mut e = vec![
                ("avro.schema", self.schema_json.as_slice()),
                ("avro.codec", self.codec.as_bytes()),
            ];
            if !self.omit_header_sync {
                e.push(("avro.sync", sync.as_slice()));
            }
            e
        };
        if self.header_map_negative {
            // Encode the whole map as one negative block: count = -N followed
            // by the byte size of the serialized entries.
            let mut body = B::new();
            for (k, v) in &entries {
                body.string(k);
                body.raw(v);
            }
            let body = body.into_vec();
            out.neg_block_count(entries.len() as i64, body.len() as u64);
            out.bytes(&body);
            out.end_blocks(); // map block sequence is always terminated by count 0
        } else {
            out.block_count(entries.len() as i64);
            for (k, v) in &entries {
                out.string(k);
                out.raw(v);
            }
            out.end_blocks();
        }

        for blk in &self.blocks {
            out.z64(blk.count);
            let size = blk.size_override.unwrap_or(blk.wire_payload.len() as u64);
            out.z64(size as i64);
            out.bytes(&blk.wire_payload);
            if !blk.omit_sync {
                let s = blk.sync_override.unwrap_or(self.sync);
                out.bytes(&s);
            }
            out.bytes(&blk.trailing);
        }
        out.into_vec()
    }
}

// ---------------------------------------------------------------------------
// Fragmentation schedules
// ---------------------------------------------------------------------------

pub fn split_fixed(data: &[u8], n: usize) -> Vec<Vec<u8>> {
    let n = n.max(1);
    data.chunks(n).map(<[u8]>::to_vec).collect()
}

pub fn split_one(data: &[u8]) -> Vec<Vec<u8>> {
    split_fixed(data, 1)
}

/// Deterministic pseudo-random chunk sizes in `[min, max]`.
pub fn split_random(data: &[u8], seed: u64, min: usize, max: usize) -> Vec<Vec<u8>> {
    let mut x = seed.wrapping_add(0x9e3779b97f4a7c15);
    let mut rng = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x.wrapping_mul(0x2545f4914f6cdd1d)
    };
    let mut out = Vec::new();
    let mut pos = 0;
    while pos < data.len() {
        let span = if max <= min { min } else { min + (rng() as usize % (max - min + 1)) };
        let end = (pos + span).min(data.len());
        out.push(data[pos..end].to_vec());
        pos = end;
    }
    out
}

/// Every possible two-way split of `data` (used for exhaustive boundary
/// checks on small files).
pub fn split_at_every_byte(data: &[u8]) -> Vec<Vec<Vec<u8>>> {
    (0..=data.len())
        .map(|i| vec![data[..i].to_vec(), data[i..].to_vec()])
        .collect()
}

// ---------------------------------------------------------------------------
// Driving helpers
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct Outcome {
    pub records: Vec<Value>,
    pub error: Option<Error>,
}

impl Outcome {
    pub fn ok(records: Vec<Value>) -> Self {
        Outcome { records, error: None }
    }
}

/// Feed the bytes represented by `chunks` through the reader, then finish.
/// `data` is accepted for call-site symmetry and may be used for assertions.
pub fn drive(_data: &[u8], chunks: &[Vec<u8>], limits: Limits) -> Outcome {
    let mut reader = AvroReader::new(limits);
    let mut sink = VecSink::default();
    let mut feed_error = None;
    for c in chunks {
        if let Err(e) = reader.feed(c, &mut sink) {
            feed_error = Some(e);
            break;
        }
    }
    let error = match feed_error {
        Some(e) => Some(e),
        None => match reader.finish() {
            Ok(()) => None,
            Err(e) => Some(e),
        },
    };
    Outcome { records: sink.0, error }
}

/// One-shot whole-file read (the local baseline).
pub fn whole(data: &[u8]) -> Outcome {
    match avro_stream::read_slice(data, Limits::default()) {
        Ok(records) => Outcome::ok(records),
        Err(e) => Outcome { records: Vec::new(), error: Some(e) },
    }
}

/// Default limits with the test profile's generous settings.
pub fn test_limits() -> Limits {
    Limits::default()
}

/// Assert that a fragmented run reproduces the whole-read records exactly and
/// the same error (kind + block + offset + wire_offset + records_emitted).
pub fn assert_fragmentation_matches(data: &[u8], label: &str) {
    let base = whole(data);
    let schedules: Vec<Vec<Vec<u8>>> = {
        let mut s = vec![split_one(data)];
        for n in [2usize, 3, 7, 16, 31, 64, 257, 4096] {
            s.push(split_fixed(data, n));
        }
        for seed in [1u64, 2, 3, 42, 12345] {
            s.push(split_random(data, seed, 1, 64));
            s.push(split_random(data, seed + 999, 1, 4096));
        }
        s
    };
    for (i, chunks) in schedules.iter().enumerate() {
        let got = drive(data, chunks, test_limits());
        assert_eq!(
            got.records, base.records,
            "{label}: schedule {i} ({:?}) records differ from whole read",
            chunks.iter().map(|c| c.len()).take(8).collect::<Vec<_>>()
        );
        assert_eq!(
            got.error.as_ref().map(|e| (e.kind, e.block, e.offset, e.wire_offset, e.records_emitted)),
            base.error.as_ref().map(|e| (e.kind, e.block, e.offset, e.wire_offset, e.records_emitted)),
            "{label}: schedule {i} error differs; got {:?} base {:?}",
            got.error, base.error
        );
    }
    // Exhaustive two-way splits for small inputs.
    if data.len() <= 4096 {
        for (i, two) in split_at_every_byte(data).iter().enumerate() {
            let got = drive(data, two, test_limits());
            assert_eq!(got.records, base.records, "{label}: two-way split at {i} records differ");
            assert_eq!(
                got.error.as_ref().map(|e| (e.kind, e.block, e.offset, e.wire_offset, e.records_emitted)),
                base.error.as_ref().map(|e| (e.kind, e.block, e.offset, e.wire_offset, e.records_emitted)),
                "{label}: two-way split at {i} error differs: got {:?} base {:?}",
                got.error, base.error
            );
        }
    }
}
