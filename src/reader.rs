//! Fragmentation-safe streaming reader for Apache Avro 1.11 object container
//! files.
//!
//! # Design
//!
//! The reader is a push parser: the caller hands it whatever byte slices the
//! transport produced ([`AvroReader::feed`]); every record whose bytes have
//! fully arrived is handed to a [`RecordSink`] before `feed` returns.  The
//! parser never buffers a whole block:
//!
//! * the wire queue retains only the undecoded suffix of the current block
//!   (at most one in-progress record, bounded by the 8 MiB record limit);
//! * for `deflate`, a 64 KiB staging buffer plus a compacting decoded queue
//!   keep decompressed residency bounded independent of the 64 MiB block
//!   limit;
//! * the header (schema ≤ 1 MiB) is accumulated once and freed from the wire
//!   cursor after parsing.
//!
//! Error coordinates: [`Error::block`] is the 0-based data-block ordinal and
//! [`Error::offset`] is the 0-based offset of the earliest byte in the
//! block's *decoded record stream* (post-codec for deflate; the raw payload
//! for `null`) that conclusively proves the content illegal.  For framing
//! errors (block-header varints, sync marker) [`Error::wire_offset`] gives
//! the offset inside the on-wire block including its two header varints.

use std::io::Read;

use crate::inflate::RawInflate;
use crate::schema::{Node, Schema};
use crate::value::{RecordSink, Value};
use crate::varint::{read_zigzag_i32, read_zigzag_i64, DErr};
use miniz_oxide::{MZError, MZStatus};

// ---------------------------------------------------------------------------
// Limits / errors
// ---------------------------------------------------------------------------

/// Resource and validation limits.  The defaults are exactly the task's
/// scale contract; every value is configurable for tests.
#[derive(Debug, Clone)]
pub struct Limits {
    /// Maximum accepted `avro.schema` JSON length (spec/task: 1 MiB).
    pub max_schema_bytes: usize,
    /// Maximum total header bytes accumulated before the header completes.
    pub max_header_bytes: usize,
    /// Maximum encoded length of a single length-prefixed value / fixed.
    pub max_record_bytes: usize,
    /// Maximum decompressed (or null-payload) size of one block (64 MiB).
    pub max_block_data: u64,
    /// Maximum on-wire compressed payload size sanity bound.
    pub max_block_wire: u64,
    /// Maximum total records in one file (300 000 000).
    pub max_records_total: u64,
    /// Maximum schema/decoder nesting depth (required edge case: 60).
    pub max_depth: usize,
    /// Inflate staging buffer size per pump.
    pub inflate_staging: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_schema_bytes: 1 << 20,
            max_header_bytes: 4 << 20,
            max_record_bytes: 8 << 20,
            max_block_data: 64 << 20,
            max_block_wire: 128 << 20,
            max_records_total: 300_000_000,
            max_depth: 4096,
            inflate_staging: 1 << 16,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Codec {
    Null,
    Deflate,
}

impl Codec {
    pub fn as_str(self) -> &'static str {
        match self {
            Codec::Null => "null",
            Codec::Deflate => "deflate",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    BadMagic,
    HeaderTruncated,
    SchemaTooLarge,
    SchemaInvalidJson,
    SchemaInvalid,
    UnsupportedCodec,
    MissingSchema,
    MissingSync,
    BadSyncLength,
    TruncatedInput,
    VarintTooLong,
    InvalidUtf8,
    EnumIndexOutOfRange,
    UnionBranchOutOfRange,
    InvalidBoolean,
    InvalidLength,
    BlockCountInvalid,
    BlockSizeInvalid,
    BlockTooLarge,
    RecordTooLarge,
    RecordLimitExceeded,
    DeflateCorrupt,
    DeflateTruncated,
    SyncMismatch,
    CountMismatch,
    DepthExceeded,
    Io,
}

impl ErrorKind {
    pub fn as_str(self) -> &'static str {
        match self {
            ErrorKind::BadMagic => "bad_magic",
            ErrorKind::HeaderTruncated => "header_truncated",
            ErrorKind::SchemaTooLarge => "schema_too_large",
            ErrorKind::SchemaInvalidJson => "schema_invalid_json",
            ErrorKind::SchemaInvalid => "schema_invalid",
            ErrorKind::UnsupportedCodec => "unsupported_codec",
            ErrorKind::MissingSchema => "missing_schema",
            ErrorKind::MissingSync => "missing_sync",
            ErrorKind::BadSyncLength => "bad_sync_length",
            ErrorKind::TruncatedInput => "truncated_input",
            ErrorKind::VarintTooLong => "varint_too_long",
            ErrorKind::InvalidUtf8 => "invalid_utf8",
            ErrorKind::EnumIndexOutOfRange => "enum_index_out_of_range",
            ErrorKind::UnionBranchOutOfRange => "union_branch_out_of_range",
            ErrorKind::InvalidBoolean => "invalid_boolean",
            ErrorKind::InvalidLength => "invalid_length",
            ErrorKind::BlockCountInvalid => "block_count_invalid",
            ErrorKind::BlockSizeInvalid => "block_size_invalid",
            ErrorKind::BlockTooLarge => "block_too_large",
            ErrorKind::RecordTooLarge => "record_too_large",
            ErrorKind::RecordLimitExceeded => "record_limit_exceeded",
            ErrorKind::DeflateCorrupt => "deflate_corrupt",
            ErrorKind::DeflateTruncated => "deflate_truncated",
            ErrorKind::SyncMismatch => "sync_mismatch",
            ErrorKind::CountMismatch => "count_mismatch",
            ErrorKind::DepthExceeded => "depth_exceeded",
            ErrorKind::Io => "io_error",
        }
    }
}

/// A deterministic reader error with all required coordinates.  Errors are
/// `Clone` so a failed reader can replay the same error to later calls.
#[derive(Debug, Clone)]
pub struct Error {
    pub kind: ErrorKind,
    /// 0-based data-block ordinal; `None` for file-header errors.
    pub block: Option<u64>,
    /// Earliest condemnable byte offset in the block's decoded record stream
    /// (or in the on-wire block header for header/sync framing errors).
    pub offset: u64,
    /// On-wire block-relative offset (block count varint = 0) when the
    /// coordinate is known on the wire.
    pub wire_offset: Option<u64>,
    /// Records already emitted from the failing block before the error.
    pub records_emitted: u64,
    /// Declared vs actually decoded counts for [`ErrorKind::CountMismatch`].
    pub declared_count: Option<u64>,
    pub actual_count: Option<u64>,
    pub message: String,
}

impl Error {
    pub(crate) fn header(kind: ErrorKind, offset: u64, message: impl Into<String>) -> Self {
        Self {
            kind,
            block: None,
            offset,
            wire_offset: None,
            records_emitted: 0,
            declared_count: None,
            actual_count: None,
            message: message.into(),
        }
    }

    /// Construct a block-scoped error.  `counts` carries
    /// `(declared, actual)` for count-mismatch errors.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn block(
        block: u64,
        offset: u64,
        records_emitted: u64,
        kind: ErrorKind,
        message: impl Into<String>,
        wire_offset: Option<u64>,
        counts: Option<(u64, u64)>,
    ) -> Self {
        Self {
            kind,
            block: Some(block),
            offset,
            wire_offset,
            records_emitted,
            declared_count: counts.map(|(d, _)| d),
            actual_count: counts.map(|(_, a)| a),
            message: message.into(),
        }
    }

    /// One-line JSON representation used by the CLI on stderr.
    pub fn to_json(&self) -> String {
        let block = match self.block {
            Some(b) => b.to_string(),
            None => "null".to_string(),
        };
        let wire = match self.wire_offset {
            Some(w) => w.to_string(),
            None => "null".to_string(),
        };
        let dc = match self.declared_count {
            Some(v) => v.to_string(),
            None => "null".to_string(),
        };
        let ac = match self.actual_count {
            Some(v) => v.to_string(),
            None => "null".to_string(),
        };
        let msg = json_escape(&self.message);
        format!(
            "{{\"kind\":\"{}\",\"block\":{block},\"offset\":{off},\"wire_offset\":{wire},\"records_emitted\":{em},\"declared_count\":{dc},\"actual_count\":{ac},\"message\":\"{msg}\"}}",
            self.kind.as_str(),
            off = self.offset,
            em = self.records_emitted,
        )
    }
}

fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 16);
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(b) = self.block {
            write!(f, "avro block {b} offset {}: {}", self.offset, self.message)
        } else {
            write!(f, "avro header offset {}: {}", self.offset, self.message)
        }
    }
}
impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::header(ErrorKind::Io, 0, format!("I/O error: {e}"))
    }
}

// ---------------------------------------------------------------------------
// Byte queue
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct Q {
    buf: Vec<u8>,
    head: usize,
}

impl Q {
    fn new() -> Self {
        Self { buf: Vec::new(), head: 0 }
    }
    fn push(&mut self, b: &[u8]) {
        self.buf.extend_from_slice(b);
    }
    #[inline]
    fn avail(&self) -> &[u8] {
        &self.buf[self.head..]
    }
    #[inline]
    fn len(&self) -> usize {
        self.buf.len() - self.head
    }
    #[inline]
    fn take(&mut self, n: usize) {
        self.head += n;
    }
    /// Ensure the backing allocation can hold at least `cap` bytes without
    /// exponential-growth overshoot past the record-size budget.
    fn ensure_capacity(&mut self, cap: usize) {
        if self.buf.capacity() < cap {
            let additional = cap.saturating_sub(self.buf.len());
            self.buf.reserve(additional);
        }
    }
    fn compact(&mut self) {
        if self.head == self.buf.len() {
            self.buf.clear();
            self.head = 0;
        } else if self.head > 65536 && self.head * 2 >= self.buf.len() {
            self.buf.drain(..self.head);
            self.head = 0;
        }
    }
    fn clear(&mut self) {
        self.buf.clear();
        self.head = 0;
    }
}

// ---------------------------------------------------------------------------
// Internal decoder outcomes
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub(crate) enum DFail {
    More,
    Bad(DFatal),
}

#[derive(Debug)]
pub(crate) enum DFatal {
    VarintTooLong { at: usize },
    InvalidUtf8 { at: usize },
    EnumOob { at: usize, index: i64, len: usize },
    UnionOob { at: usize, index: i64, len: usize },
    BadBool { at: usize, byte: u8 },
    BadLength { at: usize, len: i64 },
    TooLarge { at: usize, len: u64, max: usize },
    Depth,
    RecordLimit { at: usize },
}

type DRes<T> = Result<(T, usize), DFail>;

// ---------------------------------------------------------------------------
// Reader
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Header,
    BlockHeader,
    Payload,
    Sync,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    Next,
    Wait,
}

/// The streaming Avro container reader.  One instance serves exactly one
/// file; open one per concurrent file and feed chunks from each transport.
pub struct AvroReader {
    limits: Limits,
    schema: Option<Schema>,
    sync: [u8; 16],
    codec: Codec,
    wire: Q,
    phase: Phase,
    /// Ordinal of the block currently being parsed (0-based).
    block_index: u64,
    declared_count: u64,
    declared_size: u64,
    /// Encoded length of the block's count+size varints (on-wire header).
    block_hdr_len: usize,
    /// Bytes of decoded record stream consumed in the current block.
    data_consumed: u64,
    records_in_block: u64,
    records_total: u64,
    // deflate pipeline
    comp_fed: u64,
    data_total: u64,
    inflate: Option<RawInflate>,
    infl_out: Vec<u8>,
    out: Q,
    failed: Option<Error>,
}

impl AvroReader {
    pub fn new(limits: Limits) -> Self {
        let infl_out = vec![0u8; limits.inflate_staging.max(1024)];
        Self {
            limits,
            schema: None,
            sync: [0u8; 16],
            codec: Codec::Null,
            wire: Q::new(),
            phase: Phase::Header,
            block_index: 0,
            declared_count: 0,
            declared_size: 0,
            block_hdr_len: 0,
            data_consumed: 0,
            records_in_block: 0,
            records_total: 0,
            comp_fed: 0,
            data_total: 0,
            inflate: None,
            infl_out,
            out: Q::new(),
            failed: None,
        }
    }

    pub fn with_default_limits() -> Self {
        Self::new(Limits::default())
    }

    pub fn limits(&self) -> &Limits {
        &self.limits
    }

    /// The resolved writer schema (available after the header is parsed;
    /// `None` before the first successful `feed` that completes the header).
    pub fn schema(&self) -> Option<&Schema> {
        self.schema.as_ref()
    }

    /// The file's 16-byte sync marker once the header is parsed.
    pub fn sync_marker(&self) -> Option<&[u8; 16]> {
        self.schema.as_ref()?;
        Some(&self.sync)
    }

    pub fn codec(&self) -> Codec {
        self.codec
    }

    /// Number of fully completed blocks (sync verified).
    pub fn blocks_completed(&self) -> u64 {
        self.block_index
    }

    /// Total records emitted so far across all blocks.
    pub fn records_emitted_total(&self) -> u64 {
        self.records_total
    }

    /// Feed one transport chunk.  All records completed by these bytes are
    /// delivered to `sink` during this call.  A fatal error is returned and
    /// the reader becomes terminal; later calls replay the same error.
    pub fn feed<S: RecordSink>(&mut self, chunk: &[u8], sink: &mut S) -> Result<(), Error> {
        if let Some(e) = &self.failed {
            return Err(e.clone());
        }
        self.wire.push(chunk);
        loop {
            let step = match self.phase {
                Phase::Header => self.step_header(),
                Phase::BlockHeader => self.step_block_header(),
                Phase::Payload => self.step_payload(sink),
                Phase::Sync => self.step_sync(),
            };
            match step {
                Ok(Step::Next) => continue,
                Ok(Step::Wait) => break,
                Err(e) => {
                    self.failed = Some(e.clone());
                    return Err(e);
                }
            }
        }
        self.wire.compact();
        self.out.compact();
        Ok(())
    }

    /// Signal end of input.  A clean header-only / zero-block file yields
    /// `Ok(())`; a truncated header or block yields the coordinate error.
    pub fn finish(&mut self) -> Result<(), Error> {
        if let Some(e) = &self.failed {
            return Err(e.clone());
        }
        let res = match self.phase {
            Phase::Header => Err(Error::header(
                ErrorKind::HeaderTruncated,
                self.wire.len() as u64,
                "input ended before the Avro container header was complete (missing magic/metadata)",
            )),
            Phase::BlockHeader => {
                if self.wire.len() == 0 {
                    Ok(())
                } else {
                    Err(Error::block(
                        self.block_index,
                        self.wire.len() as u64,
                        0,
                        ErrorKind::TruncatedInput,
                        format!(
                            "input ended while reading block {} header ({} byte(s) present)",
                            self.block_index,
                            self.wire.len()
                        ),
                        None,
                        None,
                    ))
                }
            }
            Phase::Payload => Err(Error::block(
                self.block_index,
                self.data_consumed,
                self.records_in_block,
                ErrorKind::TruncatedInput,
                format!(
                    "input ended in block {} payload after {} record(s); block incomplete",
                    self.block_index, self.records_in_block
                ),
                None,
                None,
            )),
            Phase::Sync => Err(Error::block(
                self.block_index,
                self.data_consumed,
                self.records_in_block,
                ErrorKind::TruncatedInput,
                format!(
                    "input ended while reading the 16-byte sync marker of block {} ({} byte(s) available)",
                    self.block_index,
                    self.wire.len()
                ),
                Some(self.block_hdr_len as u64 + self.declared_size + self.wire.len() as u64),
                None,
            )),
        };
        if let Err(e) = &res {
            self.failed = Some(e.clone());
        }
        res
    }

    // -- header -------------------------------------------------------------

    fn step_header(&mut self) -> Result<Step, Error> {
        // Header accumulation is bounded inside parse_header (the parsed
        // header length is checked against max_header_bytes and the schema
        // against max_schema_bytes).  The wire queue may additionally contain
        // the first block bytes in the same chunk; those are not header.
        let parts = parse_header(self.wire.avail(), &self.limits)?;
        let Some(h) = parts else { return Ok(Step::Wait) };
        let schema = Schema::parse(&h.schema, &self.limits)?;
        self.schema = Some(schema);
        self.sync = h.sync;
        self.codec = h.codec;
        self.wire.take(h.header_len);
        self.phase = Phase::BlockHeader;
        Ok(Step::Next)
    }

    // -- block header -------------------------------------------------------

    fn step_block_header(&mut self) -> Result<Step, Error> {
        let buf = self.wire.avail();
        let (count, p1) = match read_zigzag_i64(buf, 0) {
            Ok(v) => v,
            Err(DErr::More) => return Ok(Step::Wait),
            Err(DErr::VarintTooLong { at }) => {
                return Err(self.wire_varint_error(at));
            }
        };
        let (size, p2) = match read_zigzag_i64(buf, p1) {
            Ok(v) => v,
            Err(DErr::More) => return Ok(Step::Wait),
            Err(DErr::VarintTooLong { at }) => {
                return Err(self.wire_varint_error(at));
            }
        };
        if count < 0 {
            return Err(Error::block(
                self.block_index, p1 as u64, 0, ErrorKind::BlockCountInvalid,
                format!("block {0} record count is negative ({count})", self.block_index),
                Some(0), None,
            ));
        }
        if size < 0 {
            return Err(Error::block(
                self.block_index, p2 as u64, 0, ErrorKind::BlockSizeInvalid,
                format!("block {} byte size is negative ({size})", self.block_index),
                Some(p2 as u64), None,
            ));
        }
        let count = count as u64;
        let size = size as u64;
        if size > self.limits.max_block_wire {
            return Err(Error::block(
                self.block_index, p2 as u64, 0, ErrorKind::BlockTooLarge,
                format!("block {} declares {size} payload bytes, exceeds wire limit {}", self.block_index, self.limits.max_block_wire),
                Some(p2 as u64), None,
            ));
        }
        if count > self.limits.max_records_total {
            return Err(Error::block(
                self.block_index, 0, 0, ErrorKind::RecordLimitExceeded,
                format!(
                    "block {} declares {count} records, exceeds file limit {}",
                    self.block_index, self.limits.max_records_total
                ),
                None, None,
            ));
        }
        self.wire.take(p2);
        self.declared_count = count;
        self.declared_size = size;
        self.block_hdr_len = p2;
        self.data_consumed = 0;
        self.records_in_block = 0;
        self.comp_fed = 0;
        self.data_total = 0;
        self.out.clear();
        self.inflate = match self.codec {
            Codec::Deflate => Some(RawInflate::new()),
            Codec::Null => None,
        };
        // Bound the queue that accumulates one in-progress record to roughly
        // the maximum record size so Vec doubling cannot push residency past
        // the 2x-record + 4 MiB budget.
        let record_room = self.limits.max_record_bytes + self.limits.inflate_staging;
        match self.codec {
            Codec::Null => self.wire.ensure_capacity(record_room),
            Codec::Deflate => self.out.ensure_capacity(record_room),
        }
        self.phase = Phase::Payload;
        Ok(Step::Next)
    }

    fn wire_varint_error(&self, at: usize) -> Error {
        Error::block(
            self.block_index,
            at as u64,
            0,
            ErrorKind::VarintTooLong,
            format!("block {} header varint exceeds the spec-allowed length at block offset {at}", self.block_index),
            Some(at as u64),
            None,
        )
    }

    // -- payload ------------------------------------------------------------

    fn step_payload<S: RecordSink>(&mut self, sink: &mut S) -> Result<Step, Error> {
        match self.codec {
            Codec::Null => self.step_payload_null(sink),
            Codec::Deflate => self.step_payload_deflate(sink),
        }
    }

    /// Record count this pump call may decode: the block's declared remaining
    /// count while we are still inside it, or unbounded once the declared
    /// count is reached (the drain direction for a count mismatch).
    fn pump_bound(&self) -> Option<u64> {
        if self.records_in_block < self.declared_count {
            Some(self.declared_count - self.records_in_block)
        } else {
            None
        }
    }

    fn step_payload_null<S: RecordSink>(&mut self, sink: &mut S) -> Result<Step, Error> {
        loop {
            let remaining = self.declared_size - self.data_consumed;
            let bound = std::cmp::min(self.wire.len() as u64, remaining) as usize;
            let buf: &[u8] = &self.wire.avail()[..bound];
            let maxr = self.pump_bound();
            let consumed = match pump_records(
                self.schema.as_ref().expect("schema set"),
                &self.limits,
                buf,
                sink,
                &mut self.records_in_block,
                &mut self.records_total,
                maxr,
            ) {
                Ok(c) => c,
                Err(f) => return Err(self.map_dfatal(f)),
            };
            self.wire.take(consumed);
            self.data_consumed += consumed as u64;

            // Clean completion: exactly the declared records and all payload.
            if self.records_in_block == self.declared_count
                && self.data_consumed == self.declared_size
            {
                self.finalize_count()?;
                self.phase = Phase::Sync;
                return Ok(Step::Next);
            }
            // More records than declared but the payload is fully consumed.
            if self.records_in_block > self.declared_count
                && self.data_consumed == self.declared_size
            {
                return Err(self.count_mismatch_or_truncated());
            }
            let tail = self.declared_size - self.data_consumed;
            if (self.wire.len() as u64) < tail {
                return Ok(Step::Wait); // more payload bytes are still in flight
            }
            // All declared payload bytes are present.  No consumption means
            // the next record is illegal/truncated; otherwise loop to drain
            // any extra records (count declared too low).
            if consumed == 0 {
                return Err(self.count_mismatch_or_truncated());
            }
        }
    }

    fn step_payload_deflate<S: RecordSink>(&mut self, sink: &mut S) -> Result<Step, Error> {
        let cap = self.infl_out.len();
        loop {
            let mut progress = false;
            let mut inflate_idle = false;

            // 1) One inflate call.  Feed whatever compressed payload bytes are
            //    available (bounded by the block's declared size); with no
            //    bytes left this is an output-drain continuation so a call
            //    that filled the staging buffer can still reach StreamEnd.
            if !self.inflate.as_ref().is_some_and(|i| i.stream_end) {
                let remaining_comp = self.declared_size - self.comp_fed;
                let take_len = std::cmp::min(self.wire.len() as u64, remaining_comp) as usize;
                let input: &[u8] = if take_len > 0 {
                    &self.wire.avail()[..take_len]
                } else {
                    &[]
                };
                let r = self
                    .inflate
                    .as_mut()
                    .expect("deflate pipeline initialized")
                    .pump(input, &mut self.infl_out[..cap]);
                if r.consumed > 0 {
                    self.wire.take(r.consumed);
                    self.comp_fed += r.consumed as u64;
                    progress = true;
                }
                if r.written > 0 {
                    self.out.push(&self.infl_out[..r.written]);
                    self.data_total += r.written as u64;
                    progress = true;
                    if self.data_total > self.limits.max_block_data {
                        return Err(self.data_error(
                            ErrorKind::BlockTooLarge,
                            self.data_total,
                            format!(
                                "block {} decompressed data exceeds {} bytes (limit)",
                                self.block_index, self.limits.max_block_data
                            ),
                        ));
                    }
                }
                match r.status {
                    Ok(MZStatus::StreamEnd) => progress = true,
                    Err(MZError::Data) | Err(MZError::Stream) => {
                        return Err(self.data_error(
                            ErrorKind::DeflateCorrupt,
                            self.data_consumed,
                            format!("block {} contains a corrupt raw DEFLATE stream", self.block_index),
                        ))
                    }
                    Ok(MZStatus::NeedDict) => {
                        return Err(self.data_error(
                            ErrorKind::DeflateCorrupt,
                            self.data_consumed,
                            format!("block {} DEFLATE stream requires a preset dictionary (unsupported)", self.block_index),
                        ))
                    }
                    Err(MZError::Buf) => {
                        if r.consumed == 0 && r.written == 0 {
                            inflate_idle = true; // waiting for more transport input
                        }
                    }
                    Ok(MZStatus::Ok) => {
                        if r.consumed == 0 && r.written == 0 {
                            inflate_idle = true;
                        }
                        // A full output buffer or any progress means another
                        // iteration can keep draining the stream.
                    }
                    Err(other) => {
                        return Err(self.data_error(
                            ErrorKind::DeflateCorrupt,
                            self.data_consumed,
                            format!("block {} DEFLATE error: {other:?}", self.block_index),
                        ))
                    }
                }
            }

            // 2) Decode all complete records the new output makes available.
            let maxr = self.pump_bound();
            let consumed = match pump_records(
                self.schema.as_ref().expect("schema set"),
                &self.limits,
                self.out.avail(),
                sink,
                &mut self.records_in_block,
                &mut self.records_total,
                maxr,
            ) {
                Ok(c) => c,
                Err(f) => return Err(self.map_dfatal(f)),
            };
            self.out.take(consumed);
            self.data_consumed += consumed as u64;
            self.out.compact();
            if consumed > 0 {
                progress = true;
            }

            let end = self.inflate.as_ref().is_some_and(|i| i.stream_end);

            // 3) Terminal / completion checks.
            if end && self.comp_fed < self.declared_size {
                return Err(self.data_error(
                    ErrorKind::DeflateCorrupt,
                    self.data_total,
                    format!(
                        "block {} DEFLATE stream ended after {} of {} declared payload bytes",
                        self.block_index, self.comp_fed, self.declared_size
                    ),
                ));
            }
            if !end && self.comp_fed == self.declared_size && inflate_idle {
                return Err(self.data_error(
                    ErrorKind::DeflateTruncated,
                    self.data_total,
                    format!("block {} DEFLATE stream is truncated", self.block_index),
                ));
            }
            if end
                && self.comp_fed == self.declared_size
                && self.records_in_block == self.declared_count
                && self.data_consumed == self.data_total
            {
                self.finalize_count()?;
                self.phase = Phase::Sync;
                return Ok(Step::Next);
            }
            if end
                && self.comp_fed == self.declared_size
                && self.records_in_block > self.declared_count
                && self.data_consumed == self.data_total
            {
                return Err(self.count_mismatch_or_truncated());
            }

            // 4) No forward progress possible without another transport chunk.
            if !progress {
                return Ok(Step::Wait);
            }
        }
    }

    // -- sync ---------------------------------------------------------------

    fn step_sync(&mut self) -> Result<Step, Error> {
        let buf = self.wire.avail();
        if buf.len() < 16 {
            return Ok(Step::Wait);
        }
        let sync_block_offset = self.block_hdr_len as u64 + self.declared_size;
        for k in 0..16 {
            if buf[k] != self.sync[k] {
                let wire_off = sync_block_offset + k as u64;
                return Err(Error {
                    kind: ErrorKind::SyncMismatch,
                    block: Some(self.block_index),
                    offset: self.data_consumed,
                    wire_offset: Some(wire_off),
                    records_emitted: self.records_in_block,
                    declared_count: Some(self.declared_count),
                    actual_count: Some(self.records_in_block),
                    message: format!(
                        "block {} sync marker mismatch at block wire offset {wire_off} (sync byte {k}: expected 0x{:02x}, found 0x{:02x}); {} record(s) already emitted from this block",
                        self.block_index, self.sync[k], buf[k], self.records_in_block
                    ),
                });
            }
        }
        self.wire.take(16);
        self.block_index += 1;
        self.phase = Phase::BlockHeader;
        Ok(Step::Next)
    }

    // -- block finalization -------------------------------------------------

    fn finalize_count(&mut self) -> Result<(), Error> {
        if self.records_in_block != self.declared_count {
            let msg = format!(
                "block {} declares {} record(s) but {} record(s) were decoded",
                self.block_index, self.declared_count, self.records_in_block
            );
            return Err(Error {
                kind: ErrorKind::CountMismatch,
                block: Some(self.block_index),
                offset: self.declared_size,
                wire_offset: if self.codec == Codec::Null {
                    Some(self.block_hdr_len as u64 + self.declared_size)
                } else {
                    None
                },
                records_emitted: self.records_in_block,
                declared_count: Some(self.declared_count),
                actual_count: Some(self.records_in_block),
                message: msg,
            });
        }
        Ok(())
    }

    fn count_mismatch_or_truncated(&self) -> Error {
        // The block's declared payload is fully present but the record stream
        // does not partition into exactly `declared_count` complete records.
        let kind = if self.records_in_block < self.declared_count {
            ErrorKind::CountMismatch
        } else {
            ErrorKind::CountMismatch
        };
        Error {
            kind,
            block: Some(self.block_index),
            offset: self.data_consumed,
            wire_offset: if self.codec == Codec::Null {
                Some(self.block_hdr_len as u64 + self.data_consumed)
            } else {
                None
            },
            records_emitted: self.records_in_block,
            declared_count: Some(self.declared_count),
            actual_count: Some(self.records_in_block),
            message: format!(
                "block {} record stream ends after {} decoded record(s); header declares {}",
                self.block_index, self.records_in_block, self.declared_count
            ),
        }
    }

    /// Build a content error whose `offset` is in decoded-block coordinates.
    fn data_error(&self, kind: ErrorKind, data_offset: u64, message: String) -> Error {
        Error {
            kind,
            block: Some(self.block_index),
            offset: data_offset,
            wire_offset: if self.codec == Codec::Null {
                Some(self.block_hdr_len as u64 + data_offset)
            } else {
                None
            },
            records_emitted: self.records_in_block,
            declared_count: Some(self.declared_count),
            actual_count: Some(self.records_in_block),
            message,
        }
    }

    fn map_dfatal(&self, f: DFatal) -> Error {
        let base = self.data_consumed;
        match f {
            DFatal::VarintTooLong { at } => self.data_error(
                ErrorKind::VarintTooLong,
                base + at as u64,
                format!(
                    "integer varint exceeds the spec-allowed length at block data offset {}",
                    base + at as u64
                ),
            ),
            DFatal::InvalidUtf8 { at } => self.data_error(
                ErrorKind::InvalidUtf8,
                base + at as u64,
                format!("string contains invalid UTF-8 at block data offset {}", base + at as u64),
            ),
            DFatal::EnumOob { at, index, len } => self.data_error(
                ErrorKind::EnumIndexOutOfRange,
                base + at as u64,
                format!(
                    "enum index {index} is out of range for {len} symbol(s) at block data offset {}",
                    base + at as u64
                ),
            ),
            DFatal::UnionOob { at, index, len } => self.data_error(
                ErrorKind::UnionBranchOutOfRange,
                base + at as u64,
                format!(
                    "union branch index {index} is out of range for {len} branch(es) at block data offset {}",
                    base + at as u64
                ),
            ),
            DFatal::BadBool { at, byte } => self.data_error(
                ErrorKind::InvalidBoolean,
                base + at as u64,
                format!("boolean byte 0x{byte:02x} is neither 0 nor 1 at block data offset {}", base + at as u64),
            ),
            DFatal::BadLength { at, len } => self.data_error(
                ErrorKind::InvalidLength,
                base + at as u64,
                format!("negative length {len} at block data offset {}", base + at as u64),
            ),
            DFatal::TooLarge { at, len, max } => self.data_error(
                ErrorKind::RecordTooLarge,
                base + at as u64,
                format!("length {len} exceeds per-value maximum {max} at block data offset {}", base + at as u64),
            ),
            DFatal::Depth => self.data_error(
                ErrorKind::DepthExceeded,
                base,
                format!("schema/value nesting exceeds {} levels", self.limits.max_depth),
            ),
            DFatal::RecordLimit { at } => self.data_error(
                ErrorKind::RecordLimitExceeded,
                base + at as u64,
                format!("file exceeds the {} record limit", self.limits.max_records_total),
            ),
        }
    }
}

/// Read an entire container from `r` using bounded reads and a streaming
/// reader.  Returns the total number of records delivered.
pub fn read_from<R: Read, S: RecordSink>(
    r: &mut R,
    limits: Limits,
    sink: &mut S,
) -> Result<u64, Error> {
    let mut reader = AvroReader::new(limits);
    let mut buf = vec![0u8; 64 << 10];
    loop {
        let n = match r.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(Error::from(e)),
        };
        reader.feed(&buf[..n], sink)?;
    }
    reader.finish()?;
    Ok(reader.records_emitted_total())
}

/// Convenience: parse a complete in-memory container in one feed (the
/// "local whole read" baseline used by tests).
pub fn read_slice(slice: &[u8], limits: Limits) -> Result<Vec<Value>, Error> {
    let mut reader = AvroReader::new(limits);
    let mut sink = crate::value::VecSink(Vec::new());
    reader.feed(slice, &mut sink)?;
    reader.finish()?;
    Ok(sink.0)
}

// ---------------------------------------------------------------------------
// Header parsing
// ---------------------------------------------------------------------------

struct HeaderParts {
    header_len: usize,
    schema: Vec<u8>,
    codec: Codec,
    sync: [u8; 16],
}

/// Internal header parse outcome: `Err(H::More)` means wait for more bytes.
enum H {
    More,
    Err(Error),
}

fn h_varint(buf: &[u8], pos: usize) -> Result<(i64, usize), H> {
    match read_zigzag_i64(buf, pos) {
        Ok(v) => Ok(v),
        Err(DErr::More) => Err(H::More),
        Err(DErr::VarintTooLong { at }) => Err(H::Err(Error::header(
            ErrorKind::VarintTooLong,
            at as u64,
            format!("header metadata varint exceeds allowed length at byte {at}"),
        ))),
    }
}

fn parse_header(buf: &[u8], limits: &Limits) -> Result<Option<HeaderParts>, Error> {
    if buf.len() < 4 {
        return Ok(None);
    }
    if &buf[0..4] != b"Obj\x01" {
        let mut hex = String::new();
        for b in &buf[0..4] {
            hex.push_str(&format!("{b:02x} "));
        }
        return Err(Error::header(
            ErrorKind::BadMagic,
            0,
            format!("bad Avro magic {hex}(expected `4f 62 6a 01` = `Obj\\x01`)"),
        ));
    }
    let result: Result<HeaderParts, H> = (|| {
        let mut pos = 4;
        let mut schema: Option<Vec<u8>> = None;
        let mut codec_name: Option<String> = None;
        let mut sync: Option<[u8; 16]> = None;
        loop {
            let (count, np) = h_varint(buf, pos)?;
            pos = np;
            if count == 0 {
                break;
            }
            let n_items = if count < 0 {
                let n = (-count) as usize;
                let (_block_size, sp) = h_varint(buf, pos)?;
                pos = sp;
                n
            } else {
                count as usize
            };
            for _ in 0..n_items {
                // Map key: a string (long byte length + UTF-8).
                let (klen, kp) = h_varint(buf, pos)?;
                pos = kp;
                if klen < 0 {
                    return Err(H::Err(Error::header(
                        ErrorKind::InvalidLength,
                        pos as u64,
                        "negative map key length in header metadata",
                    )));
                }
                let klen = klen as usize;
                if pos + klen > buf.len() {
                    return Err(H::More);
                }
                let key_bytes = &buf[pos..pos + klen];
                let key = std::str::from_utf8(key_bytes).map_err(|e| {
                    H::Err(Error::header(
                        ErrorKind::InvalidUtf8,
                        (pos + e.valid_up_to()) as u64,
                        format!("invalid UTF-8 in header metadata key: {e}"),
                    ))
                })?;
                pos += klen;
                // Map value: bytes (long length + raw bytes).
                let (vlen, vp) = h_varint(buf, pos)?;
                pos = vp;
                if vlen < 0 {
                    return Err(H::Err(Error::header(
                        ErrorKind::InvalidLength,
                        pos as u64,
                        "negative metadata value length",
                    )));
                }
                let vlen = vlen as usize;
                if pos + vlen > buf.len() {
                    return Err(H::More);
                }
                let val = &buf[pos..pos + vlen];
                pos += vlen;
                if pos > limits.max_header_bytes {
                    return Err(H::Err(Error::header(
                        ErrorKind::SchemaTooLarge,
                        pos as u64,
                        format!("header exceeds {} bytes", limits.max_header_bytes),
                    )));
                }
                match key {
                    "avro.schema" => {
                        if val.len() > limits.max_schema_bytes {
                            return Err(H::Err(Error::header(
                                ErrorKind::SchemaTooLarge,
                                0,
                                format!(
                                    "avro.schema is {} bytes, exceeds maximum {}",
                                    val.len(),
                                    limits.max_schema_bytes
                                ),
                            )));
                        }
                        schema = Some(val.to_vec());
                    }
                    "avro.codec" => {
                        codec_name = Some(String::from_utf8_lossy(val).into_owned());
                    }
                    "avro.sync" => {
                        if val.len() != 16 {
                            return Err(H::Err(Error::header(
                                ErrorKind::BadSyncLength,
                                pos as u64,
                                format!("avro.sync must be 16 bytes, got {}", val.len()),
                            )));
                        }
                        let mut s = [0u8; 16];
                        s.copy_from_slice(val);
                        sync = Some(s);
                    }
                    _ => {}
                }
            }
        }
        let schema = schema.ok_or_else(|| {
            H::Err(Error::header(ErrorKind::MissingSchema, 0, "header metadata missing required `avro.schema`"))
        })?;
        let sync = sync.ok_or_else(|| {
            H::Err(Error::header(ErrorKind::MissingSync, 0, "header metadata missing required `avro.sync`"))
        })?;
        let codec = match codec_name.as_deref() {
            None | Some("null") => Codec::Null,
            Some("deflate") => Codec::Deflate,
            Some(other) => {
                return Err(H::Err(Error::header(
                    ErrorKind::UnsupportedCodec,
                    0,
                    format!("unsupported Avro codec `{other}`: only `null` and `deflate` (raw RFC 1951) are supported"),
                )))
            }
        };
        Ok(HeaderParts { header_len: pos, schema, codec, sync })
    })();
    match result {
        Ok(h) => Ok(Some(h)),
        Err(H::More) => Ok(None),
        Err(H::Err(e)) => Err(e),
    }
}

// ---------------------------------------------------------------------------
// Schema-driven binary decoder
// ---------------------------------------------------------------------------

fn more() -> DFail {
    DFail::More
}

/// Decode records from the start of `buf`.  `max_records` bounds how many
/// records this call decodes (used to honor the block's declared count, which
/// also terminates zero-byte records such as empty records).  `None` means
/// "decode until the buffer cannot yield another complete record" (the drain
/// path for a count-mismatch block).  Returns the number of buffer bytes
/// consumed by complete records, or the first fatal decode failure.
fn pump_records<S: RecordSink>(
    schema: &Schema,
    limits: &Limits,
    buf: &[u8],
    sink: &mut S,
    records_in_block: &mut u64,
    records_total: &mut u64,
    max_records: Option<u64>,
) -> Result<usize, DFatal> {
    let root = schema.root;
    let mut pos = 0usize;
    let mut decoded_here = 0u64;
    loop {
        if let Some(max) = max_records {
            if decoded_here >= max {
                return Ok(pos);
            }
        }
        let pos_before = pos;
        match decode_value(schema, root, buf, pos, limits, 0) {
            Ok((value, np)) => {
                sink.on_record(value);
                *records_in_block += 1;
                *records_total += 1;
                decoded_here += 1;
                if *records_total > limits.max_records_total {
                    return Err(DFatal::RecordLimit { at: np });
                }
                pos = np;
                // A zero-byte record in the unbounded drain path must not spin
                // forever; hand control back to the caller.
                if np == pos_before && max_records.is_none() {
                    return Ok(pos);
                }
            }
            Err(DFail::More) => return Ok(pos),
            Err(DFail::Bad(f)) => return Err(f),
        }
    }
}

fn need_bytes(buf: &[u8], pos: usize, n: usize) -> DRes<()> {
    if pos + n <= buf.len() {
        Ok(((), pos))
    } else {
        Err(more())
    }
}/// Decode one value of schema node `id` starting at `buf[pos]`.  On success
/// returns the owned value and the position immediately after it.
fn decode_value(
    schema: &Schema,
    id: crate::schema::NodeId,
    buf: &[u8],
    pos: usize,
    limits: &Limits,
    depth: usize,
) -> DRes<Value> {
    if depth > limits.max_depth {
        return Err(DFail::Bad(DFatal::Depth));
    }
    let node = schema.node(id);
    match node {
        Node::Null => Ok((Value::Null, pos)),
        Node::Boolean => {
            need_bytes(buf, pos, 1)?;
            let b = buf[pos];
            match b {
                0 => Ok((Value::Boolean(false), pos + 1)),
                1 => Ok((Value::Boolean(true), pos + 1)),
                _ => Err(DFail::Bad(DFatal::BadBool { at: pos, byte: b })),
            }
        }
        Node::Int => {
            let (v, np) = match read_zigzag_i32(buf, pos) {
                Ok(x) => x,
                Err(DErr::More) => return Err(more()),
                Err(DErr::VarintTooLong { at }) => {
                    return Err(DFail::Bad(DFatal::VarintTooLong { at }))
                }
            };
            Ok((Value::Int(v), np))
        }
        Node::Long => {
            let (v, np) = match read_zigzag_i64(buf, pos) {
                Ok(x) => x,
                Err(DErr::More) => return Err(more()),
                Err(DErr::VarintTooLong { at }) => {
                    return Err(DFail::Bad(DFatal::VarintTooLong { at }))
                }
            };
            Ok((Value::Long(v), np))
        }
        Node::Float => {
            need_bytes(buf, pos, 4)?;
            let bits = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap());
            Ok((Value::FloatBits(bits), pos + 4))
        }
        Node::Double => {
            need_bytes(buf, pos, 8)?;
            let bits = u64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
            Ok((Value::DoubleBits(bits), pos + 8))
        }
        Node::Bytes => {
            let (bytes, np) = read_length_prefixed_bytes(buf, pos, limits)?;
            Ok((Value::Bytes(bytes), np))
        }
        Node::String => {
            let (s, np) = read_string(buf, pos, limits)?;
            Ok((Value::String(s), np))
        }
        Node::Fixed(def) => {
            let sz = def.size;
            if sz > limits.max_record_bytes {
                return Err(DFail::Bad(DFatal::TooLarge {
                    at: pos,
                    len: sz as u64,
                    max: limits.max_record_bytes,
                }));
            }
            need_bytes(buf, pos, sz)?;
            Ok((Value::Fixed(buf[pos..pos + sz].to_vec()), pos + sz))
        }
        Node::Enum(def) => {
            let start = pos;
            let (idx, np) = match read_zigzag_i32(buf, pos) {
                Ok(x) => x,
                Err(DErr::More) => return Err(more()),
                Err(DErr::VarintTooLong { at }) => {
                    return Err(DFail::Bad(DFatal::VarintTooLong { at }))
                }
            };
            if idx < 0 || idx as usize >= def.symbols.len() {
                return Err(DFail::Bad(DFatal::EnumOob {
                    at: start,
                    index: idx as i64,
                    len: def.symbols.len(),
                }));
            }
            let symbol = def.symbols[idx as usize].clone();
            Ok((Value::Enum { index: idx as u32, symbol }, np))
        }
        Node::Array { items } => decode_array(schema, *items, buf, pos, limits, depth),
        Node::Map { values } => decode_map(schema, *values, buf, pos, limits, depth),
        Node::Record(def) => {
            let mut fields = Vec::with_capacity(def.fields.len());
            let mut p = pos;
            for f in &def.fields {
                let (v, np) = decode_value(schema, f.ty, buf, p, limits, depth + 1)?;
                fields.push((f.name.clone(), v));
                p = np;
            }
            Ok((Value::Record(fields), p))
        }
        Node::Union(branches) => {
            let start = pos;
            let (branch, np) = match read_zigzag_i32(buf, pos) {
                Ok(x) => x,
                Err(DErr::More) => return Err(more()),
                Err(DErr::VarintTooLong { at }) => {
                    return Err(DFail::Bad(DFatal::VarintTooLong { at }))
                }
            };
            if branch < 0 || branch as usize >= branches.len() {
                return Err(DFail::Bad(DFatal::UnionOob {
                    at: start,
                    index: branch as i64,
                    len: branches.len(),
                }));
            }
            let bid = branches[branch as usize];
            let branch_name = branch_display_name(schema, bid);
            let (v, np) = decode_value(schema, bid, buf, np, limits, depth + 1)?;
            Ok((
                Value::Union { branch: branch as u32, branch_name, value: Box::new(v) },
                np,
            ))
        }
        Node::Placeholder => Err(DFail::Bad(DFatal::Depth)), // unresolved schema
    }
}

fn branch_display_name(schema: &Schema, id: crate::schema::NodeId) -> String {
    match schema.node(id) {
        Node::Record(d) => d.fqn.clone(),
        Node::Enum(d) => d.fqn.clone(),
        Node::Fixed(d) => d.fqn.clone(),
        Node::Array { .. } => "array".to_string(),
        Node::Map { .. } => "map".to_string(),
        Node::Union(_) => "union".to_string(),
        other => other.type_name().to_string(),
    }
}

/// Read a zig-zag long length prefix (must be non-negative and within the
/// per-value cap) followed by that many raw bytes.
fn read_length_prefixed_bytes(
    buf: &[u8],
    pos: usize,
    limits: &Limits,
) -> DRes<Vec<u8>> {
    let start = pos;
    let (len, np) = match read_zigzag_i64(buf, pos) {
        Ok(x) => x,
        Err(DErr::More) => return Err(more()),
        Err(DErr::VarintTooLong { at }) => {
            return Err(DFail::Bad(DFatal::VarintTooLong { at }))
        }
    };
    if len < 0 {
        return Err(DFail::Bad(DFatal::BadLength { at: start, len }));
    }
    let len = len as u64;
    if len > limits.max_record_bytes as u64 {
        return Err(DFail::Bad(DFatal::TooLarge { at: start, len, max: limits.max_record_bytes }));
    }
    let len = len as usize;
    if np + len > buf.len() {
        return Err(more());
    }
    Ok((buf[np..np + len].to_vec(), np + len))
}

/// Read a length-prefixed UTF-8 string with strict validation, reporting the
/// exact first invalid byte.
fn read_string(buf: &[u8], pos: usize, limits: &Limits) -> DRes<String> {
    let start = pos;
    let (len, np) = match read_zigzag_i64(buf, pos) {
        Ok(x) => x,
        Err(DErr::More) => return Err(more()),
        Err(DErr::VarintTooLong { at }) => {
            return Err(DFail::Bad(DFatal::VarintTooLong { at }))
        }
    };
    if len < 0 {
        return Err(DFail::Bad(DFatal::BadLength { at: start, len }));
    }
    let len = len as u64;
    if len > limits.max_record_bytes as u64 {
        return Err(DFail::Bad(DFatal::TooLarge { at: start, len, max: limits.max_record_bytes }));
    }
    let len = len as usize;
    if np + len > buf.len() {
        return Err(more());
    }
    let raw = &buf[np..np + len];
    if let Err(e) = std::str::from_utf8(raw) {
        return Err(DFail::Bad(DFatal::InvalidUtf8 { at: np + e.valid_up_to() }));
    }
    // SAFETY: just validated.
    let s = unsafe { String::from_utf8_unchecked(raw.to_vec()) };
    Ok((s, np + len))
}

/// Read one array/map block header.
///
/// Returns `(None, after_terminator_pos)` for the terminating zero count (the
/// cursor is advanced past that byte), or `(Some(item_count), first_item_pos)`
/// for a data block, handling the negative-count + block-size form.
fn read_block_count(buf: &[u8], p: usize) -> Result<(Option<usize>, usize), DFail> {
    let (count, np) = match read_zigzag_i64(buf, p) {
        Ok(v) => v,
        Err(DErr::More) => return Err(DFail::More),
        Err(DErr::VarintTooLong { at }) => {
            return Err(DFail::Bad(DFatal::VarintTooLong { at }))
        }
    };
    if count == 0 {
        return Ok((None, np));
    }
    let (n, item_pos) = if count < 0 {
        let n = (-count) as usize;
        let (_block_size, sp) = match read_zigzag_i64(buf, np) {
            Ok(v) => v,
            Err(DErr::More) => return Err(DFail::More),
            Err(DErr::VarintTooLong { at }) => {
                return Err(DFail::Bad(DFatal::VarintTooLong { at }))
            }
        };
        (n, sp)
    } else {
        (count as usize, np)
    };
    Ok((Some(n), item_pos))
}

/// Iterate the blocked count framing shared by arrays and maps.
fn decode_array(
    schema: &Schema,
    items: crate::schema::NodeId,
    buf: &[u8],
    pos: usize,
    limits: &Limits,
    depth: usize,
) -> DRes<Value> {
    // Compact dense paths for primitive item arrays (the 768-float SLO).
    match schema.node(items) {
        Node::Float => return decode_f32_array(buf, pos),
        Node::Double => return decode_f64_array(buf, pos),
        Node::Boolean => return decode_bool_array_compact(buf, pos),
        Node::Int => return decode_int_array(buf, pos),
        Node::Long => return decode_long_array(buf, pos),
        _ => {}
    }

    let mut out = Vec::new();
    let mut p = pos;
    loop {
        let (count, hp) = read_block_count(buf, p)?;
        let Some(n) = count else {
            p = hp; // consume the terminating zero
            break;
        };
        p = hp;
        for _ in 0..n {
            let (v, np2) = decode_value(schema, items, buf, p, limits, depth + 1)?;
            out.push(v);
            p = np2;
        }
    }
    Ok((Value::Array(out), p))
}

fn decode_f32_array(buf: &[u8], pos: usize) -> DRes<Value> {
    let mut out: Vec<u32> = Vec::new();
    let mut p = pos;
    loop {
        let (count, hp) = read_block_count(buf, p)?;
        let Some(n) = count else {
            p = hp;
            break;
        };
        p = hp;
        let need = n * 4;
        if p + need > buf.len() {
            return Err(DFail::More);
        }
        out.reserve(n);
        for k in 0..n {
            let s = p + k * 4;
            out.push(u32::from_le_bytes(buf[s..s + 4].try_into().unwrap()));
        }
        p += need;
    }
    Ok((Value::Floats(out), p))
}

fn decode_f64_array(buf: &[u8], pos: usize) -> DRes<Value> {
    let mut out: Vec<u64> = Vec::new();
    let mut p = pos;
    loop {
        let (count, hp) = read_block_count(buf, p)?;
        let Some(n) = count else {
            p = hp;
            break;
        };
        p = hp;
        let need = n * 8;
        if p + need > buf.len() {
            return Err(DFail::More);
        }
        out.reserve(n);
        for k in 0..n {
            let s = p + k * 8;
            out.push(u64::from_le_bytes(buf[s..s + 8].try_into().unwrap()));
        }
        p += need;
    }
    Ok((Value::Doubles(out), p))
}

fn decode_bool_array_compact(buf: &[u8], pos: usize) -> DRes<Value> {
    let mut out: Vec<bool> = Vec::new();
    let mut p = pos;
    loop {
        let (count, hp) = read_block_count(buf, p)?;
        let Some(n) = count else {
            p = hp;
            break;
        };
        p = hp;
        if p + n > buf.len() {
            return Err(DFail::More);
        }
        out.reserve(n);
        for k in 0..n {
            match buf[p + k] {
                0 => out.push(false),
                1 => out.push(true),
                b => return Err(DFail::Bad(DFatal::BadBool { at: p + k, byte: b })),
            }
        }
        p += n;
    }
    Ok((Value::Bools(out), p))
}

fn decode_int_array(buf: &[u8], pos: usize) -> DRes<Value> {
    let mut out: Vec<i32> = Vec::new();
    let mut p = pos;
    loop {
        let (count, hp) = read_block_count(buf, p)?;
        let Some(n) = count else {
            p = hp;
            break;
        };
        p = hp;
        out.reserve(n);
        for _ in 0..n {
            let (v, np) = match read_zigzag_i32(buf, p) {
                Ok(x) => x,
                Err(DErr::More) => return Err(DFail::More),
                Err(DErr::VarintTooLong { at }) => {
                    return Err(DFail::Bad(DFatal::VarintTooLong { at }))
                }
            };
            out.push(v);
            p = np;
        }
    }
    Ok((Value::Ints(out), p))
}

fn decode_long_array(buf: &[u8], pos: usize) -> DRes<Value> {
    let mut out: Vec<i64> = Vec::new();
    let mut p = pos;
    loop {
        let (count, hp) = read_block_count(buf, p)?;
        let Some(n) = count else {
            p = hp;
            break;
        };
        p = hp;
        out.reserve(n);
        for _ in 0..n {
            let (v, np) = match read_zigzag_i64(buf, p) {
                Ok(x) => x,
                Err(DErr::More) => return Err(DFail::More),
                Err(DErr::VarintTooLong { at }) => {
                    return Err(DFail::Bad(DFatal::VarintTooLong { at }))
                }
            };
            out.push(v);
            p = np;
        }
    }
    Ok((Value::Longs(out), p))
}

fn decode_map(
    schema: &Schema,
    values: crate::schema::NodeId,
    buf: &[u8],
    pos: usize,
    limits: &Limits,
    depth: usize,
) -> DRes<Value> {
    let mut out = Vec::new();
    let mut p = pos;
    loop {
        let (count, np) = match read_zigzag_i64(buf, p) {
            Ok(x) => x,
            Err(DErr::More) => return Err(more()),
            Err(DErr::VarintTooLong { at }) => {
                return Err(DFail::Bad(DFatal::VarintTooLong { at }))
            }
        };
        p = np;
        if count == 0 {
            break;
        }
        let n = if count < 0 {
            let n = (-count) as usize;
            let (_block_size, sp) = match read_zigzag_i64(buf, p) {
                Ok(x) => x,
                Err(DErr::More) => return Err(more()),
                Err(DErr::VarintTooLong { at }) => {
                    return Err(DFail::Bad(DFatal::VarintTooLong { at }))
                }
            };
            p = sp;
            n
        } else {
            count as usize
        };
        for _ in 0..n {
            let (key, kp) = read_string(buf, p, limits)?;
            p = kp;
            let (v, np2) = decode_value(schema, values, buf, p, limits, depth + 1)?;
            out.push((key, v));
            p = np2;
        }
    }
    Ok((Value::Map(out), p))
}
