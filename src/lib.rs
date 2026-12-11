//! # avro-stream
//!
//! A fragmentation-safe, bounded-memory streaming reader for Apache Avro 1.11
//! object container files.
//!
//! The core entry point is [`AvroReader`]: create one per file (so 300 files
//! can be interleaved with 300 independent readers), feed it whatever byte
//! slices the transport delivers, and receive decoded [`Value`]s through a
//! [`RecordSink`] as soon as each record's final byte has arrived.
//!
//! ```no_run
//! use avro_stream::{AvroReader, VecSink};
//!
//! let mut reader = AvroReader::with_default_limits();
//! let mut sink = VecSink::default();
//!
//! // `chunk` is any fragment produced by the transport: a whole block, a
//! // TCP segment, or a single byte.  Feed fragments in arrival order.
//! let chunk: &[u8] = &[];
//! reader.feed(chunk, &mut sink).unwrap();
//! // ...feed remaining fragments...
//! reader.finish().unwrap();
//! for record in &sink.0 {
//!     let _ = record; // exact Avro value, including raw float bit patterns
//! }
//! ```
//!
//! The CLI (`avro-stream`) exposes `dump` (file → JSON Lines), `stream`
//! (stdin bytes → JSON Lines, the network-fragmentation entry point) and
//! `chunked` (synthetic fragmentation for verification).

mod inflate;
mod json;
mod reader;
mod schema;
mod value;
mod varint;

pub use reader::{
    read_from, read_slice, AvroReader, Codec, Error, ErrorKind, Limits,
};
pub use value::{to_json_string, write_json, CountSink, RecordSink, VecSink, Value};
pub use schema::Schema;
