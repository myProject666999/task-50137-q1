//! `avro-stream` command line interface.
//!
//! Subcommands:
//!   dump <FILE>            Read a container file and emit one JSON value per
//!                          record as JSON Lines (streaming, block by block).
//!   stream                 Read container bytes from stdin (arbitrary
//!                          fragmentation, e.g. a network pipe) and emit JSONL.
//!   chunked <FILE>         Feed a file through the push parser with synthetic
//!                          fragmentation (fixed / one-byte / random).
//!   bench <KIND>           Throughput and latency measurements.
//!
//! Data errors are emitted as one JSON object on stderr
//! (`{"kind":...,"block":...,"offset":...,...}`) and the process exits with
//! code 3; records already written to stdout remain valid.  Usage/I/O errors
//! exit with code 2.

use std::io::{self, Read, Write};
use std::process::ExitCode;
use std::time::Instant;

use avro_stream::{write_json, AvroReader, Error, RecordSink, Value};

// ---------------------------------------------------------------------------
// JSON Lines sink
// ---------------------------------------------------------------------------

struct JsonSink<W: Write> {
    w: W,
    had_error: bool,
}

impl<W: Write> JsonSink<W> {
    fn new(w: W) -> Self {
        JsonSink { w, had_error: false }
    }
}

impl<W: Write> RecordSink for JsonSink<W> {
    fn on_record(&mut self, record: Value) {
        if self.had_error {
            return;
        }
        if let Err(e) = write_json(&mut self.w, &record) {
            self.had_error = true;
            eprintln!("avro-stream: write error: {e}");
        } else if let Err(e) = self.w.write_all(b"\n") {
            self.had_error = true;
            eprintln!("avro-stream: write error: {e}");
        }
    }
}

fn report_error(e: &Error) {
    eprintln!("{}", e.to_json());
}

// ---------------------------------------------------------------------------
// Commands
// ---------------------------------------------------------------------------

fn cmd_dump(path: &str) -> Result<(), CliError> {
    let file = std::fs::File::open(path).map_err(|e| CliError::io(format!("open {path}: {e}")))?;
    let mut reader = io::BufReader::new(file);
    let stdout = io::stdout();
    let mut sink = JsonSink::new(stdout.lock());
    let mut ar = AvroReader::with_default_limits();
    let mut buf = vec![0u8; 64 << 10];
    loop {
        let n = match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(CliError::io(format!("read {path}: {e}"))),
        };
        if let Err(e) = ar.feed(&buf[..n], &mut sink) {
            return Err(CliError::data(e));
        }
    }
    if let Err(e) = ar.finish() {
        return Err(CliError::data(e));
    }
    let _ = io::stdout().flush();
    Ok(())
}

fn cmd_stream() -> Result<(), CliError> {
    let stdin = io::stdin();
    let mut reader = stdin.lock();
    let stdout = io::stdout();
    let mut sink = JsonSink::new(stdout.lock());
    let mut ar = AvroReader::with_default_limits();
    let mut buf = vec![0u8; 64 << 10];
    loop {
        let n = match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(CliError::io(format!("stdin read: {e}"))),
        };
        if let Err(e) = ar.feed(&buf[..n], &mut sink) {
            return Err(CliError::data(e));
        }
    }
    if let Err(e) = ar.finish() {
        return Err(CliError::data(e));
    }
    let _ = io::stdout().flush();
    Ok(())
}

fn cmd_chunked(args: &[String]) -> Result<(), CliError> {
    let mut path = None;
    let mut chunk = 64usize;
    let mut one_byte = false;
    let mut seed = 1u64;
    let mut random = false;
    let mut rmin = 1usize;
    let mut rmax = 64usize;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--chunk-size" => {
                i += 1;
                chunk = args.get(i).and_then(|s| s.parse().ok()).unwrap_or(64);
            }
            "--one-byte" => one_byte = true,
            "--random" => random = true,
            "--seed" => {
                i += 1;
                seed = args.get(i).and_then(|s| s.parse().ok()).unwrap_or(1);
            }
            "--random-min" => {
                i += 1;
                rmin = args.get(i).and_then(|s| s.parse().ok()).unwrap_or(1);
            }
            "--random-max" => {
                i += 1;
                rmax = args.get(i).and_then(|s| s.parse().ok()).unwrap_or(64);
            }
            "-h" | "--help" => return Err(CliError::usage(help_text())),
            other if !other.starts_with('-') && path.is_none() => path = Some(other.to_string()),
            other => return Err(CliError::usage(format!("unknown argument `{other}`\n\n{}", help_text()))),
        }
        i += 1;
    }
    let path = path.ok_or_else(|| CliError::usage(format!("chunked requires a FILE\n\n{}", help_text())))?;
    let data = std::fs::read(&path).map_err(|e| CliError::io(format!("read {path}: {e}")))?;

    let chunks: Vec<Vec<u8>> = if one_byte {
        data.chunks(1).map(<[u8]>::to_vec).collect()
    } else if random {
        chunk_random(&data, seed, rmin.max(1), rmax.max(rmin.max(1)))
    } else {
        data.chunks(chunk.max(1)).map(<[u8]>::to_vec).collect()
    };

    let stdout = io::stdout();
    let mut sink = JsonSink::new(stdout.lock());
    let mut ar = AvroReader::with_default_limits();
    for c in &chunks {
        if let Err(e) = ar.feed(c, &mut sink) {
            return Err(CliError::data(e));
        }
    }
    if let Err(e) = ar.finish() {
        return Err(CliError::data(e));
    }
    let _ = io::stdout().flush();
    Ok(())
}

fn chunk_random(data: &[u8], seed: u64, min: usize, max: usize) -> Vec<Vec<u8>> {
    let mut x = seed ^ 0x9e3779b97f4a7c15;
    let mut rng = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x.wrapping_mul(0x2545f4914f6cdd1d)
    };
    let mut out = Vec::new();
    let mut pos = 0;
    while pos < data.len() {
        let span = min + (rng() as usize % (max - min + 1));
        let end = (pos + span).min(data.len());
        out.push(data[pos..end].to_vec());
        pos = end;
    }
    out
}

// ---------------------------------------------------------------------------
// Benchmarks (self-contained corpus generation)
// ---------------------------------------------------------------------------

mod benchgen {
    pub struct B {
        pub out: Vec<u8>,
    }
    impl B {
        pub fn new() -> Self { B { out: Vec::new() } }
        pub fn uleb(&mut self, mut u: u64) {
            loop {
                let mut b = (u & 0x7f) as u8;
                u >>= 7;
                if u != 0 { b |= 0x80; }
                self.out.push(b);
                if u == 0 { break; }
            }
        }
        pub fn z64(&mut self, v: i64) {
            self.uleb(((v as u64) << 1) ^ ((v >> 63) as u64));
        }
        pub fn f64(&mut self, bits: u64) { self.out.extend_from_slice(&bits.to_le_bytes()); }
        pub fn f32(&mut self, bits: u32) { self.out.extend_from_slice(&bits.to_le_bytes()); }
        pub fn str(&mut self, s: &str) {
            let b = s.as_bytes();
            self.z64(b.len() as i64);
            self.out.extend_from_slice(b);
        }
        pub fn raw(&mut self, b: &[u8]) {
            self.z64(b.len() as i64);
            self.out.extend_from_slice(b);
        }
    }

    pub fn sync(seed: u8) -> [u8; 16] {
        let mut s = [0u8; 16];
        for (i, b) in s.iter_mut().enumerate() {
            *b = seed.wrapping_add(i as u8).wrapping_mul(0x9e);
        }
        s
    }

    /// Build a container with one or more blocks; `record_payloads` are the
    /// uncompressed concatenated record bytes per block.
    pub fn container(schema: &str, codec: &str, blocks: &[(u64, Vec<u8>)]) -> Vec<u8> {
        let sync = sync(0x77);
        let mut out = B::new();
        out.out.extend_from_slice(b"Obj\x01");
        out.z64(3);
        out.str("avro.schema");
        out.raw(schema.as_bytes());
        out.str("avro.codec");
        out.raw(codec.as_bytes());
        out.str("avro.sync");
        out.raw(&sync);
        out.z64(0);
        for (count, payload) in blocks {
            let wire = if codec == "deflate" {
                miniz_oxide::deflate::compress_to_vec(payload, 6)
            } else {
                payload.clone()
            };
            out.z64(*count as i64);
            out.z64(wire.len() as i64);
            out.out.extend_from_slice(&wire);
            out.out.extend_from_slice(&sync);
        }
        out.out
    }

    /// Encode a numbers+short-strings record (~120 bytes).
    pub fn numbers_record(id: i64) -> Vec<u8> {
        let mut b = B::new();
        b.z64(id);
        b.str(&format!("user_{id:08x}")); // 13 chars
        b.f64(0x4009_21fb_5444_2d18u64.wrapping_add(id as u64));
        b.out.push(if id & 1 == 0 { 0 } else { 1 });
        b.z64(id * 7);
        b.out
    }

    pub const NUMBERS_SCHEMA: &str = r#"{"type":"record","name":"N","fields":[
      {"name":"id","type":"long"},{"name":"name","type":"string"},
      {"name":"score","type":"double"},{"name":"ok","type":"boolean"},
      {"name":"ts","type":"long"}]}"#;

    pub const VECTOR_SCHEMA: &str = r#"{"type":"record","name":"V","fields":[
      {"name":"vec","type":{"type":"array","items":"float"}}]}"#;

    /// One 768-float record (3072 payload bytes + framing).
    pub fn vector_record(seed: u32) -> Vec<u8> {
        let mut b = B::new();
        b.z64(768); // array block count
        for i in 0..768u32 {
            let bits = (seed.wrapping_add(i).wrapping_mul(0x9e3779b9)) | 0x3f80_0000;
            b.f32(bits);
        }
        b.z64(0); // array terminator
        b.out
    }
}

fn run_bench(kind: &str, mb: u64) -> Result<(), CliError> {
    use avro_stream::CountSink;
    let target_bytes = mb * 1024 * 1024;
    match kind {
        "null-numbers" => {
            let rec_len = benchgen::numbers_record(0).len();
            let mut blocks: Vec<(u64, Vec<u8>)> = Vec::new();
            let mut id = 0i64;
            let target = target_bytes.max(64 << 20);
            let mut raw_total = 0u64;
            while raw_total < target && blocks.len() < 16 {
                let mut payload = Vec::with_capacity(16 << 20);
                let mut n = 0u64;
                while payload.len() < (16 << 20) {
                    payload.extend_from_slice(&benchgen::numbers_record(id));
                    id += 1;
                    n += 1;
                }
                raw_total += payload.len() as u64;
                blocks.push((n, payload));
            }
            let total_recs: u64 = blocks.iter().map(|(n, _)| n).sum();
            let data = benchgen::container(benchgen::NUMBERS_SCHEMA, "null", &blocks);
            let input_bytes = data.len() as u64;
            let mut ar = AvroReader::with_default_limits();
            let mut sink = CountSink::default();
            let start = Instant::now();
            let mut pos = 0;
            while pos < data.len() {
                let n = (pos + 64 * 1024).min(data.len());
                ar.feed(&data[pos..n], &mut sink).map_err(CliError::data)?;
                pos = n;
            }
            ar.finish().map_err(CliError::data)?;
            let secs = start.elapsed().as_secs_f64();
            println!(
                "null-numbers: {input_bytes} input bytes (~{rec_len} B/rec), {total_recs} records, {secs:.4}s, {:.1} MiB/s input, {:.0} rec/s",
                input_bytes as f64 / 1048576.0 / secs,
                total_recs as f64 / secs
            );
        }
        "deflate" => {
            let mut blocks = Vec::new();
            let mut id = 0i64;
            let raw_target = target_bytes.max(64 << 20);
            let mut raw_total = 0u64;
            while raw_total < raw_target && blocks.len() < 8 {
                let mut payload = Vec::with_capacity(16 << 20);
                let mut n = 0u64;
                while payload.len() < (16 << 20) {
                    payload.extend_from_slice(&benchgen::numbers_record(id));
                    id += 1;
                    n += 1;
                }
                raw_total += payload.len() as u64;
                blocks.push((n, payload));
            }
            let data = benchgen::container(benchgen::NUMBERS_SCHEMA, "deflate", &blocks);
            let comp_bytes = data.len() as u64;
            let mut ar = AvroReader::with_default_limits();
            let mut sink = CountSink::default();
            let mut pos = 0;
            let start = Instant::now();
            while pos < data.len() {
                let n = (pos + 64 * 1024).min(data.len());
                ar.feed(&data[pos..n], &mut sink).map_err(CliError::data)?;
                pos = n;
            }
            ar.finish().map_err(CliError::data)?;
            let secs = start.elapsed().as_secs_f64();
            println!(
                "deflate: {raw_total} decompressed bytes from {comp_bytes} container bytes, {} records, {secs:.4}s, {:.1} MiB/s output",
                sink.count,
                raw_total as f64 / 1048576.0 / secs
            );
        }
        "vectors" => {
            let rec = benchgen::vector_record(1);
            let per = rec.len();
            let n_recs = (target_bytes as usize / per).max(1);
            // Split into <= 16 MiB blocks so each block respects the 64 MiB
            // block limit (and mirrors realistic container writes).
            let per_block = (16 << 20) / per;
            let mut blocks = Vec::new();
            let mut made = 0usize;
            while made < n_recs {
                let n = per_block.min(n_recs - made);
                let mut payload = Vec::with_capacity(n * per);
                for i in 0..n {
                    payload.extend_from_slice(&benchgen::vector_record((made + i) as u32));
                }
                blocks.push((n as u64, payload));
                made += n;
            }
            let data = benchgen::container(benchgen::VECTOR_SCHEMA, "null", &blocks);
            let input_bytes = data.len() as u64;
            let mut ar = AvroReader::with_default_limits();
            let mut sink = CountSink::default();
            let start = Instant::now();
            let mut pos = 0;
            while pos < data.len() {
                let n = (pos + 64 * 1024).min(data.len());
                ar.feed(&data[pos..n], &mut sink).map_err(CliError::data)?;
                pos = n;
            }
            ar.finish().map_err(CliError::data)?;
            let secs = start.elapsed().as_secs_f64();
            println!(
                "vectors: {} x 768-float ({} B/record), {} bytes in {} block(s), {:.4}s, {:.1} MiB/s input",
                n_recs,
                per,
                input_bytes,
                blocks.len(),
                secs,
                input_bytes as f64 / 1048576.0 / secs
            );
        }
        "latency-null" => {
            // Header + block header first, then one record per feed.
            let n_recs = 200_000usize;
            let rec = benchgen::numbers_record(0);
            let per = rec.len();
            let mut payload = Vec::with_capacity(n_recs * per);
            for i in 0..n_recs {
                payload.extend_from_slice(&benchgen::numbers_record(i as i64));
            }
            let payload_len = payload.len();
            let data = benchgen::container(benchgen::NUMBERS_SCHEMA, "null", &[(n_recs as u64, payload)]);
            // The payload is the final region before the 16-byte sync; its
            // start follows the header map and the block count/size varints.
            let payload_start = data.len() - 16 - payload_len;
            let mut ar = AvroReader::with_default_limits();
            let mut sink = CountSink::default();
            // Feed the file header plus the block count/size header first.
            ar.feed(&data[..payload_start], &mut sink).map_err(CliError::data)?;
            let mut lats = Vec::with_capacity(n_recs);
            let mut off = 0usize;
            for i in 0..n_recs {
                let len = benchgen::numbers_record(i as i64).len();
                let t = Instant::now();
                ar.feed(
                    &data[payload_start + off..payload_start + off + len],
                    &mut sink,
                )
                .map_err(CliError::data)?;
                lats.push(t.elapsed());
                off += len;
            }
            assert_eq!(off, payload_len);
            // Deliver the block's trailing sync marker so finish() is clean.
            let sync_off = payload_start + payload_len;
            ar.feed(&data[sync_off..sync_off + 16], &mut sink).map_err(CliError::data)?;
            ar.finish().map_err(CliError::data)?;
            lats.sort();
            let mean = lats.iter().sum::<std::time::Duration>().as_secs_f64() / n_recs as f64 * 1e6;
            let p99 = lats[(n_recs as f64 * 0.99) as usize].as_secs_f64() * 1e6;
            println!("latency-null: n={n_recs} mean={mean:.3} us p99={p99:.3} us (SLO mean<=8us p99<=40us)");
        }
        "latency-deflate" => {
            let n_recs = 200_000usize;
            let mut payload = Vec::new();
            for i in 0..n_recs {
                payload.extend_from_slice(&benchgen::numbers_record(i as i64));
            }
            let compressed = miniz_oxide::deflate::compress_to_vec(&payload, 6);
            let data = benchgen::container(benchgen::NUMBERS_SCHEMA, "deflate", &[(n_recs as u64, payload)]);
            // The compressed payload inside `data` equals `compressed`; find
            // its offset by locating `compressed` (unique prefix of block).
            let comp_start = data.windows(compressed.len().min(64)).position(|w| w == &compressed[..w.len()])
                .unwrap_or(0);
            let first64 = &compressed[..(64 * 1024).min(compressed.len())];
            // Feed everything up to and including block header (comp_start),
            // then time the first 64KiB of compressed data.
            let mut ar = AvroReader::with_default_limits();
            let mut sink = CountSink::default();
            ar.feed(&data[..comp_start], &mut sink).map_err(CliError::data)?;
            let before = sink.count;
            let t = Instant::now();
            ar.feed(first64, &mut sink).map_err(CliError::data)?;
            let elapsed = t.elapsed();
            println!(
                "latency-deflate: first {} KiB compressed in {:.3} ms; records newly available: {} (SLO <=2ms)",
                first64.len() / 1024,
                elapsed.as_secs_f64() * 1e3,
                sink.count - before
            );
        }
        other => return Err(CliError::usage(format!("unknown bench kind `{other}`"))),
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Error / entry
// ---------------------------------------------------------------------------

enum CliError {
    Usage(String),
    Io(String),
    Data(Error),
}

impl CliError {
    fn usage(msg: impl Into<String>) -> Self { CliError::Usage(msg.into()) }
    fn io(msg: String) -> Self { CliError::Io(msg) }
    fn data(e: Error) -> Self { CliError::Data(e) }
}

fn help_text() -> &'static str {
    "avro-stream — fragmentation-safe streaming Avro 1.11 object-container reader\n\
\n\
USAGE:\n  avro-stream dump <FILE>\n  avro-stream stream\n  avro-stream chunked <FILE> [--chunk-size N] [--one-byte] [--random] [--seed S] [--random-min A] [--random-max B]\n  avro-stream bench <null-numbers|deflate|vectors|latency-null|latency-deflate> [--mb M]\n\n\
OUTPUT:\n  Records are written to stdout as JSON Lines (one JSON value per record).\n\
  Errors are written to stderr as one JSON object with kind/block/offset/\n\
  wire_offset/records_emitted/message; exit code 3 for data errors.\n"
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.first().map(String::as_str) {
        Some("dump") => cmd_dump(args.get(1).map(String::as_str).unwrap_or("")),
        Some("stream") => cmd_stream(),
        Some("chunked") => cmd_chunked(&args[1..]),
        Some("bench") => {
            let kind = args.get(1).map(String::as_str).unwrap_or("");
            let mut mb = 128u64;
            let mut i = 2;
            while i < args.len() {
                if args[i] == "--mb" {
                    i += 1;
                    mb = args.get(i).and_then(|s| s.parse().ok()).unwrap_or(128);
                }
                i += 1;
            }
            run_bench(kind, mb)
        }
        Some("-h") | Some("--help") | Some("help") | None => {
            eprint!("{}", help_text());
            return if args.is_empty() { ExitCode::from(2) } else { ExitCode::SUCCESS };
        }
        Some(other) => Err(CliError::usage(format!("unknown subcommand `{other}`\n\n{}", help_text()))),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(CliError::Usage(msg)) => {
            eprintln!("{msg}");
            ExitCode::from(2)
        }
        Err(CliError::Io(msg)) => {
            eprintln!("avro-stream: {msg}");
            ExitCode::from(2)
        }
        Err(CliError::Data(e)) => {
            report_error(&e);
            ExitCode::from(3)
        }
    }
}
