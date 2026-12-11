//! Performance / latency SLO checks from the task contract.
//!
//! These are `#[ignore]`d by default because they are timing-sensitive and
//! allocate large corpora.  Run with:
//!   cargo test --release --test perf -- --ignored --nocapture
//! The `avro-stream bench` subcommand runs the same measurements and prints
//! a report without asserting.

mod support;

use std::time::Instant;

use avro_stream::{AvroReader, CountSink};
use support::{B, ContainerBuilder};

const NUM_SCHEMA: &str = r#"{"type":"record","name":"N","fields":[
  {"name":"id","type":"long"},{"name":"name","type":"string"},
  {"name":"score","type":"double"},{"name":"ok","type":"boolean"},
  {"name":"ts","type":"long"}]}"#;

const VEC_SCHEMA: &str = r#"{"type":"record","name":"V","fields":[
  {"name":"vec","type":{"type":"array","items":"float"}}]}"#;

fn numbers_record(id: i64) -> Vec<u8> {
    let mut b = B::new();
    b.z64(id);
    b.string(&format!("user_{id:08x}"));
    b.f64bits(0x4009_21fb_5444_2d18u64.wrapping_add(id as u64));
    b.boolean(id & 1 == 0);
    b.z64(id * 7);
    b.into_vec()
}

fn vector_record(seed: u32) -> Vec<u8> {
    let mut b = B::new();
    b.block_count(768);
    for i in 0..768u32 {
        let bits = (seed.wrapping_add(i).wrapping_mul(0x9e37_79b9)) | 0x3f80_0000;
        b.f32bits(bits);
    }
    b.end_blocks();
    b.into_vec()
}

fn feed_all(data: &[u8], chunk: usize) -> CountSink {
    let mut reader = AvroReader::with_default_limits();
    let mut sink = CountSink::default();
    let mut pos = 0;
    while pos < data.len() {
        let n = (pos + chunk).min(data.len());
        reader.feed(&data[pos..n], &mut sink).unwrap();
        pos = n;
    }
    reader.finish().unwrap();
    sink
}

fn build_number_corpus(codec: &'static str, target_bytes: u64) -> Vec<u8> {
    let mut c = ContainerBuilder::new(NUM_SCHEMA.as_bytes().to_vec(), codec);
    let mut id = 0i64;
    let mut raw_total = 0u64;
    while raw_total < target_bytes {
        let mut payload = Vec::with_capacity(16 << 20);
        let mut n = 0u64;
        while payload.len() < (16 << 20) {
            payload.extend_from_slice(&numbers_record(id));
            id += 1;
            n += 1;
        }
        raw_total += payload.len() as u64;
        if codec == "deflate" {
            c.deflate_block(n, &payload, 6);
        } else {
            c.null_block(n, payload);
        }
    }
    c.build()
}

#[test]
#[ignore = "timing SLO"]
fn null_numbers_throughput_at_least_350mb_s() {
    let data = build_number_corpus("null", 256 << 20);
    let bytes = data.len() as u64;
    let t = Instant::now();
    let sink = feed_all(&data, 64 << 10);
    let secs = t.elapsed().as_secs_f64();
    let mbps = bytes as f64 / 1_000_000.0 / secs;
    eprintln!("null-numbers: {bytes} bytes, {} records, {secs:.3}s = {mbps:.1} MB/s", sink.count);
    assert!(mbps >= 350.0, "null throughput {mbps:.1} MB/s below 350");
}

#[test]
#[ignore = "timing SLO"]
fn deflate_output_throughput_at_least_150mb_s() {
    let data = build_number_corpus("deflate", 128 << 20);
    // Recover the uncompressed total from the file blocks is unnecessary: the
    // corpus builder targets 128 MiB of raw payload; measure wall time and use
    // the reader's emitted work via a counting sink plus known raw size.
    let raw = 128u64 << 20;
    let t = Instant::now();
    let sink = feed_all(&data, 64 << 10);
    let secs = t.elapsed().as_secs_f64();
    let mbps = raw as f64 / 1_000_000.0 / secs;
    eprintln!("deflate: ~{raw} output bytes in {secs:.3}s = {mbps:.1} MB/s ({} records, file {} B)",
        sink.count, data.len());
    assert!(mbps >= 150.0, "deflate output {mbps:.1} MB/s below 150");
}

#[test]
#[ignore = "timing SLO"]
fn vectors_768f_throughput_at_least_1gb_s() {
    let per = vector_record(1).len();
    let n_recs = (256 << 20) / per;
    let mut c = ContainerBuilder::new(VEC_SCHEMA.as_bytes().to_vec(), "null");
    let per_block = (16 << 20) / per;
    let mut made = 0;
    while made < n_recs {
        let n = per_block.min(n_recs - made);
        let mut payload = Vec::with_capacity(n * per);
        for i in 0..n {
            payload.extend_from_slice(&vector_record((made + i) as u32));
        }
        c.null_block(n as u64, payload);
        made += n;
    }
    let data = c.build();
    let bytes = data.len() as u64;
    let t = Instant::now();
    let sink = feed_all(&data, 64 << 10);
    let secs = t.elapsed().as_secs_f64();
    let gbps = bytes as f64 / 1_000_000_000.0 / secs;
    eprintln!("vectors: {n_recs} records x 768f ({per} B), {bytes} B in {secs:.3}s = {gbps:.2} GB/s ({} rec)", sink.count);
    assert!(gbps >= 1.0, "vector throughput {gbps:.2} GB/s below 1");
}

#[test]
#[ignore = "latency SLO"]
fn null_record_event_latency_mean_8us_p99_40us() {
    let n = 100_000usize;
    let mut payload = Vec::new();
    for i in 0..n {
        payload.extend_from_slice(&numbers_record(i as i64));
    }
    let data = {
        let mut c = ContainerBuilder::new(NUM_SCHEMA.as_bytes().to_vec(), "null");
        c.null_block(n as u64, payload.clone());
        c.build()
    };
    let payload_start = data.len() - 16 - payload.len();
    let mut reader = AvroReader::with_default_limits();
    let mut sink = CountSink::default();
    reader.feed(&data[..payload_start], &mut sink).unwrap();
    let mut lats = Vec::with_capacity(n);
    let mut off = 0;
    for i in 0..n {
        let len = numbers_record(i as i64).len();
        let t = Instant::now();
        reader
            .feed(&data[payload_start + off..payload_start + off + len], &mut sink)
            .unwrap();
        lats.push(t.elapsed());
        off += len;
    }
    assert_eq!(off, payload.len());
    let sync_off = payload_start + payload.len();
    reader.feed(&data[sync_off..sync_off + 16], &mut sink).unwrap();
    reader.finish().unwrap();
    lats.sort();
    let mean_us = lats.iter().sum::<std::time::Duration>().as_secs_f64() / n as f64 * 1e6;
    let p99_us = lats[(n as f64 * 0.99) as usize].as_secs_f64() * 1e6;
    eprintln!("null latency n={n} mean={mean_us:.3} us p99={p99_us:.3} us");
    assert!(mean_us <= 8.0, "mean latency {mean_us}us > 8");
    assert!(p99_us <= 40.0, "p99 latency {p99_us}us > 40");
}

#[test]
#[ignore = "latency SLO"]
fn deflate_first_64k_compressed_records_within_2ms() {
    let n = 200_000usize;
    let mut payload = Vec::new();
    for i in 0..n {
        payload.extend_from_slice(&numbers_record(i as i64));
    }
    let compressed = miniz_oxide::deflate::compress_to_vec(&payload, 6);
    let data = {
        let mut c = ContainerBuilder::new(NUM_SCHEMA.as_bytes().to_vec(), "deflate");
        c.deflate_block(n as u64, &payload, 6);
        c.build()
    };
    // The compressed block payload inside `data` equals `compressed`; locate it
    // via the known prefix search on its first 64 bytes.
    let probe = &compressed[..64.min(compressed.len())];
    let comp_start = data
        .windows(probe.len())
        .position(|w| w == probe)
        .expect("compressed payload present");
    let first64 = &compressed[..(64 * 1024).min(compressed.len())];
    let mut reader = AvroReader::with_default_limits();
    let mut sink = CountSink::default();
    reader.feed(&data[..comp_start], &mut sink).unwrap();
    let before = sink.count;
    let t = Instant::now();
    reader.feed(first64, &mut sink).unwrap();
    let ms = t.elapsed().as_secs_f64() * 1e3;
    let got = sink.count - before;
    eprintln!("deflate first 64KiB: {ms:.3} ms, {got} complete records available");
    assert!(got > 0, "no records decoded from first 64KiB");
    assert!(ms <= 2.0, "first-64KiB latency {ms:.3}ms > 2ms");
}
