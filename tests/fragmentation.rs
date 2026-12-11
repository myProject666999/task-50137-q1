//! Chunk-size independence and many-stream interleaving.

mod support;

use avro_stream::{AvroReader, Error, Limits, VecSink};
use support::*;

const SCHEMA: &str = r#"{
  "type":"record","name":"Row","namespace":"frag",
  "fields":[
    {"name":"id","type":"long"},
    {"name":"name","type":"string"},
    {"name":"score","type":"double"},
    {"name":"tags","type":{"type":"array","items":"string"}},
    {"name":"meta","type":{"type":"map","values":"long"}}
  ]
}"#;

fn encode_row(id: i64) -> Vec<u8> {
    let mut b = B::new();
    b.z64(id);
    b.string(&format!("row-{id}-{}", "x".repeat((id as usize) % 24)));
    b.f64bits(0x4009_21fb_5444_2d18u64.wrapping_add(id as u64));
    b.block_count(3);
    b.string("a");
    b.string("bb");
    b.string("ccc");
    b.end_blocks();
    b.block_count(2);
    b.string("k1");
    b.z64(id);
    b.string("k2");
    b.z64(id * 2);
    b.end_blocks();
    b.into_vec()
}

fn build_file(codec: &'static str, n: usize, blocks: usize) -> Vec<u8> {
    let mut c = ContainerBuilder::new(SCHEMA.as_bytes().to_vec(), codec);
    let per = (n + blocks - 1) / blocks;
    for _ in 0..blocks {
        let mut payload = Vec::new();
        let mut count = 0u64;
        for _ in 0..per {
            let id = payload.len() as i64 + count as i64 * 7;
            payload.extend_from_slice(&encode_row(id));
            count += 1;
        }
        if codec == "null" {
            c.null_block(count, payload);
        } else {
            c.deflate_block(count, &payload, 6);
        }
    }
    c.build()
}

#[test]
fn rich_fragmentation_matrix_both_codecs() {
    for codec in ["null", "deflate"] {
        let data = build_file(codec, 400, 4);
        let base = whole(&data);
        assert!(base.error.is_none(), "{codec} base error: {:?}", base.error);
        assert_eq!(base.records.len(), 400);
        assert_fragmentation_matches(&data, &format!("frag-{codec}"));
    }
}

#[test]
fn every_fixed_chunk_size_on_dense_file() {
    let data = build_file("null", 120, 1);
    let base = whole(&data);
    assert!(base.error.is_none());
    for n in 1..=64usize {
        let chunks = split_fixed(&data, n);
        let got = drive(&data, &chunks, Limits::default());
        assert_eq!(got.records, base.records, "chunk size {n} records differ");
        assert_eq!(
            got.error.as_ref().map(|e| (e.kind, e.block, e.offset, e.wire_offset, e.records_emitted)),
            base.error.as_ref().map(|e| (e.kind, e.block, e.offset, e.wire_offset, e.records_emitted)),
            "chunk size {n} error differs"
        );
    }
}

struct Stream {
    reader: AvroReader,
    sink: VecSink,
    chunks: Vec<Vec<u8>>,
    pos: usize,
    error: Option<Error>,
    dead: bool,
    expected: Vec<avro_stream::Value>,
}

#[test]
fn three_hundred_files_interleaved_byte_by_byte() {
    const N_STREAMS: usize = 300;
    const CORRUPT_STREAM: usize = 7;
    let mut streams = Vec::with_capacity(N_STREAMS);

    for i in 0..N_STREAMS {
        let n = 40 + (i % 30);
        let is_null = i % 2 == 0;
        let mut c = ContainerBuilder::new(
            SCHEMA.as_bytes().to_vec(),
            if is_null { "null" } else { "deflate" },
        );
        // Two blocks per file.
        let mut p0 = B::new();
        for j in 0..n / 2 {
            p0.out.extend_from_slice(&encode_row((i as i64) * 1000 + j as i64));
        }
        let mut p1 = B::new();
        for j in 0..n - n / 2 {
            p1.out.extend_from_slice(&encode_row((i as i64) * 1000 + 500 + j as i64));
        }
        let p0b = p0.into_vec();
        let p1b = p1.into_vec();
        let c0 = (n / 2) as u64;
        let c1 = (n - n / 2) as u64;
        if is_null {
            c.null_block(c0, p0b);
        } else {
            c.deflate_block(c0, &p0b, 6);
        }
        if i == CORRUPT_STREAM {
            let mut bad = c.sync;
            bad[3] ^= 0xFF;
            let spec = if is_null {
                c.raw_block(c1 as i64, p1b)
            } else {
                c.deflate_block(c1, &p1b, 6)
            };
            spec.sync_override = Some(bad);
        } else if is_null {
            c.null_block(c1, p1b);
        } else {
            c.deflate_block(c1, &p1b, 6);
        }
        let data = c.build();
        let expected = whole(&data);
        let chunks = split_random(&data, 1000 + i as u64, 1, 12);
        streams.push(Stream {
            reader: AvroReader::with_default_limits(),
            sink: VecSink::default(),
            chunks,
            pos: 0,
            error: None,
            dead: false,
            expected: expected.records,
        });
    }

    // Round-robin one fragment per stream per round: bytes of all 300 files
    // are delivered in arbitrary interleaving, each at a time.
    let mut rounds = 0;
    loop {
        let mut any = false;
        for s in streams.iter_mut() {
            if s.dead || s.pos >= s.chunks.len() {
                continue;
            }
            any = true;
            let chunk = s.chunks[s.pos].clone();
            s.pos += 1;
            if let Err(e) = s.reader.feed(&chunk, &mut s.sink) {
                s.error = Some(e);
                s.dead = true;
            }
        }
        rounds += 1;
        if !any {
            break;
        }
        assert!(rounds < 100_000, "interleave did not terminate");
    }

    let mut ok = 0;
    for (i, s) in streams.iter_mut().enumerate() {
        let n = 40 + (i % 30);
        if i == CORRUPT_STREAM {
            let e = s.error.as_ref().expect("corrupt stream must error");
            assert_eq!(e.kind, avro_stream::ErrorKind::SyncMismatch, "stream {i}: {e}");
            assert_eq!(e.block, Some(1));
            assert_eq!(e.records_emitted, (n - n / 2) as u64);
            // Both blocks' records were delivered before the block-1 sync error
            // (records stream out as decoded; sync is checked at block end).
            assert_eq!(s.sink.0.len(), n);
        } else {
            if let Some(e) = &s.error {
                panic!("stream {i} unexpectedly failed: {e}");
            }
            s.reader.finish().expect("clean finish");
            assert_eq!(s.sink.0, s.expected, "stream {i} records mismatch");
            assert_eq!(s.sink.0.len(), 40 + i % 30);
            ok += 1;
        }
    }
    assert_eq!(ok, N_STREAMS - 1);
}

#[test]
fn empty_chunks_are_noop() {
    let data = build_file("null", 10, 1);
    let mut r = AvroReader::with_default_limits();
    let mut sink = VecSink::default();
    r.feed(&[], &mut sink).unwrap();
    r.feed(&data[..10], &mut sink).unwrap();
    r.feed(&[], &mut sink).unwrap();
    r.feed(&data[10..], &mut sink).unwrap();
    r.finish().unwrap();
    assert_eq!(sink.0.len(), 10);
}
