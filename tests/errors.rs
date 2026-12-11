//! Exact error kinds/coordinates and chunking invariance for every mandated
//! malformed-input class.

mod support;

use avro_stream::{ErrorKind, Limits};
use support::*;

/// Baseline drive with the whole file as one chunk, plus every fragmentation
/// schedule; assert the error tuple and delivered records are identical.
fn assert_error_invariant(data: &[u8], label: &str) -> Outcome {
    let base = drive(data, &[data.to_vec()], Limits::default());
    assert!(base.error.is_some(), "{label}: expected an error");
    let schedules = [
        split_one(data),
        split_fixed(data, 2),
        split_fixed(data, 7),
        split_fixed(data, 64),
        split_random(data, 11, 1, 3),
        split_random(data, 22, 1, 257),
    ];
    for (i, chunks) in schedules.iter().enumerate() {
        let got = drive(data, chunks, Limits::default());
        assert_eq!(
            got.error.as_ref().map(error_tuple),
            base.error.as_ref().map(error_tuple),
            "{label}: schedule {i} error mismatch\n got={:?}\n base={:?}",
            got.error, base.error
        );
        assert_eq!(
            got.records.len(),
            base.records.len(),
            "{label}: schedule {i} delivered record count differs"
        );
    }
    base
}

fn error_tuple(e: &avro_stream::Error) -> (ErrorKind, Option<u64>, u64, Option<u64>, u64) {
    (e.kind, e.block, e.offset, e.wire_offset, e.records_emitted)
}

fn simple_file(schema: &str, codec: &'static str, blocks: Vec<BlockSpec>) -> Vec<u8> {
    let mut c = ContainerBuilder::new(schema.as_bytes().to_vec(), codec);
    c.blocks = blocks;
    c.build()
}

fn raw_block(count: i64, payload: Vec<u8>) -> BlockSpec {
    BlockSpec {
        count,
        wire_payload: payload,
        size_override: None,
        sync_override: None,
        omit_sync: false,
        trailing: Vec::new(),
    }
}

#[test]
fn overlong_int_varint_coordinates() {
    let schema = r#"{"type":"record","name":"V","fields":[{"name":"a","type":"int"}]}"#;
    // 6-byte varint: five continuation bytes then terminal; the 5th allowed
    // byte (payload offset 4) still has its continuation bit set.
    let bad = vec![0x80u8, 0x80, 0x80, 0x80, 0x80, 0x00];
    let data = simple_file(schema, "null", vec![raw_block(1, bad)]);
    let out = assert_error_invariant(&data, "bad-varint-int");
    let e = out.error.unwrap();
    assert_eq!(e.kind, ErrorKind::VarintTooLong);
    assert_eq!(e.block, Some(0));
    assert_eq!(e.offset, 4);
    // Block header is two one-byte varints (count=1, size=6).
    assert_eq!(e.wire_offset, Some(6));
    assert_eq!(e.records_emitted, 0);
}

#[test]
fn overlong_long_varint_coordinates() {
    let schema = r#"{"type":"record","name":"V","fields":[{"name":"a","type":"long"}]}"#;
    let bad = vec![0x80u8; 10].into_iter().chain([0x00]).collect::<Vec<_>>();
    let data = simple_file(schema, "null", vec![raw_block(1, bad)]);
    let out = assert_error_invariant(&data, "bad-varint-long");
    let e = out.error.unwrap();
    assert_eq!(e.kind, ErrorKind::VarintTooLong);
    assert_eq!(e.offset, 9);
    // count=1 (1 byte), size=11 -> zigzag 22 (1 byte): header length 2.
    assert_eq!(e.wire_offset, Some(11));
}

#[test]
fn overlong_block_header_varint_reports_block_offset() {
    // Valid header, then a first block whose *count* is an 11-byte overlong
    // long varint; the condemning 10th allowed byte is at block-relative 9.
    let sync = deterministic_sync(0x99);
    let schema = r#""int""#;
    let mut out = B::new();
    out.bytes(b"Obj\x01");
    out.block_count(3);
    out.string("avro.schema");
    out.raw(schema.as_bytes());
    out.string("avro.codec");
    out.raw(b"null");
    out.string("avro.sync");
    out.raw(&sync);
    out.end_blocks();
    out.bytes(&[0x80u8; 10]); // ten continuation bytes...
    out.byte(0x00); // ...and a terminal 11th byte (never reached legally)
    out.z64(0); // size (never reached)
    out.bytes(&sync);
    let data = out.into_vec();
    let out = assert_error_invariant(&data, "bad-block-header-varint");
    let e = out.error.unwrap();
    assert_eq!(e.kind, ErrorKind::VarintTooLong);
    assert_eq!(e.block, Some(0));
    assert_eq!(e.offset, 9);
    assert_eq!(e.wire_offset, Some(9));
}

#[test]
fn invalid_utf8_points_at_first_bad_byte() {
    let schema = r#"{"type":"record","name":"S","fields":[{"name":"s","type":"string"}]}"#;
    // length 3 (zigzag 6 -> 0x06), then A, 0xff (bad), B.
    let payload = vec![0x06u8, 0x41, 0xff, 0x42];
    let data = simple_file(schema, "null", vec![raw_block(1, payload)]);
    let out = assert_error_invariant(&data, "bad-utf8");
    let e = out.error.unwrap();
    assert_eq!(e.kind, ErrorKind::InvalidUtf8);
    assert_eq!(e.block, Some(0));
    // length prefix occupies payload offset 0; first invalid byte at payload 2.
    assert_eq!(e.offset, 2);
    assert_eq!(e.wire_offset, Some(4)); // hdr 2 + data offset 2
}

#[test]
fn enum_index_out_of_range() {
    let schema = r#"{"type":"record","name":"E","fields":[{"name":"e","type":{"type":"enum","name":"C","symbols":["A","B","C"]}}]}"#;
    let mut p = B::new();
    p.enum_idx(99); // zigzag(99)=198 -> c6 01
    let data = simple_file(schema, "null", vec![raw_block(1, p.into_vec())]);
    let out = assert_error_invariant(&data, "bad-enum");
    let e = out.error.unwrap();
    assert_eq!(e.kind, ErrorKind::EnumIndexOutOfRange);
    assert_eq!(e.offset, 0);
    assert!(e.message.contains("99"), "msg={}", e.message);
}

#[test]
fn union_branch_out_of_range() {
    let schema = r#"{"type":"record","name":"U","fields":[{"name":"u","type":["null","string"]}]}"#;
    let mut p = B::new();
    p.union_idx(7);
    p.string("x"); // irrelevant, branch check fails first
    let data = simple_file(schema, "null", vec![raw_block(1, p.into_vec())]);
    let out = assert_error_invariant(&data, "bad-union");
    let e = out.error.unwrap();
    assert_eq!(e.kind, ErrorKind::UnionBranchOutOfRange);
    assert_eq!(e.offset, 0);
    assert!(e.message.contains("7"), "msg={}", e.message);
}

#[test]
fn sync_mismatch_reports_block_and_emitted_count() {
    let schema = r#"{"type":"record","name":"R","fields":[{"name":"id","type":"long"}]}"#;
    let mut c = ContainerBuilder::new(schema.as_bytes().to_vec(), "null");
    let mut p0 = B::new();
    for i in 0..3 {
        p0.z64(i);
    }
    c.null_block(3, p0.into_vec());
    let mut p1 = B::new();
    for i in 10..14 {
        p1.z64(i);
    }
    let p1_bytes = p1.into_vec();
    let mut bad = c.sync;
    bad[0] ^= 0xFF;
    let spec = c.raw_block(4, p1_bytes.clone());
    spec.sync_override = Some(bad);
    let data = c.build();

    let out = assert_error_invariant(&data, "bad-sync-block1");
    assert_eq!(out.records.len(), 7, "all records from both blocks are delivered");
    let e = out.error.unwrap();
    assert_eq!(e.kind, ErrorKind::SyncMismatch);
    assert_eq!(e.block, Some(1));
    assert_eq!(e.records_emitted, 4);
    assert_eq!(e.declared_count, Some(4));
    assert_eq!(e.actual_count, Some(4));
    // Block 1 payload is four one-byte long values (0..3 zigzag of 10..13 are
    // 20..26 -> each one varint byte): len 4; header count=4 (1B) + size=4 (1B).
    assert_eq!(e.offset, p1_bytes.len() as u64);
    assert_eq!(e.wire_offset, Some(2 + p1_bytes.len() as u64));
}

#[test]
fn count_mismatch_declared_vs_actual() {
    let schema = r#"{"type":"record","name":"N","fields":[{"name":"id","type":"long"}]}"#;
    let mut p = B::new();
    p.z64(0);
    p.z64(1);
    p.z64(2);
    let payload = p.into_vec(); // 3 bytes
    let mut spec = raw_block(5, payload.clone()); // header declares 5
    spec.size_override = None;
    let data = simple_file(schema, "null", vec![spec]);
    let out = assert_error_invariant(&data, "bad-count");
    let e = out.error.unwrap();
    assert_eq!(e.kind, ErrorKind::CountMismatch);
    assert_eq!(e.block, Some(0));
    assert_eq!(e.declared_count, Some(5));
    assert_eq!(e.actual_count, Some(3));
    assert_eq!(e.records_emitted, 3);
    assert_eq!(e.offset, payload.len() as u64);
}

#[test]
fn unsupported_codec_is_header_error() {
    let data = {
        let mut c = ContainerBuilder::new(r#""int""#.as_bytes().to_vec(), "snappy");
        let mut p = B::new();
        p.z32(1);
        c.raw_block(1, p.into_vec());
        c.build()
    };
    let out = whole(&data);
    let e = out.error.expect("expected error");
    assert_eq!(e.kind, ErrorKind::UnsupportedCodec);
    assert_eq!(e.block, None);
    assert!(e.message.contains("snappy"));
}

#[test]
fn bad_magic_and_truncated_header() {
    let mut bad = vec![0u8; 64];
    bad[0..4].copy_from_slice(b"XXXX");
    let out = whole(&bad);
    let e = out.error.unwrap();
    assert_eq!(e.kind, ErrorKind::BadMagic);
    assert_eq!(e.block, None);

    let out = whole(b"Obj\x01");
    let e = out.error.unwrap();
    assert_eq!(e.kind, ErrorKind::HeaderTruncated);
}

#[test]
fn truncated_block_reports_block_and_partial_records() {
    let schema = r#"{"type":"record","name":"R","fields":[{"name":"id","type":"long"}]}"#;
    let mut c = ContainerBuilder::new(schema.as_bytes().to_vec(), "null");
    let mut p = B::new();
    for i in 0..100 {
        p.z64(i);
    }
    c.null_block(100, p.into_vec());
    let data = c.build();
    // Cut 100 bytes off the end (removes sync and part of the last records).
    let cut = &data[..data.len() - 100];
    let out = drive(cut, &[cut.to_vec()], Limits::default());
    let e = out.error.expect("expected truncation error");
    assert!(
        matches!(e.kind, ErrorKind::TruncatedInput | ErrorKind::CountMismatch),
        "unexpected kind {:?}", e.kind
    );
    assert_eq!(e.block, Some(0));
    assert!(e.records_emitted > 0, "earlier records stay valid");
    // One-byte fragmentation of the SAME cut must yield the same error.
    let chunks = split_one(cut);
    let got = drive(cut, &chunks, Limits::default());
    let ge = got.error.unwrap();
    assert_eq!(error_tuple(&ge), error_tuple(&e));
}

#[test]
fn corrupt_deflate_is_reported_not_panic() {
    let schema = r#"{"type":"record","name":"R","fields":[{"name":"id","type":"long"}]}"#;
    // Valid header + block header claiming a deflate payload of 16 garbage bytes.
    let sync = deterministic_sync(0x77);
    let mut out = B::new();
    out.bytes(b"Obj\x01");
    out.block_count(3);
    out.string("avro.schema");
    out.raw(schema.as_bytes());
    out.string("avro.codec");
    out.raw(b"deflate");
    out.string("avro.sync");
    out.raw(&sync);
    out.end_blocks();
    let garbage = vec![0xFFu8; 16];
    out.z64(3);
    out.z64(garbage.len() as i64);
    out.bytes(&garbage);
    out.bytes(&sync);
    let data = out.into_vec();
    let out = assert_error_invariant(&data, "corrupt-deflate");
    let e = out.error.unwrap();
    assert!(
        matches!(e.kind, ErrorKind::DeflateCorrupt | ErrorKind::DeflateTruncated),
        "got {:?}", e.kind
    );
    assert_eq!(e.block, Some(0));
}
