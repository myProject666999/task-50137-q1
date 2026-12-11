//! End-to-end conformance: every Avro type, name references, recursion, and
//! the required corner cases (header-only, empty block, empty record, null
//! union, 60-level nesting, 8 MiB record).

mod support;

use avro_stream::{Limits, Value};
use support::*;

const RICH_SCHEMA: &str = r#"{
  "type": "record", "name": "Rich", "namespace": "t",
  "fields": [
    {"name": "null_f",  "type": "null"},
    {"name": "bool_f",  "type": "boolean"},
    {"name": "int_f",   "type": "int"},
    {"name": "long_f",  "type": "long"},
    {"name": "float_f", "type": "float"},
    {"name": "double_f","type": "double"},
    {"name": "bytes_f", "type": "bytes"},
    {"name": "string_f","type": "string"},
    {"name": "enum_f",  "type": {"type":"enum","name":"Color","symbols":["RED","GREEN","BLUE"]}},
    {"name": "fixed_f", "type": {"type":"fixed","name":"Hash","size":4}},
    {"name": "arr_i",   "type": {"type":"array","items":"int"}},
    {"name": "arr_f",   "type": {"type":"array","items":"float"}},
    {"name": "map_s",   "type": {"type":"map","values":"string"}},
    {"name": "union_f", "type": ["null","string","t.Color"]},
    {"name": "nested",  "type": {"type":"record","name":"Inner",
      "fields": [{"name":"x","type":"long"},{"name":"y","type":"string"}]}}
  ]
}"#;

fn encode_rich_record() -> Vec<u8> {
    let mut b = B::new();
    // null_f encodes as zero bytes (nothing to write).
    b.boolean(true); // bool_f -> payload offset 0
    b.z32(-12345); // int_f
    b.z64(-9_000_000_000_000); // long_f
    b.f32bits(0x40490fdb); // pi-ish f32
    b.f64bits(0x3ff921fb54442d18); // pi f64
    b.raw(b"\x00\x01\xfe\xff"); // bytes_f
    b.string("héllo wörld 🐧"); // string_f
    b.enum_idx(2); // BLUE
    b.bytes(&[0xde, 0xad, 0xbe, 0xef]); // fixed_f
    // arr_i = [1, -2, 3] with positive block count then terminator
    b.block_count(3);
    b.z32(1);
    b.z32(-2);
    b.z32(3);
    b.end_blocks();
    // arr_f = 768 floats would be heavy here; use 4 values incl NaN bits
    b.block_count(4);
    b.f32bits(0x7fc0_0001); // NaN with payload
    b.f32bits(0x0000_0000); // +0
    b.f32bits(0x8000_0000); // -0
    b.f32bits(0x3f80_0000); // 1.0
    b.end_blocks();
    // map_s = {"a":"1","b":"two"}
    b.block_count(2);
    b.string("a");
    b.string("1");
    b.string("b");
    b.string("two");
    b.end_blocks();
    // union_f = branch 1 (string) "union-value"
    b.union_idx(1);
    b.string("union-value");
    // nested Inner { x = 42, y = "inner" }
    b.z64(42);
    b.string("inner");
    b.into_vec()
}

fn rich_file(codec: &'static str) -> Vec<u8> {
    let rec = encode_rich_record();
    let mut c = ContainerBuilder::new(RICH_SCHEMA.as_bytes().to_vec(), codec);
    if codec == "null" {
        c.null_block(1, rec);
    } else {
        c.deflate_block(1, &rec, 6);
    }
    c.build()
}

fn field<'a>(rec: &'a Value, name: &str) -> &'a Value {
    match rec {
        Value::Record(fs) => fs.iter().find(|(n, _)| n == name).map(|(_, v)| v).unwrap(),
        _ => panic!("expected record"),
    }
}

#[test]
fn rich_all_types_null_and_deflate_match() {
    for codec in ["null", "deflate"] {
        let data = rich_file(codec);
        let out = whole(&data);
        assert!(out.error.is_none(), "codec {codec}: {:?}", out.error);
        assert_eq!(out.records.len(), 1);
        let r = &out.records[0];
        assert!(matches!(field(r, "null_f"), Value::Null));
        assert_eq!(field(r, "bool_f"), &Value::Boolean(true));
        assert_eq!(field(r, "int_f"), &Value::Int(-12345));
        assert_eq!(field(r, "long_f"), &Value::Long(-9_000_000_000_000));
        assert_eq!(field(r, "float_f"), &Value::FloatBits(0x40490fdb));
        assert_eq!(field(r, "double_f"), &Value::DoubleBits(0x3ff921fb54442d18));
        assert_eq!(field(r, "bytes_f"), &Value::Bytes(vec![0, 1, 0xfe, 0xff]));
        assert_eq!(field(r, "string_f"), &Value::String("héllo wörld 🐧".to_string()));
        assert_eq!(
            field(r, "enum_f"),
            &Value::Enum { index: 2, symbol: "BLUE".to_string() }
        );
        assert_eq!(field(r, "fixed_f"), &Value::Fixed(vec![0xde, 0xad, 0xbe, 0xef]));
        assert_eq!(
            field(r, "arr_i"),
            &Value::Ints(vec![1, -2, 3])
        );
        match field(r, "arr_f") {
            Value::Floats(bits) => {
                assert_eq!(bits, &vec![0x7fc0_0001u32, 0, 0x8000_0000, 0x3f80_0000]);
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(
            field(r, "map_s"),
            &Value::Map(vec![
                ("a".to_string(), Value::String("1".to_string())),
                ("b".to_string(), Value::String("two".to_string())),
            ])
        );
        match field(r, "union_f") {
            Value::Union { branch, branch_name, value } => {
                assert_eq!(*branch, 1);
                assert_eq!(branch_name, "string");
                assert_eq!(value.as_ref(), &Value::String("union-value".to_string()));
            }
            other => panic!("{other:?}"),
        }
        match field(r, "nested") {
            Value::Record(fs) => {
                assert_eq!(&fs[0], &("x".to_string(), Value::Long(42)));
                assert_eq!(&fs[1], &("y".to_string(), Value::String("inner".to_string())));
            }
            other => panic!("{other:?}"),
        }
        // Every fragmentation schedule must reproduce the same result/error.
        assert_fragmentation_matches(&data, &format!("rich-{codec}"));
    }
}

#[test]
fn recursive_self_reference_linked_list() {
    let schema = br#"{
      "type":"record","name":"Node","namespace":"tree",
      "fields":[
        {"name":"value","type":"long"},
        {"name":"next","type":["null","tree.Node"]}
      ]
    }"#;
    // Build a chain of 70 nodes (>= the required 60 nesting depth):
    // node0 -> node1 -> ... -> node70 -> null, encoded as one nested stream.
    fn encode_node(b: &mut B, value: i64, remaining: usize) {
        b.z64(value);
        if remaining == 0 {
            b.union_idx(0); // null branch
        } else {
            b.union_idx(1); // tree.Node branch
            encode_node(b, value + 1, remaining - 1);
        }
    }
    let mut chain = B::new();
    encode_node(&mut chain, 0, 70);

    let mut c = ContainerBuilder::new(schema.to_vec(), "null");
    c.null_block(1, chain.into_vec());
    let data = c.build();
    let out = whole(&data);
    assert!(out.error.is_none(), "{:?}", out.error);
    // Walk the decoded chain: 71 nodes with values 0..=70.
    let mut cur = &out.records[0];
    for i in 0..=70 {
        let (v, next) = match cur {
            Value::Record(fs) => {
                let v = match &fs[0].1 {
                    Value::Long(x) => *x,
                    _ => panic!(),
                };
                (v, &fs[1].1)
            }
            _ => panic!(),
        };
        assert_eq!(v, i as i64);
        cur = match next {
            Value::Union { value, .. } => value.as_ref(),
            _ => panic!(),
        };
        if i == 70 {
            assert!(matches!(cur, Value::Null));
        }
    }
    assert_fragmentation_matches(&data, "recursive-70");
}

#[test]
fn header_only_zero_blocks() {
    let c = ContainerBuilder::new(r#""string""#.as_bytes().to_vec(), "null");
    let data = c.build();
    assert!(!data.is_empty());
    let out = whole(&data);
    assert!(out.error.is_none(), "{:?}", out.error);
    assert!(out.records.is_empty());
    // Fragmented one byte at a time must also succeed with zero records.
    let chunks = split_one(&data);
    let got = drive(&data, &chunks, Limits::default());
    assert!(got.error.is_none(), "{:?}", got.error);
    assert!(got.records.is_empty());
}

#[test]
fn zero_record_empty_block() {
    let schema = r#"{"type":"record","name":"E","fields":[{"name":"a","type":"long"}]}"#;
    let mut c = ContainerBuilder::new(schema.as_bytes().to_vec(), "null");
    c.raw_block(0, Vec::new()); // count=0, size=0, sync
    let data = c.build();
    let out = whole(&data);
    assert!(out.error.is_none(), "{:?}", out.error);
    assert!(out.records.is_empty());
    assert_fragmentation_matches(&data, "empty-block");
}

#[test]
fn record_with_zero_fields() {
    let schema = r#"{"type":"record","name":"Empty","fields":[]}"#;
    let mut c = ContainerBuilder::new(schema.as_bytes().to_vec(), "null");
    // 100 empty records -> each encodes zero bytes.
    c.null_block(100, Vec::new());
    let data = c.build();
    let out = whole(&data);
    assert!(out.error.is_none(), "{:?}", out.error);
    assert_eq!(out.records.len(), 100);
    for r in &out.records {
        assert!(matches!(r, Value::Record(fs) if fs.is_empty()));
    }
    assert_fragmentation_matches(&data, "empty-record");
}

#[test]
fn union_value_exactly_null() {
    let schema = r#"["null","long","string"]"#;
    let mut c = ContainerBuilder::new(schema.as_bytes().to_vec(), "null");
    let mut payload = B::new();
    for _ in 0..50 {
        payload.union_idx(0); // null
    }
    c.null_block(50, payload.into_vec());
    let data = c.build();
    let out = whole(&data);
    assert!(out.error.is_none(), "{:?}", out.error);
    assert_eq!(out.records.len(), 50);
    for r in &out.records {
        match r {
            Value::Union { branch, value, .. } => {
                assert_eq!(*branch, 0);
                assert!(matches!(value.as_ref(), Value::Null));
            }
            _ => panic!(),
        }
    }
    assert_fragmentation_matches(&data, "union-null");
}

#[test]
fn sixty_level_nested_records() {
    // 60 inline nested record levels L0..L59, innermost field is long.
    let mut schema = r#""long""#.to_string();
    for i in (0..60).rev() {
        schema = format!(
            r#"{{"type":"record","name":"L{i}","fields":[{{"name":"n","type":{schema}}}]}}"#
        );
    }
    let mut b = B::new();
    b.z64(123); // deepest long
    let mut c = ContainerBuilder::new(schema.as_bytes().to_vec(), "null");
    c.null_block(1, b.into_vec());
    let data = c.build();
    let out = whole(&data);
    assert!(out.error.is_none(), "schema/parse error: {:?}", out.error);
    // Walk 60 record wrappers to the long.
    let mut cur = &out.records[0];
    for _ in 0..60 {
        cur = match cur {
            Value::Record(fs) => &fs[0].1,
            _ => panic!("expected nested record"),
        };
    }
    assert_eq!(cur, &Value::Long(123));
}

#[test]
fn single_eight_mib_record() {
    let schema = r#"{"type":"record","name":"Big","fields":[{"name":"data","type":"bytes"}]}"#;
    let big = vec![0xABu8; 8 * 1024 * 1024];
    let mut rec = B::new();
    rec.raw(&big);
    let mut c = ContainerBuilder::new(schema.as_bytes().to_vec(), "null");
    c.null_block(1, rec.into_vec());
    let data = c.build();
    let out = whole(&data);
    assert!(out.error.is_none(), "{:?}", out.error);
    assert_eq!(out.records.len(), 1);
    match field(&out.records[0], "data") {
        Value::Bytes(b) => {
            assert_eq!(b.len(), 8 * 1024 * 1024);
            assert!(b.iter().all(|&x| x == 0xAB));
        }
        other => panic!("{other:?}"),
    }
    // One-byte fragmentation of the whole file must still work.
    let got = drive(&data, &split_one(&data), Limits::default());
    assert!(got.error.is_none(), "1-byte drive: {:?}", got.error);
    assert_eq!(got.records, out.records);
}

#[test]
fn negative_block_counts_for_arrays_and_maps() {
    let schema = r#"{
      "type":"record","name":"Neg","fields":[
        {"name":"a","type":{"type":"array","items":"long"}},
        {"name":"m","type":{"type":"map","values":"int"}}
      ]}"#;
    let mut b = B::new();
    // Array encoded as a single NEGATIVE block of 3 items with block size.
    let mut items = B::new();
    items.z64(10);
    items.z64(20);
    items.z64(30);
    let items_bytes = items.into_vec();
    b.neg_block_count(3, items_bytes.len() as u64);
    b.bytes(&items_bytes);
    b.end_blocks(); // array terminator
    // Map with a negative block of 2 pairs.
    let mut pairs = B::new();
    pairs.string("x");
    pairs.z32(1);
    pairs.string("y");
    pairs.z32(2);
    let pairs_bytes = pairs.into_vec();
    b.neg_block_count(2, pairs_bytes.len() as u64);
    b.bytes(&pairs_bytes);
    b.end_blocks(); // map terminator

    let mut c = ContainerBuilder::new(schema.as_bytes().to_vec(), "null");
    c.null_block(1, b.into_vec());
    let data = c.build();
    let out = whole(&data);
    assert!(out.error.is_none(), "{:?}", out.error);
    match field(&out.records[0], "a") {
        Value::Longs(a) => assert_eq!(a, &vec![10, 20, 30]),
        _ => panic!(),
    }
    match field(&out.records[0], "m") {
        Value::Map(m) => assert_eq!(
            m,
            &vec![
                ("x".to_string(), Value::Int(1)),
                ("y".to_string(), Value::Int(2))
            ]
        ),
        _ => panic!(),
    }
    assert_fragmentation_matches(&data, "negative-counts");
}

#[test]
fn header_metadata_map_negative_form_accepted() {
    let mut c = ContainerBuilder::new(r#""int""#.as_bytes().to_vec(), "null");
    c.header_map_negative = true;
    let mut rec = B::new();
    rec.z32(7);
    c.null_block(1, rec.into_vec());
    let data = c.build();
    let out = whole(&data);
    assert!(out.error.is_none(), "{:?}", out.error);
    assert_eq!(out.records[0], Value::Int(7));
}

#[test]
fn unsupported_codec_reported() {
    let mut c = ContainerBuilder::new(r#""int""#.as_bytes().to_vec(), "snappy");
    let mut rec = B::new();
    rec.z32(1);
    c.raw_block(1, rec.into_vec()); // payload irrelevant
    let data = c.build();
    let out = whole(&data);
    let e = out.error.expect("expected unsupported codec error");
    assert_eq!(e.kind, avro_stream::ErrorKind::UnsupportedCodec);
    assert!(e.message.contains("snappy"), "msg={}", e.message);
    assert_eq!(e.block, None);
}
