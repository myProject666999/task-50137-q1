#!/usr/bin/env python3 -I
"""Generate the Avro verification corpus for task-50137-q1.

Outputs a directory of .avro files plus manifest.json describing, for every
file: the codec, record count, and for corruption files the expected error
kind / block / offset / records_emitted (computed against the independent
Python oracle's block-content coordinates).

Usage: python3 -I tools/make_corpus.py [OUT_DIR]
"""

import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "pyref"))
import avro_codec as ac  # noqa: E402

OUT = sys.argv[1] if len(sys.argv) > 1 else "/tmp/avro-corpus"
os.makedirs(OUT, exist_ok=True)

manifest = {"files": {}}


def emit(name, schema, records, codec="null", **kw):
    path = os.path.join(OUT, name + ".avro")
    info = ac.write_container(path, schema, records, codec=codec, **kw)
    # Verify with the independent oracle when no corruption truncates.
    try:
        got = ac.read_container(open(path, "rb").read())
        oracle_ok = True
        oracle_records = len(got["records"])
    except Exception as e:  # noqa: BLE001
        oracle_ok = False
        oracle_records = None
        info["oracle_error"] = repr(e)
    info["oracle_ok"] = oracle_ok
    info["oracle_records"] = oracle_records
    manifest["files"][name] = {k: v for k, v in info.items() if k != "path"}
    print(f"{name:32s} codec={codec:7s} records={len(records):6d} oracle_ok={oracle_ok}")
    return info


# ---------------------------------------------------------------- rich schema
RICH_SCHEMA = {
    "type": "record", "name": "Rich", "namespace": "t",
    "fields": [
        {"name": "null_f", "type": "null"},
        {"name": "bool_f", "type": "boolean"},
        {"name": "int_f", "type": "int"},
        {"name": "long_f", "type": "long"},
        {"name": "float_f", "type": "float"},
        {"name": "double_f", "type": "double"},
        {"name": "bytes_f", "type": "bytes"},
        {"name": "string_f", "type": "string"},
        {"name": "enum_f", "type": {"type": "enum", "name": "Color",
                                    "symbols": ["RED", "GREEN", "BLUE"]}},
        {"name": "fixed_f", "type": {"type": "fixed", "name": "Hash", "size": 4}},
        {"name": "arr_i", "type": {"type": "array", "items": "int"}},
        {"name": "arr_f", "type": {"type": "array", "items": "float"}},
        {"name": "map_s", "type": {"type": "map", "values": "string"}},
        {"name": "union_f", "type": ["null", "string", "t.Color"]},
        {"name": "nested", "type": {"type": "record", "name": "Inner",
                                    "fields": [{"name": "x", "type": "long"},
                                               {"name": "y", "type": "string"}]}},
    ],
}


def rich_record(i: int = 0) -> dict:
    return {
        "null_f": None,
        "bool_f": (i & 1) == 0,
        "int_f": -12345 + i,
        "long_f": -9_000_000_000_000 + i,
        "float_f": 0x7FC00001 if i == 0 else (0x3F800000 + i),
        "double_f": 0x7FF8000000000001 if i == 0 else 0x400921FB54442D18 + i,
        "bytes_f": bytes([0x00, 0x01, 0xFE, 0xFF, i & 0xFF]),
        "string_f": f"héllo wörld 🐧 {i}",
        "enum_f": ["RED", "GREEN", "BLUE"][i % 3],
        "fixed_f": bytes([0xDE, 0xAD, 0xBE, 0xEF]),
        "arr_i": [1, -2, 3, i, -i],
        "arr_f": [0x7FC00001, 0x00000000, 0x80000000, 0x3F800000],
        "map_s": {"a": "1", "b": "two", "k%d" % i: "v%d" % i},
        "union_f": {"__union__": [1, f"union-value-{i}"]},
        "nested": {"x": 42 + i, "y": f"inner-{i}"},
    }


for codec in ("null", "deflate"):
    emit(f"rich-{codec}", RICH_SCHEMA, [rich_record(i) for i in range(200)], codec=codec,
         block_size_records=50)

# ------------------------------------------------------------- the 31204 story
STORY_SCHEMA = {
    "type": "record", "name": "Sample", "namespace": "ds",
    "fields": [
        {"name": "id", "type": "long"},
        {"name": "name", "type": "string"},
        {"name": "score", "type": "double"},
        {"name": "tag", "type": {"type": "enum", "name": "Tag",
                                 "symbols": ["x", "y", "z"]}},
    ],
}


def story_record(i: int) -> dict:
    return {
        "id": 1_000_000 + i,
        "name": f"sample-{i:06d}",
        "score": 3.14159 + (i % 1000) / 1000.0,
        "tag": ["x", "y", "z"][i % 3],
    }


N_STORY = 31204 + 50
for codec in ("null", "deflate"):
    emit(f"story31204-{codec}", STORY_SCHEMA,
         [story_record(i) for i in range(N_STORY)], codec=codec,
         block_size_records=4096)

# ------------------------------------------------------------------- edge files
emit("header-only", "string", [], codec="null")

empty_block_schema = {"type": "record", "name": "E",
                     "fields": [{"name": "a", "type": "long"}]}
emit("empty-block", empty_block_schema, [], codec="null")

zero_field_schema = {"type": "record", "name": "Empty", "fields": []}
emit("zero-field-record", zero_field_schema, [{} for _ in range(100)], codec="null")

union_null_schema = ["null", "long", "string"]
emit("union-null", union_null_schema,
     [{"__union__": [0, None]} for _ in range(50)], codec="null")

# Recursive linked list, 70 deep.
NODE_SCHEMA = {
    "type": "record", "name": "Node", "namespace": "tree",
    "fields": [{"name": "value", "type": "long"},
               {"name": "next", "type": ["null", "tree.Node"]}],
}
chain = []
node = None
# Build one nested value; the writer handles recursion via the schema.
def make_chain(depth: int):
    if depth == 0:
        return {"value": 70, "next": {"__union__": [0, None]}}
    return {"value": 70 - depth,
            "next": {"__union__": [1, make_chain(depth - 1)]}}
emit("recursive-70", NODE_SCHEMA, [make_chain(70)], codec="null")
emit("recursive-70-deflate", NODE_SCHEMA, [make_chain(70)], codec="deflate")

# 60 inline nested records.
nested_schema = "long"
for i in range(59, -1, -1):
    nested_schema = {"type": "record", "name": f"L{i}",
                     "fields": [{"name": "n", "type": nested_schema}]}
nested_value = 123
for _ in range(60):
    nested_value = {"n": nested_value}
emit("nested-60", nested_schema, [nested_value], codec="null")

# 8 MiB single bytes record.
big_schema = {"type": "record", "name": "Big",
              "fields": [{"name": "data", "type": "bytes"}]}
emit("big-8mb", big_schema, [{"data": b"\xAB" * (8 * 1024 * 1024)}], codec="null")

# Negative-count arrays/maps are produced by the Rust tests; add a Python one
# with explicit blocked encoding via a custom raw file below.

# NaN bit patterns.
nan_schema = {"type": "record", "name": "NaNRec",
              "fields": [{"name": "f", "type": "float"}, {"name": "d", "type": "double"}]}
emit("nan-bits", nan_schema,
     [{"f": 0x7FC01234, "d": 0x7FF8000000000001},
      {"f": 0xFFC00000, "d": 0xFFF8000000000000}], codec="null")
emit("nan-bits-deflate", nan_schema,
     [{"f": 0x7FC01234, "d": 0x7FF8000000000001}], codec="deflate")

# 768-dim float vectors, many records (performance corpus).
VEC_SCHEMA = {"type": "record", "name": "V",
              "fields": [{"name": "vec", "type": {"type": "array", "items": "float"}}]}
vec_records = [{"vec": [(0x3F800000 + (i * 768 + j)) & 0xFFFFFFFF for j in range(768)]}
               for i in range(2000)]
emit("vectors-768", VEC_SCHEMA, vec_records, codec="null", block_size_records=512)

# High-ratio deflate block: ~64 MiB decompressed from tens of KiB.  The
# per-record cap is 8 MiB and the block cap is 64 MiB of *encoded block
# payload* (including the length prefixes), so use eight 8 388 600-byte
# records: 8*8388600 + 8*4 prefix bytes = 67 108 832 <= 67 108 864.
hi_schema = {"type": "record", "name": "Zero",
             "fields": [{"name": "data", "type": "bytes"}]}
hi_record = b"\x00" * (8 * 1024 * 1024 - 8)
emit("high-ratio-64m", hi_schema, [{"data": hi_record} for _ in range(8)],
     codec="deflate", block_size_records=8)

# ---------------------------------------------------------------- corruption
# Corruption files are built with raw byte surgery so expected offsets are exact.
def write_raw(name, data: bytes, expected: dict):
    path = os.path.join(OUT, name + ".avro")
    with open(path, "wb") as f:
        f.write(data)
    manifest["files"][name] = expected
    print(f"{name:32s} CORRUPT expected={expected.get('kind')} block={expected.get('block')} offset={expected.get('offset')}")


def base_container(schema=STORY_SCHEMA, codec="null", n=100, seed=1):
    recs = [story_record(seed * 100000 + i) for i in range(n)]
    info = ac.write_container(os.path.join(OUT, "_tmp_base.avro"), schema, recs, codec=codec)
    return open(os.path.join(OUT, "_tmp_base.avro"), "rb").read(), info


# 1) Overlong int varint inside a record (null codec, block 0).
# Build a tiny file with schema {record{ a: int }} and a record whose int is
# encoded as a 6-byte varint (five continuation bytes + terminal).
def corrupt_varint_file(name, width="int"):
    schema = {"type": "record", "name": "V", "fields": [{"name": "a", "type": width}]}
    sync = ac.make_sync(0x11)
    if width == "int":
        # 6-byte varint: five continuation bytes then terminal; the 5th
        # allowed byte (index 4) still has continuation -> condemn at 4.
        bad = bytes([0x80, 0x80, 0x80, 0x80, 0x80, 0x00])
        bad_at = 4
    else:
        # 11-byte varint for a 64-bit long; the 10th allowed byte (index 9)
        # still has continuation -> condemn at 9.
        bad = bytes([0x80] * 10 + [0x00])
        bad_at = 9
    payload = bad
    out = bytearray(ac.MAGIC)
    meta = ac.BinWriter()
    meta.z(3)
    meta.string("avro.schema"); meta.raw(json.dumps(schema, separators=(",", ":")).encode())
    meta.string("avro.codec"); meta.raw(b"null")
    meta.string("avro.sync"); meta.raw(sync)
    meta.end_blocks()
    out += meta.getvalue()
    bh = ac.BinWriter(); bh.z(1); bh.z(len(payload)); out += bh.getvalue()
    out += payload
    out += sync
    # Block header is 2 bytes (count=1, size=<payload>, each one varint byte
    # since payload < 128); condemning byte is at payload offset `bad_at`.
    write_raw(name, bytes(out), {
        "kind": "varint_too_long", "block": 0, "offset": bad_at,
        "wire_offset": 2 + bad_at,
        "records_emitted": 0,
    })


corrupt_varint_file("bad-varint-int", width="int")
corrupt_varint_file("bad-varint-long", width="long")

# 2) Invalid UTF-8 in a string at a known offset.
def corrupt_utf8():
    schema = {"type": "record", "name": "S", "fields": [{"name": "s", "type": "string"}]}
    sync = ac.make_sync(0x22)
    # string length 3 then bytes 41 ff 42 : invalid byte at payload offset 1
    payload = ac.zigzag_encode(3) + b"A\xffB"
    out = bytearray(ac.MAGIC)
    meta = ac.BinWriter(); meta.z(3)
    meta.string("avro.schema"); meta.raw(json.dumps(schema, separators=(",", ":")).encode())
    meta.string("avro.codec"); meta.raw(b"null")
    meta.string("avro.sync"); meta.raw(sync); meta.end_blocks()
    out += meta.getvalue()
    bh = ac.BinWriter(); bh.z(1); bh.z(len(payload)); out += bh.getvalue()
    payload_data_start = len(out)
    out += payload
    out += sync
    # data offset of bad byte = length-prefix bytes (1) + 1 = 2
    write_raw("bad-utf8", bytes(out), {
        "kind": "invalid_utf8", "block": 0, "offset": 2,
        "records_emitted": 0,
    })


corrupt_utf8()

# 3) Enum index out of range.
def corrupt_enum():
    schema = {"type": "record", "name": "E",
              "fields": [{"name": "e", "type": {"type": "enum", "name": "C",
                                                "symbols": ["A", "B", "C"]}}]}
    sync = ac.make_sync(0x33)
    payload = ac.zigzag_encode(99)  # index 99, one byte? zigzag(99)=198 -> 2 bytes
    out = bytearray(ac.MAGIC)
    meta = ac.BinWriter(); meta.z(3)
    meta.string("avro.schema"); meta.raw(json.dumps(schema, separators=(",", ":")).encode())
    meta.string("avro.codec"); meta.raw(b"null")
    meta.string("avro.sync"); meta.raw(sync); meta.end_blocks()
    out += meta.getvalue()
    bh = ac.BinWriter(); bh.z(1); bh.z(len(payload)); out += bh.getvalue()
    out += payload; out += sync
    # enum varint starts at data offset 0.
    write_raw("bad-enum", bytes(out), {
        "kind": "enum_index_out_of_range", "block": 0, "offset": 0,
        "records_emitted": 0,
    })


corrupt_enum()

# 4) Union branch out of range.
def corrupt_union():
    schema = {"type": "record", "name": "U",
              "fields": [{"name": "u", "type": ["null", "string"]}]}
    sync = ac.make_sync(0x44)
    payload = ac.zigzag_encode(7) + ac.zigzag_encode(1) + b"x"
    out = bytearray(ac.MAGIC)
    meta = ac.BinWriter(); meta.z(3)
    meta.string("avro.schema"); meta.raw(json.dumps(schema, separators=(",", ":")).encode())
    meta.string("avro.codec"); meta.raw(b"null")
    meta.string("avro.sync"); meta.raw(sync); meta.end_blocks()
    out += meta.getvalue()
    bh = ac.BinWriter(); bh.z(1); bh.z(len(payload)); out += bh.getvalue()
    out += payload; out += sync
    write_raw("bad-union", bytes(out), {
        "kind": "union_branch_out_of_range", "block": 0, "offset": 0,
        "records_emitted": 0,
    })


corrupt_union()

# 5) Sync mismatch in block 1 after one good block (checks records_emitted).
def corrupt_sync_block1():
    schema = STORY_SCHEMA
    data, info = base_container(schema, "null", n=100)
    # info only covers one block via write_container with block_size_records
    # default 100000 -> one block; rebuild two blocks manually.
    recs0 = [story_record(i) for i in range(10)]
    recs1 = [story_record(1000 + i) for i in range(10)]
    sync = ac.make_sync(0x55)
    schema_bytes = json.dumps(schema, separators=(",", ":")).encode()
    out = bytearray(ac.MAGIC)
    meta = ac.BinWriter(); meta.z(3)
    meta.string("avro.schema"); meta.raw(schema_bytes)
    meta.string("avro.codec"); meta.raw(b"null")
    meta.string("avro.sync"); meta.raw(sync); meta.end_blocks()
    out += meta.getvalue()
    # block 0 good
    p0 = ac.BinWriter()
    names = ac.build_name_index(schema)
    for r in recs0:
        ac.encode_value(p0, schema, r, names)
    p0b = p0.getvalue()
    bh = ac.BinWriter(); bh.z(10); bh.z(len(p0b)); out += bh.getvalue(); out += p0b; out += sync
    # block 1 with bad sync
    p1 = ac.BinWriter()
    for r in recs1:
        ac.encode_value(p1, schema, r, names)
    p1b = p1.getvalue()
    block1_start = len(out)
    bh = ac.BinWriter(); bh.z(10); bh.z(len(p1b)); out += bh.getvalue(); out += p1b
    bad_sync = bytes([sync[0] ^ 0xFF]) + sync[1:]
    sync_wire_off_abs = len(out)
    out += bad_sync
    # Rust reports the offset within the on-wire block (count varint = 0),
    # and the first differing sync byte is k=0.
    block_relative_sync_off = sync_wire_off_abs - block1_start
    write_raw("bad-sync-block1", bytes(out), {
        "kind": "sync_mismatch", "block": 1,
        "offset": len(p1b),  # decoded stream end of block 1 (all 10 records emitted)
        "records_emitted": 10,
        "wire_offset": block_relative_sync_off,
    })


corrupt_sync_block1()

# 6) Count mismatch: header declares 5 but payload has 3 records.
def corrupt_count():
    schema = {"type": "record", "name": "N",
              "fields": [{"name": "id", "type": "long"}]}
    sync = ac.make_sync(0x66)
    names = ac.build_name_index(schema)
    payload = ac.BinWriter()
    for i in range(3):
        ac.encode_value(payload, schema, {"id": i}, names)
    pb = payload.getvalue()
    out = bytearray(ac.MAGIC)
    meta = ac.BinWriter(); meta.z(3)
    meta.string("avro.schema"); meta.raw(json.dumps(schema, separators=(",", ":")).encode())
    meta.string("avro.codec"); meta.raw(b"null")
    meta.string("avro.sync"); meta.raw(sync); meta.end_blocks()
    out += meta.getvalue()
    bh = ac.BinWriter(); bh.z(5); bh.z(len(pb)); out += bh.getvalue()  # declared 5
    out += pb; out += sync
    write_raw("bad-count", bytes(out), {
        "kind": "count_mismatch", "block": 0, "offset": len(pb),
        "declared": 5, "actual": 3, "records_emitted": 3,
    })


corrupt_count()

# 7) Unsupported codec.
def unsupported_codec():
    schema = '"int"'
    sync = ac.make_sync(0x77)
    out = bytearray(ac.MAGIC)
    meta = ac.BinWriter(); meta.z(3)
    meta.string("avro.schema"); meta.raw(schema.encode())
    meta.string("avro.codec"); meta.raw(b"snappy")
    meta.string("avro.sync"); meta.raw(sync); meta.end_blocks()
    out += meta.getvalue()
    bh = ac.BinWriter(); bh.z(1); bh.z(4); out += bh.getvalue()
    out += b"\x02\x00\x00\x00"
    out += sync
    write_raw("unsupported-codec", bytes(out), {
        "kind": "unsupported_codec", "block": None, "offset": 0,
    })


unsupported_codec()

# 8) Truncated mid sync (transport file cut at a sync boundary point).
data, _ = base_container(STORY_SCHEMA, "null", n=100)
# Cut 3 bytes before EOF (sync is last 16 bytes): leaves 13 sync bytes.
write_raw("truncated-sync", data[:-3], {
    "kind": "truncated_input", "block": 0,
})
# Cut in the middle of block payload.
write_raw("truncated-payload", data[: len(data) - 100], {
    "kind": "truncated_input", "block": 0,
})

with open(os.path.join(OUT, "manifest.json"), "w", encoding="utf-8") as f:
    json.dump(manifest, f, ensure_ascii=False, indent=2)
print(f"\nwrote {len(manifest['files'])} files + manifest to {OUT}")
