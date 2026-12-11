#!/usr/bin/env python3 -I
"""Independent, from-scratch Apache Avro 1.11 object-container codec.

This module is the verification oracle for the Rust implementation:

* ``Writer`` builds container files (null + raw RFC1951 deflate) with arbitrary
  schemas and a small dynamic value encoder.
* ``read_container`` is a naive whole-file reader that decompresses each block
  and decodes records with a schema-driven binary decoder.  It is deliberately
  simple and independent of the Rust code.

It runs under ``python3 -I`` (no site-packages, no local imports beyond stdlib).
"""

from __future__ import annotations

import json
import struct
import zlib
from dataclasses import dataclass, field
from typing import Any

MAGIC = b"Obj\x01"


# ---------------------------------------------------------------------------
# Varint / binary primitives
# ---------------------------------------------------------------------------

def uleb_encode(u: int) -> bytes:
    if u < 0:
        raise ValueError("uleb needs unsigned")
    out = bytearray()
    while True:
        b = u & 0x7F
        u >>= 7
        if u:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def zigzag_encode(v: int) -> bytes:
    return uleb_encode(((v << 1) ^ (v >> 63)) & 0xFFFFFFFFFFFFFFFF)


def uleb_decode(buf: bytes, pos: int, max_bytes: int = 10) -> tuple[int, int]:
    result = 0
    for i in range(max_bytes):
        if pos >= len(buf):
            raise EOFError("truncated varint")
        b = buf[pos]
        pos += 1
        result |= (b & 0x7F) << (7 * i)
        if not (b & 0x80):
            return result, pos
    raise ValueError("varint too long")


def zigzag_decode(buf: bytes, pos: int, width: int = 64) -> tuple[int, int]:
    u, np = uleb_decode(buf, pos, 5 if width == 32 else 10)
    if width == 32:
        u &= 0xFFFFFFFF
    return (u >> 1) ^ -(u & 1), np


# ---------------------------------------------------------------------------
# Dynamic value writer (schema-aware enough for the corpus)
# ---------------------------------------------------------------------------

class BinWriter:
    def __init__(self) -> None:
        self.b = bytearray()

    def u8(self, v: int) -> None:
        self.b.append(v & 0xFF)

    def z(self, v: int, width: int = 64) -> None:
        self.b += zigzag_encode(v)

    def f32(self, bits: int) -> None:
        self.b += struct.pack("<I", bits & 0xFFFFFFFF)

    def f64(self, bits: int) -> None:
        self.b += struct.pack("<Q", bits & 0xFFFFFFFFFFFFFFFF)

    def raw(self, data: bytes) -> None:
        self.z(len(data))
        self.b += data

    def string(self, s: str) -> None:
        self.raw(s.encode("utf-8"))

    def bytes_value(self, data: bytes) -> None:
        self.raw(data)

    def fixed(self, data: bytes) -> None:
        self.b += data

    def bool(self, v: bool) -> None:
        self.u8(1 if v else 0)

    def enum(self, idx: int) -> None:
        self.z(idx, 32)

    def union(self, idx: int) -> None:
        self.z(idx, 32)

    def array_block(self, count: int, block_size: int | None = None) -> None:
        if count < 0:
            self.z(count)
            self.z(block_size if block_size is not None else 0)
        else:
            self.z(count)

    def end_blocks(self) -> None:
        self.z(0)

    def getvalue(self) -> bytes:
        return bytes(self.b)


def encode_value(w: BinWriter, schema: Any, value: Any, names: dict[str, Any],
                 enclosing: str | None = None) -> None:
    """Encode a Python value against a resolved-ish schema JSON node."""
    if isinstance(schema, str):
        if schema in PRIMITIVES:
            return _encode_primitive(w, schema, value)
        node = names[resolve_name(schema, enclosing)]
        return encode_value(w, node, value, names, node.get("_ns"))
    if isinstance(schema, list):
        idx, branch = value["__union__"]
        w.union(idx)
        return encode_value(w, schema[idx], branch, names, enclosing)
    t = schema["type"]
    if t in PRIMITIVES:
        return _encode_primitive(w, t, value)
    if t == "record":
        for f in schema["fields"]:
            encode_value(w, f["type"], value[f["name"]], names, schema.get("_ns"))
    elif t == "enum":
        w.enum(schema["symbols"].index(value))
    elif t == "fixed":
        w.fixed(value)
    elif t == "array":
        arr = value
        # Positive single block + terminator.
        w.array_block(len(arr))
        for item in arr:
            encode_value(w, schema["items"], item, names, enclosing)
        w.end_blocks()
    elif t == "map":
        items = list(value.items())
        w.array_block(len(items))
        for k, v in items:
            w.string(k)
            encode_value(w, schema["values"], v, names, enclosing)
        w.end_blocks()
    else:
        raise ValueError(f"unsupported schema type {t}")


PRIMITIVES = {"null", "boolean", "int", "long", "float", "double", "bytes", "string"}


def _encode_primitive(w: BinWriter, t: str, v: Any) -> None:
    if t == "null":
        assert v is None
    elif t == "boolean":
        w.bool(v)
    elif t == "int":
        w.z(int(v), 32)
    elif t == "long":
        w.z(int(v), 64)
    elif t == "float":
        w.f32(v if isinstance(v, int) else struct.unpack("<I", struct.pack("<f", float(v)))[0])
    elif t == "double":
        w.f64(v if isinstance(v, int) else struct.unpack("<Q", struct.pack("<d", float(v)))[0])
    elif t in ("bytes",):
        w.bytes_value(v)
    elif t == "string":
        w.string(v)
    else:
        raise ValueError(t)


def resolve_name(name: str, enclosing: str | None) -> str:
    if "." in name:
        return name
    if enclosing:
        return f"{enclosing}.{name}"
    return name


def build_name_index(schema_json: Any) -> dict[str, Any]:
    """Index every named definition by fullname, annotating `_ns`."""
    names: dict[str, Any] = {}

    def walk(node: Any, enclosing: str | None) -> None:
        if isinstance(node, str):
            return
        if isinstance(node, list):
            for b in node:
                walk(b, enclosing)
            return
        if not isinstance(node, dict):
            return
        t = node.get("type")
        if t in ("record", "enum", "fixed") and "name" in node:
            name = node["name"]
            if "." in name:
                fqn = name
                ns = name.rsplit(".", 1)[0] if "." in name else None
            else:
                ns = node.get("namespace", enclosing)
                fqn = f"{ns}.{name}" if ns else name
            node["_ns"] = ns
            names[fqn] = node
        if t == "record":
            for f in node.get("fields", []):
                walk(f["type"], node.get("_ns"))
        elif t == "array":
            walk(node.get("items"), node.get("_ns"))
        elif t == "map":
            walk(node.get("values"), node.get("_ns"))
        elif isinstance(node, dict) and t is None:
            pass

    walk(schema_json, None)
    return names


# ---------------------------------------------------------------------------
# Container writer
# ---------------------------------------------------------------------------

def make_sync(seed: int = 0x51) -> bytes:
    x = seed
    out = bytearray()
    for _ in range(16):
        x = (x * 6364136223846793005 + 1442695040888963407) & 0xFFFFFFFFFFFFFFFF
        out.append((x >> 33) & 0xFF)
    return bytes(out)


def write_container(path: str, schema: dict | list | str, records: list[Any],
                    codec: str = "null", sync: bytes | None = None,
                    block_size_records: int = 100000,
                    corrupt: dict | None = None) -> dict:
    """Write an Avro container.

    `corrupt` may contain:
      sync_override: bytes        replacement header sync? no -> per-block bad sync
      bad_sync_block: int         flip/override sync of this block index
      declared_count_delta: int   add this to block 0 declared count
      truncate: int               truncate the file to this many bytes
    Returns a manifest with coordinates.
    """
    schema_bytes = json.dumps(schema, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    sync = sync or make_sync()
    names = build_name_index(schema)

    # Encode all records into per-block payloads.
    blocks: list[tuple[int, bytes]] = []
    for i in range(0, len(records), block_size_records):
        chunk = records[i:i + block_size_records]
        pw = BinWriter()
        for rec in chunk:
            encode_value(pw, schema, rec, names)
        payload = pw.getvalue()
        if codec == "null":
            wire = payload
        elif codec == "deflate":
            co = zlib.compressobj(6, zlib.DEFLATED, -15)
            wire = co.compress(payload) + co.flush()
        else:
            raise ValueError(f"unsupported codec {codec}")
        blocks.append((len(chunk), wire))

    out = bytearray(MAGIC)
    # Header metadata map: schema, codec, sync (positive block, terminator).
    meta = BinWriter()
    meta.z(3)
    meta.string("avro.schema")
    meta.raw(schema_bytes)
    meta.string("avro.codec")
    meta.raw(codec.encode())
    meta.string("avro.sync")
    meta.raw(sync)
    meta.end_blocks()
    out += meta.getvalue()

    manifest_blocks = []
    for bi, (count, wire) in enumerate(blocks):
        declared = count
        if corrupt and corrupt.get("declared_count_delta") and bi == 0:
            declared += corrupt["declared_count_delta"]
        block_start = len(out)
        hw = BinWriter()
        hw.z(declared)
        hw.z(len(wire))
        header_len = len(hw.getvalue())
        out += hw.getvalue()
        payload_offset = len(out)
        out += wire
        sync_off = len(out)
        block_sync = sync
        if corrupt and corrupt.get("bad_sync_block") == bi:
            if "bad_sync_bytes" in corrupt:
                block_sync = corrupt["bad_sync_bytes"]
            else:
                block_sync = bytes([sync[0] ^ 0xFF]) + sync[1:]
        out += block_sync
        manifest_blocks.append({
            "block": bi,
            "declared_count": declared,
            "actual_count": count,
            "header_len": header_len,
            "payload_offset_in_file": payload_offset,
            "payload_len": len(wire),
            "sync_offset_in_file": sync_off,
            "sync": sync.hex(),
        })

    data = bytes(out)
    if corrupt and corrupt.get("truncate") is not None:
        data = data[:corrupt["truncate"]]
    with open(path, "wb") as f:
        f.write(data)
    return {"path": path, "schema": schema, "codec": codec, "sync": sync.hex(),
            "blocks": manifest_blocks, "size": len(data)}


# ---------------------------------------------------------------------------
# Naive whole-file reader (oracle)
# ---------------------------------------------------------------------------

class Reader:
    def __init__(self, buf: bytes):
        self.buf = buf
        self.pos = 0

    def read(self, n: int) -> bytes:
        if self.pos + n > len(self.buf):
            raise EOFError(f"need {n} at {self.pos}, have {len(self.buf) - self.pos}")
        d = self.buf[self.pos:self.pos + n]
        self.pos += n
        return d

    def uleb(self, width=64):
        maxb = 5 if width == 32 else 10
        u, self.pos = uleb_decode(self.buf, self.pos, maxb)
        return u

    def z(self, width=64) -> int:
        u = self.uleb(width)
        if width == 32:
            u &= 0xFFFFFFFF
        return (u >> 1) ^ -(u & 1)

    def byte(self) -> int:
        return self.read(1)[0]

    def f32bits(self) -> int:
        return struct.unpack("<I", self.read(4))[0]

    def f64bits(self) -> int:
        return struct.unpack("<Q", self.read(8))[0]

    def length_bytes(self) -> bytes:
        n = self.z(64)
        if n < 0:
            raise ValueError(f"negative length {n}")
        return self.read(n)

    def string(self) -> str:
        raw = self.length_bytes()
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError as e:
            raise ValueError(f"invalid utf8 at block offset ~{self.pos - len(raw) + e.start}")


def read_container(data: bytes) -> dict:
    """Read a container fully; return schema, codec, sync and records."""
    r = Reader(data)
    magic = r.read(4)
    if magic != MAGIC:
        raise ValueError(f"bad magic {magic.hex()}")
    # Header metadata map.
    meta: dict[str, bytes] = {}
    while True:
        count = r.z(64)
        if count == 0:
            break
        n = -count if count < 0 else count
        if count < 0:
            r.z(64)  # block size
        for _ in range(n):
            k = r.string()
            v = r.length_bytes()
            meta[k] = v
    schema = json.loads(meta["avro.schema"].decode("utf-8"))
    codec = meta.get("avro.codec", b"null").decode()
    sync = meta["avro.sync"]
    names = build_name_index(schema)

    records = []
    block_infos = []
    bi = 0
    while r.pos < len(data):
        block_start = r.pos
        count = r.z(64)
        size = r.z(64)
        wire = r.read(size)
        if codec == "null":
            payload = wire
        elif codec == "deflate":
            payload = zlib.decompress(wire, -15)
        else:
            raise ValueError(f"unsupported codec {codec}")
        sync_off = r.pos
        got_sync = r.read(16)
        if got_sync != sync:
            raise ValueError(f"sync mismatch block {bi} at file offset {sync_off}")
        br = Reader(payload)
        recs = []
        for _ in range(count):
            recs.append(read_value(br, schema, names))
        records.extend(recs)
        block_infos.append({"block": bi, "count": count, "payload_len": len(payload),
                            "block_start": block_start, "sync_off": sync_off})
        bi += 1
    return {"schema": schema, "codec": codec, "sync": sync.hex(),
            "records": records, "blocks": block_infos}


def read_value(r: Reader, schema: Any, names: dict[str, Any], enclosing: str | None = None) -> Any:
    if isinstance(schema, str):
        if schema in PRIMITIVES:
            return read_primitive(r, schema)
        return read_value(r, names[resolve_name(schema, enclosing)], names,
                          names[resolve_name(schema, enclosing)].get("_ns"))
    if isinstance(schema, list):
        idx = r.z(32)
        if idx < 0 or idx >= len(schema):
            raise IndexError(f"union branch {idx} out of range {len(schema)}")
        return {"__union__": [idx, read_value(r, schema[idx], names, enclosing)]}
    t = schema["type"]
    if t in PRIMITIVES:
        return read_primitive(r, t)
    if t == "record":
        out = {}
        for f in schema["fields"]:
            out[f["name"]] = read_value(r, f["type"], names, schema.get("_ns"))
        return out
    if t == "enum":
        idx = r.z(32)
        if idx < 0 or idx >= len(schema["symbols"]):
            raise IndexError(f"enum index {idx} out of range")
        return schema["symbols"][idx]
    if t == "fixed":
        return r.read(schema["size"])
    if t == "array":
        out = []
        while True:
            count = r.z(64)
            if count == 0:
                break
            n = -count if count < 0 else count
            if count < 0:
                r.z(64)
            for _ in range(n):
                out.append(read_value(r, schema["items"], names, enclosing))
        return out
    if t == "map":
        out = {}
        while True:
            count = r.z(64)
            if count == 0:
                break
            n = -count if count < 0 else count
            if count < 0:
                r.z(64)
            for _ in range(n):
                k = r.string()
                out[k] = read_value(r, schema["values"], names, enclosing)
        return out
    raise ValueError(f"unsupported type {t}")


def read_primitive(r: Reader, t: str) -> Any:
    if t == "null":
        return None
    if t == "boolean":
        b = r.byte()
        if b not in (0, 1):
            raise ValueError(f"bad boolean {b}")
        return bool(b)
    if t == "int":
        return r.z(32)
    if t == "long":
        return r.z(64)
    if t == "float":
        return r.f32bits()
    if t == "double":
        return r.f64bits()
    if t == "bytes":
        return r.length_bytes()
    if t == "string":
        return r.string()
    raise ValueError(t)


def canonical_json(value: Any) -> str:
    """JSON representation matching the Rust CLI's mapping closely enough for
    differential comparison (floats as raw bits tagged by caller)."""
    return json.dumps(value, ensure_ascii=False, sort_keys=False, separators=(",", ":"))
