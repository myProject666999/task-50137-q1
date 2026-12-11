#!/usr/bin/env python3 -I
"""End-to-end cross-check for task-50137-q1.

For every file in a corpus directory (produced by tools/make_corpus.py):

* valid files: run the Rust CLI `dump` and `chunked` at several fragment sizes
  (fixed / one-byte / random), plus `stream` with an external chunker on stdin;
  assert the JSONL record streams are byte-identical across fragmentation modes
  and semantically equal to the independent Python oracle (schema-aware
  float-bit comparison);
* corruption files: every mode must fail with the same structured stderr JSON,
  with kind/block/offset/records_emitted/wire_offset matching manifest values.

Exit code 0 iff every check passes.
"""

import base64
import json
import os
import struct
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(REPO, "pyref"))
import avro_codec as ac  # noqa: E402

CORPUS = sys.argv[1] if len(sys.argv) > 1 else "/tmp/avro-corpus"
CLI = sys.argv[2] if len(sys.argv) > 2 else None
if CLI is None:
    for cand in (os.path.join(REPO, "target", "release", "avro-stream"),
                 os.path.join(REPO, "target", "debug", "avro-stream")):
        if os.path.exists(cand):
            CLI = cand
            break
if not CLI or not os.path.exists(CLI):
    print("ERROR: avro-stream binary not found; run `cargo build --release` first", file=sys.stderr)
    sys.exit(2)

CHUNK_SIZES = [1, 2, 3, 7, 16, 31, 64, 257, 4096]
# Large files get a reduced (but still exact-equivalence) fragmentation matrix.
HEAVY = {"big-8mb", "high-ratio-64m"}
SMALL_STDIN_LIMIT = 300 * 1024
FAILURES = []
CHECKS = 0


def check(cond, msg):
    global CHECKS
    CHECKS += 1
    if not cond:
        FAILURES.append(msg)
        print(f"  FAIL: {msg}")


def run(cmd, input_bytes=None):
    p = subprocess.run([CLI] + cmd, input=input_bytes, capture_output=True, timeout=300)
    return p.returncode, p.stdout, p.stderr


def run_stream_chunks(chunks):
    """Spawn `avro-stream stream`, feed chunks to stdin from the current
    thread, and drain stdout/stderr on helper threads.  This avoids both the
    pipe-buffer deadlock and communicate() closing stdin while the feeder is
    still writing."""
    import threading
    p = subprocess.Popen([CLI, "stream"], stdin=subprocess.PIPE,
                         stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    out_buf, err_buf = [], []

    def drain(stream, sink):
        while True:
            chunk = stream.read(65536)
            if not chunk:
                break
            sink.append(chunk)

    t_out = threading.Thread(target=drain, args=(p.stdout, out_buf), daemon=True)
    t_err = threading.Thread(target=drain, args=(p.stderr, err_buf), daemon=True)
    t_out.start()
    t_err.start()
    try:
        for c in chunks:
            p.stdin.write(c)
            p.stdin.flush()
    except (BrokenPipeError, OSError):
        pass
    finally:
        try:
            p.stdin.close()
        except OSError:
            pass
    rc = p.wait(timeout=300)
    t_out.join(timeout=30)
    t_err.join(timeout=30)
    return rc, b"".join(out_buf), b"".join(err_buf)


def rand_chunks(data, seed, max_span=2048):
    x = seed
    chunks = []
    pos = 0
    while pos < len(data):
        x ^= (x << 13) & 0xFFFFFFFFFFFFFFFF
        x ^= x >> 7
        x ^= (x << 17) & 0xFFFFFFFFFFFFFFFF
        span = 1 + (x % max_span)
        chunks.append(data[pos:pos + span])
        pos += span
    return chunks


def last_json_error(err):
    text = err.decode(errors="replace").strip().splitlines()
    for line in reversed(text):
        try:
            return json.loads(line)
        except Exception:  # noqa: BLE001
            continue
    return None


def float_bits(f, width):
    if width == 32:
        return struct.unpack("<I", struct.pack("<f", f))[0]
    return struct.unpack("<Q", struct.pack("<d", f))[0]


def cmp_value(schema, cli_v, ora_v, path="$"):
    """Schema-aware comparison of CLI-parsed JSON vs Python-oracle values."""
    if isinstance(schema, str):
        t = schema
        if t == "null":
            check(cli_v is None, f"{path}: null mismatch {cli_v!r}")
        elif t == "boolean":
            check(isinstance(cli_v, bool) and cli_v == ora_v, f"{path}: bool {cli_v!r} != {ora_v!r}")
        elif t in ("int", "long"):
            check(isinstance(cli_v, int) and cli_v == ora_v, f"{path}: {t} {cli_v!r} != {ora_v!r}")
        elif t in ("float", "double"):
            width = 32 if t == "float" else 64
            if isinstance(ora_v, int):  # oracle carries raw bits
                if cli_v != cli_v:  # NaN token
                    mask = 0x7FC00000 if width == 32 else 0x7FF0000000000000
                    check((ora_v & mask) == mask, f"{path}: expected NaN bits {ora_v:#x}")
                else:
                    check(float_bits(cli_v, width) == ora_v,
                          f"{path}: {t} bits {float_bits(cli_v,width):#x} != {ora_v:#x}")
            else:
                check(abs(cli_v - ora_v) < (1e-6 if width == 32 else 1e-12),
                      f"{path}: {t} {cli_v} != {ora_v}")
        elif t == "bytes":
            check(base64.b64decode(cli_v) == ora_v, f"{path}: bytes mismatch")
        elif t == "string":
            check(cli_v == ora_v, f"{path}: string {cli_v!r} != {ora_v!r}")
        return
    if isinstance(schema, list):
        idx, inner = ora_v["__union__"]
        branch = schema[idx]
        if branch == "null":
            check(cli_v is None, f"{path}: union null -> {cli_v!r}")
        else:
            check(isinstance(cli_v, dict) and len(cli_v) == 1, f"{path}: union wrapper {cli_v!r}")
            if isinstance(cli_v, dict):
                (_, cv), = cli_v.items()
                cmp_value(branch, cv, inner, f"{path}[union{idx}]")
        return
    t = schema["type"]
    if t == "record":
        check(isinstance(cli_v, dict), f"{path}: record not object: {type(cli_v)}")
        if isinstance(cli_v, dict):
            for f in schema["fields"]:
                name = f["name"]
                check(name in cli_v, f"{path}: missing field {name}")
                if name in cli_v:
                    cmp_value(f["type"], cli_v[name], ora_v[name], f"{path}.{name}")
    elif t == "enum":
        check(cli_v == ora_v, f"{path}: enum {cli_v!r} != {ora_v!r}")
    elif t == "fixed":
        check(base64.b64decode(cli_v) == ora_v, f"{path}: fixed mismatch")
    elif t == "array":
        check(isinstance(cli_v, list) and len(cli_v) == len(ora_v),
              f"{path}: array len mismatch at {path}")
        if isinstance(cli_v, list):
            for i, (c, o) in enumerate(zip(cli_v, ora_v)):
                cmp_value(schema["items"], c, o, f"{path}[{i}]")
    elif t == "map":
        check(isinstance(cli_v, dict) and set(cli_v) == set(ora_v), f"{path}: map keys mismatch")
        if isinstance(cli_v, dict):
            for k, o in ora_v.items():
                cmp_value(schema["values"], cli_v.get(k), o, f"{path}.{k}")
    else:
        check(False, f"{path}: unsupported schema {t}")


def check_valid(name, path, data, expect):
    rc, out, err = run(["dump", path])
    check(rc == 0, f"{name}: dump rc={rc} stderr={err.decode(errors='replace')[:400]}")
    if rc != 0:
        return
    whole = out
    rows = [json.loads(l) for l in out.splitlines() if l.strip()]
    try:
        ora = ac.read_container(data)
        check(len(rows) == len(ora["records"]),
              f"{name}: cli records {len(rows)} != oracle {len(ora['records'])}")
        for i, (cr, orr) in enumerate(zip(rows, ora["records"])):
            cmp_value(ora["schema"], cr, orr, f"{name}[{i}]")
    except Exception as e:  # noqa: BLE001
        check(False, f"{name}: oracle comparison crashed: {e!r}")

    modes = {"dump": whole}
    heavy = name in HEAVY
    # In-process synthetic fragmentation through the same push API.  The
    # one-byte matrix on multi-MiB files is covered by the Rust integration
    # tests; keep the CLI matrix lighter for HEAVY files.
    if not heavy:
        rc, o, e = run(["chunked", path, "--one-byte"])
        check(rc == 0, f"{name}: chunked --one-byte rc={rc} {e.decode(errors='replace')[:200]}")
        modes["one-byte"] = o
    sizes = [7, 64] if heavy else CHUNK_SIZES
    for n in sizes:
        rc, o, e = run(["chunked", path, "--chunk-size", str(n)])
        check(rc == 0, f"{name}: chunked size {n} rc={rc} {e.decode(errors='replace')[:200]}")
        modes[f"fixed-{n}"] = o
    rc, o, e = run(["chunked", path, "--random", "--seed", "7", "--random-min", "1", "--random-max", "2048"])
    check(rc == 0, f"{name}: chunked random rc={rc} {e.decode(errors='replace')[:200]}")
    modes["random"] = o
    # External stdin chunker (the true network-pipe path).  One-byte external
    # feeding is reserved for small files (Python per-byte writes otherwise
    # dominate); random chunking covers the rest including heavy files.
    if len(data) <= SMALL_STDIN_LIMIT and not heavy:
        rc, o, e = run_stream_chunks([bytes([b]) for b in data])
        check(rc == 0, f"{name}: stdin one-byte rc={rc} {e.decode(errors='replace')[:200]}")
        modes["stream-1"] = o
    rc, o, e = run_stream_chunks(rand_chunks(data, 12345, max_span=4096 if heavy else 2048))
    check(rc == 0, f"{name}: stdin random rc={rc} {e.decode(errors='replace')[:200]}")
    modes["stream-rand"] = o

    for label, blob in modes.items():
        check(blob == whole, f"{name}: JSONL differs in mode {label}")
    print(f"  OK {name:28s} records={len(rows):6d} modes={len(modes)}", flush=True)


def check_corrupt(name, path, data, expect):
    rc, out, err = run(["dump", path])
    ew = last_json_error(err)
    check(rc in (2, 3), f"{name}: corrupt dump rc={rc}")
    check(ew is not None, f"{name}: no JSON error on stderr: {err[:300]!r}")
    if not ew:
        return
    check(ew.get("kind") == expect["kind"],
          f"{name}: kind {ew.get('kind')} != expected {expect['kind']} (msg={ew.get('message')})")
    if expect.get("block") is not None:
        check(ew.get("block") == expect["block"],
              f"{name}: block {ew.get('block')} != {expect['block']}")
    if expect.get("offset") is not None:
        check(ew.get("offset") == expect["offset"],
              f"{name}: offset {ew.get('offset')} != expected {expect['offset']} "
              f"(wire={ew.get('wire_offset')}, msg={ew.get('message')})")
    if "records_emitted" in expect:
        check(ew.get("records_emitted") == expect["records_emitted"],
              f"{name}: records_emitted {ew.get('records_emitted')} != {expect['records_emitted']}")
    if "wire_offset" in expect:
        check(ew.get("wire_offset") == expect["wire_offset"],
              f"{name}: wire_offset {ew.get('wire_offset')} != {expect['wire_offset']}")
    base = json.dumps(ew, sort_keys=True)
    for label, cmd in (("one-byte", ["chunked", path, "--one-byte"]),
                       ("fixed-7", ["chunked", path, "--chunk-size", "7"]),
                       ("fixed-64", ["chunked", path, "--chunk-size", "64"]),
                       ("random", ["chunked", path, "--random", "--seed", "3"])):
        rc, o, e = run(cmd)
        ee = last_json_error(e)
        check(ee is not None, f"{name}: {label} no JSON error: {e.decode(errors='replace')[:200]}")
        if ee:
            check(json.dumps(ee, sort_keys=True) == base,
                  f"{name}: error differs under {label}\n  base={base}\n  {label}={json.dumps(ee, sort_keys=True)}")
    rc, o, e = run_stream_chunks(rand_chunks(data, 99))
    ee = last_json_error(e)
    check(ee is not None and json.dumps(ee, sort_keys=True) == base,
          f"{name}: stdin random error mismatch: {e.decode(errors='replace')[:200]}")
    print(f"  OK {name:28s} error={ew.get('kind')} block={ew.get('block')} offset={ew.get('offset')}")


def main():
    manifest = json.load(open(os.path.join(CORPUS, "manifest.json"), encoding="utf-8"))["files"]
    print(f"CLI: {CLI}\ncorpus: {CORPUS}\n")
    for name in sorted(manifest):
        path = os.path.join(CORPUS, name + ".avro")
        if not os.path.exists(path):
            continue
        data = open(path, "rb").read()
        expect = manifest[name]
        if "kind" in expect:
            check_corrupt(name, path, data, expect)
        else:
            check_valid(name, path, data, expect)
    print(f"\n{CHECKS} checks, {len(FAILURES)} failures")
    for f in FAILURES[:50]:
        print(" -", f)
    sys.exit(1 if FAILURES else 0)


if __name__ == "__main__":
    main()
