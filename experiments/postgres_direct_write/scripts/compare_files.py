#!/usr/bin/env python3
"""
Byte-level comparison of relation files, for the swap-in experiment.

  compare_files.py index A B          two index files: identical, or the same but for the LSN and
                                      checksum of their pages (see below), or different
  compare_files.py heap  A B          A = heap written by pgdirect_toy, B = heap COPY FREEZE wrote
                                      (first segment paths; the .N segments are followed)

The heap comparison walks both files page by page. COPY leaves a few all-zero
pages where each COPY command ended (bulk extension), so B's zero pages are
skipped; every other page must equal A's page after masking what legitimately
differs: pd_checksum, and per tuple t_xmin, t_cid and the block number of
t_ctid (A's tuples are frozen with xmin 2, and B's block numbers are shifted by
the zero pages).

Index files the server builds with wal_level = minimal come in two kinds. One
of wal_skip_threshold (2 MB by default) or more is synced when its transaction
commits, and its pages keep LSN 0, which is also what pgdirect_toy writes: the
files are then identical. A smaller one is written to the WAL instead, and its
pages carry the LSN of that record, and so another checksum: those files are
the same but for the first ten bytes of each page (pd_lsn, pd_checksum).
"""
import hashlib, os, struct, sys

def pages(first):
    seg = 0
    while True:
        path = first if seg == 0 else f"{first}.{seg}"
        if not os.path.exists(path):
            return
        with open(path, "rb") as f:
            while True:
                p = f.read(8192)
                if not p:
                    break
                yield p
        seg += 1

def masked(p):
    b = bytearray(p)
    b[8:10] = b"\0\0"
    lower = struct.unpack_from("<H", b, 12)[0]
    for i in range((lower - 24) // 4):
        lp = struct.unpack_from("<I", b, 24 + 4 * i)[0]
        off = lp & 0x7FFF
        b[off:off + 4] = b"\0\0\0\0"        # t_xmin
        b[off + 8:off + 12] = b"\0\0\0\0"   # t_cid
        b[off + 12:off + 16] = b"\0\0\0\0"  # t_ctid block
    return bytes(b)

kind, a, b = sys.argv[1:4]
if kind == "index":
    A, B = open(a, "rb").read(), open(b, "rb").read()
    ha, hb = hashlib.sha256(A).hexdigest(), hashlib.sha256(B).hexdigest()
    if ha == hb:
        print(f"IDENTICAL {len(A)} bytes sha256 {ha[:16]} / {hb[:16]}")
        sys.exit(0)
    if len(A) == len(B):
        n = len(A) // 8192
        beyond = sum(1 for p in range(n) if A[p * 8192 + 10:(p + 1) * 8192] != B[p * 8192 + 10:(p + 1) * 8192])
        with_lsn = [sum(1 for p in range(n) if X[p * 8192:p * 8192 + 8] != bytes(8)) for X in (A, B)]
        if beyond == 0:
            print(f"SAME BUT FOR PAGE LSN AND CHECKSUM {len(A)} bytes, {n} pages; pages with an LSN: {with_lsn[0]} / {with_lsn[1]}")
            sys.exit(0)
    print(f"DIFFERENT {len(A)} / {len(B)} bytes sha256 {ha[:16]} / {hb[:16]}")
    sys.exit(1)

zero = bytes(8192)
ia = pages(a)
n = skipped = bad = 0
for pb in pages(b):
    if pb == zero:
        skipped += 1
        continue
    pa = next(ia, None)
    if pa is None:
        print("B has more data pages than A"); sys.exit(1)
    n += 1
    if masked(pa) != masked(pb):
        bad += 1
        if bad <= 3:
            print(f"data page {n - 1} differs beyond xmin/cid/ctid-block/checksum")
left = sum(1 for _ in ia)
print(f"{n} data pages compared, {bad} differ after masking, {skipped} all-zero pages in the COPY-written file skipped, {left} pages left over in A")
sys.exit(0 if bad == 0 and left == 0 else 1)
