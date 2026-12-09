//! Experiment: write PostgreSQL 18 relation files directly, with no server.
//!
//! Reads the PGCOPY binary files of a GrEBI edges table (what
//! grebi_make_postgres_edges writes: TEXT and TEXT[] columns) and writes
//!
//!   heap, heap.1, ...   the table's main fork, as COPY ... FREEZE into a
//!                       fillfactor=100 table lays it out (frozen tuples,
//!                       PD_ALL_VISIBLE, page checksums)
//!   heap_vm             its visibility map, every page all-visible and all-frozen
//!   idx_<name>          a B-tree (nbtree version 4) for each of the loader's
//!                       eight btree indexes on the edges table, built bottom-up
//!                       from sorted keys the way nbtsort.c's _bt_load does:
//!                       deduplicated posting lists, suffix-truncated high keys,
//!                       INCLUDE columns, the partial (broad_match) indexes
//!
//! The files are then put in place of the relfilenodes of an empty table and
//! empty indexes that the server created itself (scripts/swap_in.sh).
//!
//! What this does NOT do (and errors on): TOAST (a tuple over 8160 bytes),
//! NULL array elements, multi-dimensional arrays, keys over the btree item
//! limit, any collation but C (keys are compared as bytes).
//!
//! Layouts follow PostgreSQL 18.6: src/include/storage/bufpage.h,
//! access/htup_details.h, access/itup.h, access/nbtree.h, utils/array.h,
//! storage/checksum_impl.h; src/backend/access/nbtree/nbtsort.c, nbtdedup.c,
//! nbtutils.c (_bt_truncate); src/backend/access/heap/visibilitymap.c.

use std::cmp::Ordering;
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::time::Instant;

const BLCKSZ: usize = 8192;
const RELSEG_BLOCKS: u32 = 131072; // 1 GB segments
const PAGE_HEADER: usize = 24;
const MAX_HEAP_TUPLE: usize = 8160; // MaxHeapTupleSize
const MAX_HEAP_TUPLES_PER_PAGE: usize = 291;

fn maxalign(x: usize) -> usize {
    (x + 7) & !7
}
fn put16(b: &mut [u8], off: usize, v: u16) {
    b[off..off + 2].copy_from_slice(&v.to_le_bytes());
}
fn put32(b: &mut [u8], off: usize, v: u32) {
    b[off..off + 4].copy_from_slice(&v.to_le_bytes());
}
fn get16(b: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([b[off], b[off + 1]])
}
fn get32(b: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([b[off], b[off + 1], b[off + 2], b[off + 3]])
}

// ---------------------------------------------------------------- checksum

const CHECKSUM_BASE: [u32; 32] = [
    0x5B1F36E9, 0xB8525960, 0x02AB50AA, 0x1DE66D2A, 0x79FF467A, 0x9BB9F8A3, 0x217E7CD2, 0x83E13D2C,
    0xF8D4474F, 0xE39EB970, 0x42C6AE16, 0x993216FA, 0x7B093B5D, 0x98DAFF3C, 0xF718902A, 0x0B1C9CDB,
    0xE58F764B, 0x187636BC, 0x5D7B3BB1, 0xE73DE7DE, 0x92BEC979, 0xCCA6C0B2, 0x304A0979, 0x85AA43D4,
    0x783125BB, 0x6CA8EAA2, 0xE407EAC6, 0x4B5CFC3E, 0x9FBF8C76, 0x15CA20BE, 0xF2CA9FD3, 0x959BD756,
];

/// pg_checksum_page: the page's pd_checksum field (bytes 8..10) must be zero.
fn page_checksum(page: &[u8], blkno: u32) -> u16 {
    const PRIME: u32 = 16777619;
    let mut sums = CHECKSUM_BASE;
    for row in page.chunks_exact(128) {
        for j in 0..32 {
            let v = u32::from_le_bytes([row[j * 4], row[j * 4 + 1], row[j * 4 + 2], row[j * 4 + 3]]);
            let t = sums[j] ^ v;
            sums[j] = t.wrapping_mul(PRIME) ^ (t >> 17);
        }
    }
    for _ in 0..2 {
        for s in sums.iter_mut() {
            let t = *s;
            *s = t.wrapping_mul(PRIME) ^ (t >> 17);
        }
    }
    let folded = sums.iter().fold(0u32, |a, s| a ^ s) ^ blkno;
    (folded % 65535 + 1) as u16
}

fn set_checksum(page: &mut [u8], blkno: u32) {
    put16(page, 8, 0);
    let c = page_checksum(page, blkno);
    put16(page, 8, c);
}

// ---------------------------------------------------------------- relation files

/// A fork written page after page, in segments of 1 GB named base, base.1, ...
struct RelWriter {
    dir: String,
    base: String,
    seg: u32,
    in_seg: u32,
    blocks: u32,
    f: BufWriter<File>,
}

impl RelWriter {
    fn new(dir: &str, base: &str) -> Self {
        let f = BufWriter::with_capacity(8 << 20, File::create(format!("{}/{}", dir, base)).unwrap());
        RelWriter { dir: dir.to_string(), base: base.to_string(), seg: 0, in_seg: 0, blocks: 0, f }
    }
    fn write_page(&mut self, page: &[u8]) {
        if self.in_seg == RELSEG_BLOCKS {
            self.f.flush().unwrap();
            self.seg += 1;
            self.in_seg = 0;
            let path = format!("{}/{}.{}", self.dir, self.base, self.seg);
            self.f = BufWriter::with_capacity(8 << 20, File::create(path).unwrap());
        }
        self.f.write_all(page).unwrap();
        self.in_seg += 1;
        self.blocks += 1;
    }
    fn finish(mut self) -> u32 {
        self.f.flush().unwrap();
        self.blocks
    }
}

// ---------------------------------------------------------------- datums

/// A varlena datum as heap_fill_tuple / index_form_tuple store it: a 1-byte
/// header when the value fits (no alignment), else a 4-byte header aligned to
/// 4 with zero padding before it. `out` begins at the tuple's start.
fn push_varlena(out: &mut Vec<u8>, payload: &[u8]) {
    if payload.len() + 1 <= 127 {
        out.push((((payload.len() + 1) << 1) | 1) as u8);
    } else {
        while out.len() % 4 != 0 {
            out.push(0);
        }
        out.extend_from_slice(&(((payload.len() + 4) as u32) << 2).to_le_bytes());
    }
    out.extend_from_slice(payload);
}

/// The body (everything after the 4-byte length word) of a text[] ArrayType
/// from its binary COPY form (array_recv's input). Elements keep 4-byte
/// headers and are int-aligned, as CopyArrayEls writes them.
fn array_body(bin: &[u8], body: &mut Vec<u8>) {
    let be = |o: usize| i32::from_be_bytes([bin[o], bin[o + 1], bin[o + 2], bin[o + 3]]);
    let ndim = be(0);
    let elemtype = be(8) as u32;
    body.clear();
    let nitems = if ndim == 0 { 0 } else { be(12) };
    if ndim > 1 {
        panic!("multi-dimensional array: not handled by this experiment");
    }
    if nitems == 0 {
        // construct_empty_array: ndim 0, dataoffset 0, elemtype
        body.extend_from_slice(&0u32.to_le_bytes());
        body.extend_from_slice(&0u32.to_le_bytes());
        body.extend_from_slice(&elemtype.to_le_bytes());
        return;
    }
    body.extend_from_slice(&1u32.to_le_bytes()); // ndim
    body.extend_from_slice(&0u32.to_le_bytes()); // dataoffset: no null bitmap
    body.extend_from_slice(&elemtype.to_le_bytes());
    body.extend_from_slice(&(nitems as u32).to_le_bytes()); // dims[0]
    body.extend_from_slice(&(be(16) as u32).to_le_bytes()); // lbound[0]
    // with the length word that is 24 bytes = MAXALIGN(ARR_OVERHEAD_NONULLS(1)): data begins here
    let mut pos = 20;
    for _ in 0..nitems {
        let len = be(pos);
        pos += 4;
        if len < 0 {
            panic!("NULL array element: not handled by this experiment");
        }
        let len = len as usize;
        body.extend_from_slice(&(((len + 4) as u32) << 2).to_le_bytes());
        body.extend_from_slice(&bin[pos..pos + len]);
        pos += len;
        while (body.len() + 4) % 4 != 0 {
            body.push(0);
        }
    }
}

// ---------------------------------------------------------------- heap

struct HeapWriter {
    out: RelWriter,
    page: Vec<u8>,
    lower: usize,
    upper: usize,
    nitems: usize,
    blkno: u32,
}

impl HeapWriter {
    fn new(dir: &str) -> Self {
        HeapWriter { out: RelWriter::new(dir, "heap"), page: vec![0u8; BLCKSZ], lower: PAGE_HEADER, upper: BLCKSZ, nitems: 0, blkno: 0 }
    }

    /// Add a tuple (t_ctid not yet set) and return its TID as block << 16 | offset.
    fn add(&mut self, tuple: &mut [u8]) -> u64 {
        let len = tuple.len();
        if len > MAX_HEAP_TUPLE {
            panic!("a tuple of {} bytes needs TOAST: not handled by this experiment", len);
        }
        // heap_multi_insert: PageGetHeapFreeSpace(page) < MAXALIGN(t_len) starts a new page
        let free = self.upper - self.lower;
        let free = if free < 4 || self.nitems >= MAX_HEAP_TUPLES_PER_PAGE { 0 } else { free - 4 };
        if free < maxalign(len) {
            self.flush_page();
        }
        let off = (self.nitems + 1) as u16;
        put16(tuple, 12, (self.blkno >> 16) as u16);
        put16(tuple, 14, (self.blkno & 0xffff) as u16);
        put16(tuple, 16, off);
        self.upper -= maxalign(len);
        self.page[self.upper..self.upper + len].copy_from_slice(tuple);
        // ItemIdData: lp_off:15, lp_flags:2 (LP_NORMAL = 1), lp_len:15
        let lp = self.upper as u32 | (1 << 15) | ((len as u32) << 17);
        put32(&mut self.page, self.lower, lp);
        self.lower += 4;
        self.nitems += 1;
        ((self.blkno as u64) << 16) | off as u64
    }

    fn flush_page(&mut self) {
        if self.nitems == 0 {
            return;
        }
        // PageHeaderData: pd_lsn 0, pd_checksum, pd_flags, pd_lower, pd_upper, pd_special, pd_pagesize_version, pd_prune_xid
        put16(&mut self.page, 10, 0x0004); // PD_ALL_VISIBLE
        put16(&mut self.page, 12, self.lower as u16);
        put16(&mut self.page, 14, self.upper as u16);
        put16(&mut self.page, 16, BLCKSZ as u16);
        put16(&mut self.page, 18, (BLCKSZ | 4) as u16);
        set_checksum(&mut self.page, self.blkno);
        self.out.write_page(&self.page);
        self.page.iter_mut().for_each(|b| *b = 0);
        self.lower = PAGE_HEADER;
        self.upper = BLCKSZ;
        self.nitems = 0;
        self.blkno += 1;
    }

    fn finish(mut self) -> u32 {
        self.flush_page();
        self.out.finish()
    }
}

/// The visibility map of a heap of `nblocks` pages, every page all-visible and
/// all-frozen: two bits a heap page, after a page header (visibilitymap.c).
fn write_vm(dir: &str, nblocks: u32) {
    let per_page = ((BLCKSZ - PAGE_HEADER) * 4) as u32; // HEAPBLOCKS_PER_PAGE
    let mut out = RelWriter::new(dir, "heap_vm");
    let mut done = 0u32;
    let mut vmblk = 0u32;
    while done < nblocks {
        let mut page = vec![0u8; BLCKSZ];
        put16(&mut page, 12, PAGE_HEADER as u16);
        put16(&mut page, 14, BLCKSZ as u16);
        put16(&mut page, 16, BLCKSZ as u16);
        put16(&mut page, 18, (BLCKSZ | 4) as u16);
        let here = (nblocks - done).min(per_page);
        for b in 0..here {
            page[PAGE_HEADER + (b / 4) as usize] |= 0b11 << ((b % 4) * 2);
        }
        set_checksum(&mut page, vmblk);
        out.write_page(&page);
        done += here;
        vmblk += 1;
    }
    out.finish();
}

// ---------------------------------------------------------------- btree

const P_HIKEY: usize = 1;
const P_FIRSTKEY: usize = 2;
const BT_SPECIAL: usize = BLCKSZ - 16;
const BTP_LEAF: u16 = 1;
const BTP_ROOT: u16 = 2;
const BTP_META: u16 = 8;
const INDEX_VAR_MASK: u16 = 0x4000;
const INDEX_ALT_TID_MASK: u16 = 0x2000;
const INDEX_SIZE_MASK: u16 = 0x1FFF;
const BT_PIVOT_HEAP_TID_ATTR: u16 = 0x1000;
const BT_IS_POSTING: u16 = 0x2000;
/// BTMaxItemSize at 8 kB
const BT_MAX_ITEM: usize = 2704;

struct Level {
    page: Vec<u8>,
    blkno: u32,
    last_off: usize,
    lastextra: usize,
    lowkey: Option<Vec<u8>>,
}

/// A B-tree built bottom-up from index tuples given in order, as nbtsort.c
/// builds one: _bt_buildadd, _bt_uppershutdown, _bt_initmetapage.
struct BtBuilder {
    img: Vec<u8>,
    levels: Vec<Level>,
    alloced: u32,
    nkey: usize,
    natts: usize,
}

fn bt_new_page(level: u32) -> Vec<u8> {
    let mut p = vec![0u8; BLCKSZ];
    // _bt_blnewpage: the P_HIKEY line pointer appears allocated
    put16(&mut p, 12, (PAGE_HEADER + 4) as u16);
    put16(&mut p, 14, BT_SPECIAL as u16);
    put16(&mut p, 16, BT_SPECIAL as u16);
    put16(&mut p, 18, (BLCKSZ | 4) as u16);
    put32(&mut p, BT_SPECIAL + 8, level);
    put16(&mut p, BT_SPECIAL + 12, if level > 0 { 0 } else { BTP_LEAF });
    p
}
fn pg_lower(p: &[u8]) -> usize {
    get16(p, 12) as usize
}
fn pg_upper(p: &[u8]) -> usize {
    get16(p, 14) as usize
}
/// PageGetFreeSpace
fn pg_free(p: &[u8]) -> usize {
    let space = pg_upper(p) - pg_lower(p);
    if space < 4 { 0 } else { space - 4 }
}
fn lp_get(p: &[u8], off: usize) -> (usize, usize) {
    let v = get32(p, PAGE_HEADER + 4 * (off - 1));
    ((v & 0x7FFF) as usize, (v >> 17) as usize)
}
fn lp_set(p: &mut [u8], off: usize, item_off: usize, len: usize) {
    put32(p, PAGE_HEADER + 4 * (off - 1), item_off as u32 | (1 << 15) | ((len as u32) << 17));
}
/// PageAddItem at the next offset: `size` is what the line pointer records.
fn pg_add(p: &mut [u8], item: &[u8], size: usize) {
    let upper = pg_upper(p) - maxalign(size);
    let lower = pg_lower(p);
    if upper < lower + 4 {
        panic!("failed to add item to the index page");
    }
    p[upper..upper + size].copy_from_slice(&item[..size]);
    lp_set(p, (lower - PAGE_HEADER) / 4 + 1, upper, size);
    put16(p, 12, (lower + 4) as u16);
    put16(p, 14, upper as u16);
}
fn itup_size(t: &[u8]) -> usize {
    (get16(t, 6) & INDEX_SIZE_MASK) as usize
}
fn itup_is_posting(t: &[u8]) -> bool {
    get16(t, 6) & INDEX_ALT_TID_MASK != 0 && get16(t, 4) & BT_IS_POSTING != 0
}
fn itup_set_block(t: &mut [u8], blk: u32) {
    put16(t, 0, (blk >> 16) as u16);
    put16(t, 2, (blk & 0xffff) as u16);
}
fn itup_block(t: &[u8]) -> u32 {
    ((get16(t, 0) as u32) << 16) | get16(t, 2) as u32
}
fn put_tid(t: &mut [u8], off: usize, tid: u64) {
    put16(t, off, (tid >> 32) as u16);
    put16(t, off + 2, ((tid >> 16) & 0xffff) as u16);
    put16(t, off + 4, (tid & 0xffff) as u16);
}
/// The negative infinity item: a header alone, zero attributes, the downlink kept.
fn minus_infinity(src: Option<&[u8]>) -> Vec<u8> {
    let mut t = vec![0u8; 8];
    if let Some(s) = src {
        t[..4].copy_from_slice(&s[..4]);
    }
    put16(&mut t, 4, 0);
    put16(&mut t, 6, 8 | INDEX_ALT_TID_MASK);
    t
}
/// The payloads of a tuple's first `n` varlena attributes, and where the n-th ends.
fn key_attrs(t: &[u8], n: usize) -> (Vec<&[u8]>, usize) {
    let mut pos = 8;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        if t[pos] & 1 == 1 {
            let total = (t[pos] >> 1) as usize;
            out.push(&t[pos + 1..pos + total]);
            pos += total;
        } else {
            pos = (pos + 3) & !3;
            let total = (get32(t, pos) >> 2) as usize;
            out.push(&t[pos + 4..pos + total]);
            pos += total;
        }
    }
    (out, pos)
}

impl BtBuilder {
    fn new(nkey: usize, natts: usize) -> Self {
        BtBuilder { img: vec![0u8; BLCKSZ], levels: Vec::new(), alloced: 1, nkey, natts }
    }

    fn write_page(&mut self, blkno: u32, page: &[u8]) {
        let end = (blkno as usize + 1) * BLCKSZ;
        if self.img.len() < end {
            self.img.resize(end, 0);
        }
        self.img[end - BLCKSZ..end].copy_from_slice(page);
    }

    fn pagestate(&mut self, level: u32) {
        let blkno = self.alloced;
        self.alloced += 1;
        self.levels.push(Level { page: bt_new_page(level), blkno, last_off: P_HIKEY, lastextra: 0, lowkey: None });
    }

    /// _bt_truncate: the high key that separates lastleft from firstright.
    fn truncate(&self, lastleft: &[u8], firstright: &[u8]) -> Vec<u8> {
        let (left, _) = key_attrs(lastleft, self.nkey);
        let (right, _) = key_attrs(firstright, self.nkey);
        let mut keep = self.nkey + 1;
        for k in 0..self.nkey {
            if left[k] != right[k] {
                keep = k + 1;
                break;
            }
        }
        let leave = keep.min(self.nkey);
        let mut pivot: Vec<u8> = if leave == self.natts {
            // a copy of firstright, without its posting list if it has one
            let size = if itup_is_posting(firstright) { maxalign(itup_block(firstright) as usize) } else { itup_size(firstright) };
            firstright[..size].to_vec()
        } else {
            let (_, end) = key_attrs(firstright, leave);
            let mut p = firstright[..end].to_vec();
            p.resize(maxalign(end), 0);
            p
        };
        let size = pivot.len();
        if keep <= self.nkey {
            put16(&mut pivot, 4, keep as u16);
            put16(&mut pivot, 6, size as u16 | INDEX_VAR_MASK | INDEX_ALT_TID_MASK);
            return pivot;
        }
        // every key attribute is equal: lastleft's last heap TID is the tiebreaker
        let newsize = size + 8;
        pivot.resize(newsize, 0);
        put16(&mut pivot, 4, self.nkey as u16 | BT_PIVOT_HEAP_TID_ATTR);
        put16(&mut pivot, 6, newsize as u16 | INDEX_VAR_MASK | INDEX_ALT_TID_MASK);
        let max_tid: [u8; 6] = if itup_is_posting(lastleft) {
            let end = itup_block(lastleft) as usize + 6 * (get16(lastleft, 4) & 0x0FFF) as usize;
            lastleft[end - 6..end].try_into().unwrap()
        } else {
            lastleft[..6].try_into().unwrap()
        };
        pivot[newsize - 6..].copy_from_slice(&max_tid);
        pivot
    }

    /// _bt_buildadd
    fn buildadd(&mut self, li: usize, itup: &[u8], truncextra: usize) {
        let isleaf = li == 0;
        let full = if isleaf { BLCKSZ * 10 / 100 } else { BLCKSZ * 30 / 100 };
        let itupsz = maxalign(itup.len());
        if isleaf && itupsz > BT_MAX_ITEM {
            panic!("index row size {} exceeds btree maximum {}", itupsz, BT_MAX_ITEM);
        }
        let pgspc = pg_free(&self.levels[li].page);
        let mut last_off = self.levels[li].last_off;
        let last_truncextra = self.levels[li].lastextra;
        self.levels[li].lastextra = truncextra;

        if pgspc < itupsz + if isleaf { 8 } else { 0 } || (pgspc + last_truncextra < full && last_off > P_FIRSTKEY) {
            // finish the page: its last item begins the next page and becomes this page's high key
            let mut opage = std::mem::replace(&mut self.levels[li].page, bt_new_page(li as u32));
            let oblkno = self.levels[li].blkno;
            let nblkno = self.alloced;
            self.alloced += 1;
            let (ioff, ilen) = lp_get(&opage, last_off);
            let oitup = opage[ioff..ioff + ilen].to_vec();
            if isleaf {
                pg_add(&mut self.levels[li].page, &oitup, ilen);
            } else {
                pg_add(&mut self.levels[li].page, &minus_infinity(Some(&oitup)), 8);
            }
            // move 'last' into the high key position
            let last_lp = get32(&opage, PAGE_HEADER + 4 * (last_off - 1));
            put32(&mut opage, PAGE_HEADER, last_lp);
            put32(&mut opage, PAGE_HEADER + 4 * (last_off - 1), 0);
            let lower = pg_lower(&opage) - 4;
            put16(&mut opage, 12, lower as u16);
            let hikey = if isleaf {
                let (loff, llen) = lp_get(&opage, last_off - 1);
                let truncated = self.truncate(&opage[loff..loff + llen], &oitup);
                // PageIndexTupleOverwrite: the target is the lowest tuple on the page
                let diff = maxalign(ilen) as isize - truncated.len() as isize;
                let new_off = (ioff as isize + diff) as usize;
                put16(&mut opage, 14, new_off as u16);
                lp_set(&mut opage, P_HIKEY, new_off, truncated.len());
                opage[new_off..new_off + truncated.len()].copy_from_slice(&truncated);
                truncated
            } else {
                oitup
            };
            // link the old page into its parent, by its low key
            if self.levels.len() == li + 1 {
                self.pagestate(li as u32 + 1);
            }
            let mut lowkey = self.levels[li].lowkey.take().unwrap();
            itup_set_block(&mut lowkey, oblkno);
            self.buildadd(li + 1, &lowkey, 0);
            self.levels[li].lowkey = Some(hikey);
            put32(&mut opage, BT_SPECIAL + 4, nblkno); // btpo_next
            put32(&mut self.levels[li].page, BT_SPECIAL, oblkno); // btpo_prev
            self.write_page(oblkno, &opage);
            self.levels[li].blkno = nblkno;
            last_off = P_FIRSTKEY;
        }
        if last_off == P_HIKEY {
            self.levels[li].lowkey = Some(minus_infinity(None));
        }
        last_off += 1;
        if !isleaf && last_off == P_FIRSTKEY {
            pg_add(&mut self.levels[li].page, &minus_infinity(Some(itup)), 8);
        } else {
            let mut padded;
            let item = if itup.len() == itupsz {
                itup
            } else {
                padded = itup.to_vec();
                padded.resize(itupsz, 0);
                &padded
            };
            pg_add(&mut self.levels[li].page, item, itupsz);
        }
        self.levels[li].last_off = last_off;
    }

    /// _bt_uppershutdown and the metapage; returns the file image, checksummed.
    fn finish(mut self, allequalimage: bool) -> Vec<u8> {
        let (mut root, mut rootlevel) = (0u32, 0u32);
        let mut li = 0;
        while li < self.levels.len() {
            let blkno = self.levels[li].blkno;
            if li + 1 == self.levels.len() {
                let flags = get16(&self.levels[li].page, BT_SPECIAL + 12) | BTP_ROOT;
                put16(&mut self.levels[li].page, BT_SPECIAL + 12, flags);
                root = blkno;
                rootlevel = li as u32;
            } else {
                let mut lowkey = self.levels[li].lowkey.take().unwrap();
                itup_set_block(&mut lowkey, blkno);
                self.buildadd(li + 1, &lowkey, 0);
            }
            // _bt_slideleft: a rightmost page has no high key
            let mut page = std::mem::take(&mut self.levels[li].page);
            let lower = pg_lower(&page);
            let maxoff = (lower - PAGE_HEADER) / 4;
            for off in P_FIRSTKEY..=maxoff {
                let v = get32(&page, PAGE_HEADER + 4 * (off - 1));
                put32(&mut page, PAGE_HEADER + 4 * (off - 2), v);
            }
            put16(&mut page, 12, (lower - 4) as u16);
            self.write_page(blkno, &page);
            li += 1;
        }
        // _bt_initmetapage
        let mut meta = vec![0u8; BLCKSZ];
        put16(&mut meta, 12, (PAGE_HEADER + 48) as u16);
        put16(&mut meta, 14, BT_SPECIAL as u16);
        put16(&mut meta, 16, BT_SPECIAL as u16);
        put16(&mut meta, 18, (BLCKSZ | 4) as u16);
        put32(&mut meta, 24, 0x053162); // BTREE_MAGIC
        put32(&mut meta, 28, 4); // BTREE_VERSION
        put32(&mut meta, 32, root);
        put32(&mut meta, 36, rootlevel);
        put32(&mut meta, 40, root); // fast root
        put32(&mut meta, 44, rootlevel);
        put32(&mut meta, 48, 0); // btm_last_cleanup_num_delpages
        meta[56..64].copy_from_slice(&(-1.0f64).to_le_bytes()); // btm_last_cleanup_num_heap_tuples
        meta[64] = allequalimage as u8;
        put16(&mut meta, BT_SPECIAL + 12, BTP_META);
        self.write_page(0, &meta);
        let mut img = self.img;
        for (blkno, page) in img.chunks_exact_mut(BLCKSZ).enumerate() {
            set_checksum(page, blkno as u32);
        }
        img
    }
}

// ---------------------------------------------------------------- index entries

struct IndexSpec {
    name: &'static str,
    keys: Vec<usize>,
    include: Vec<usize>,
    /// (column, value): a partial index WHERE column = value
    predicate: Option<(usize, &'static [u8])>,
}

#[derive(Clone, Copy)]
struct Entry {
    off: u64,
    k0: u16,
    k1: u16,
    inc: u32,
    tid: u64,
}

struct IndexData {
    spec: IndexSpec,
    arena: Vec<u8>,
    entries: Vec<Entry>,
}

const NO_INCLUDE: u32 = u32::MAX;

impl IndexData {
    fn key<'a>(&'a self, e: &Entry) -> (&'a [u8], &'a [u8]) {
        let o = e.off as usize;
        (&self.arena[o..o + e.k0 as usize], &self.arena[o + e.k0 as usize..o + e.k0 as usize + e.k1 as usize])
    }

    /// A leaf tuple with one heap TID: index_form_tuple of the keys and the included column.
    fn form(&self, e: &Entry, out: &mut Vec<u8>) {
        out.clear();
        out.resize(8, 0);
        let (k0, k1) = self.key(e);
        push_varlena(out, k0);
        if self.spec.keys.len() > 1 {
            push_varlena(out, k1);
        }
        if e.inc != NO_INCLUDE {
            let o = e.off as usize + e.k0 as usize + e.k1 as usize;
            push_varlena(out, &self.arena[o..o + e.inc as usize]);
        }
        let size = maxalign(out.len());
        out.resize(size, 0);
        put_tid(out, 0, e.tid);
        put16(out, 6, size as u16 | INDEX_VAR_MASK);
    }

    /// Sort and build; returns (file image, leaf tuples, posting lists).
    fn build(mut self) -> (Vec<u8>, &'static str, usize) {
        let arena = std::mem::take(&mut self.arena);
        let mut entries = std::mem::take(&mut self.entries);
        // C collation: bytes, then length (what <[u8]>::cmp is); then heap TID
        entries.sort_unstable_by(|a, b| {
            let ao = a.off as usize;
            let bo = b.off as usize;
            let c = arena[ao..ao + a.k0 as usize].cmp(&arena[bo..bo + b.k0 as usize]);
            if c != Ordering::Equal {
                return c;
            }
            let c = arena[ao + a.k0 as usize..ao + (a.k0 + a.k1) as usize].cmp(&arena[bo + b.k0 as usize..bo + (b.k0 + b.k1) as usize]);
            if c != Ordering::Equal {
                return c;
            }
            a.tid.cmp(&b.tid)
        });
        self.arena = arena;
        let nkey = self.spec.keys.len();
        let natts = nkey + self.spec.include.len();
        // _bt_allequalimage: never with INCLUDE columns; text under a deterministic collation otherwise
        let dedup = self.spec.include.is_empty();
        let mut bt = BtBuilder::new(nkey, natts);
        let mut itup = Vec::with_capacity(256);
        let n = entries.len();
        if dedup {
            // _bt_load's deduplication: equal keys share a posting list of at most 812 bytes
            const MAX_POSTING: usize = 812;
            let mut i = 0;
            let mut posting = Vec::with_capacity(1024);
            while i < n {
                self.form(&entries[i], &mut itup);
                let base = itup.len();
                let key = self.key(&entries[i]);
                let mut j = i + 1;
                while j < n && self.key(&entries[j]) == key && maxalign(base + (j - i + 1) * 6) <= MAX_POSTING {
                    j += 1;
                }
                if j - i == 1 {
                    if bt.levels.is_empty() {
                        bt.pagestate(0);
                    }
                    bt.buildadd(0, &itup, 0);
                } else {
                    // _bt_form_posting
                    let nhtids = j - i;
                    let newsize = maxalign(base + nhtids * 6);
                    posting.clear();
                    posting.extend_from_slice(&itup);
                    posting.resize(newsize, 0);
                    itup_set_block(&mut posting, base as u32);
                    put16(&mut posting, 4, nhtids as u16 | BT_IS_POSTING);
                    put16(&mut posting, 6, newsize as u16 | INDEX_VAR_MASK | INDEX_ALT_TID_MASK);
                    for (k, e) in entries[i..j].iter().enumerate() {
                        put_tid(&mut posting, base + 6 * k, e.tid);
                    }
                    if bt.levels.is_empty() {
                        bt.pagestate(0);
                    }
                    bt.buildadd(0, &posting, newsize - base);
                }
                i = j;
            }
        } else {
            for e in &entries {
                self.form(e, &mut itup);
                if bt.levels.is_empty() {
                    bt.pagestate(0);
                }
                bt.buildadd(0, &itup, 0);
            }
        }
        (bt.finish(dedup), self.spec.name, n)
    }
}

// ---------------------------------------------------------------- PGCOPY input

struct CopyReader<R: Read> {
    r: R,
    row: Vec<u8>,
    fields: Vec<Option<(usize, usize)>>,
}

impl<R: Read> CopyReader<R> {
    fn new(mut r: R) -> Self {
        let mut head = [0u8; 19];
        r.read_exact(&mut head).unwrap();
        assert_eq!(&head[..11], b"PGCOPY\n\xff\r\n\0", "not a PGCOPY binary file");
        let ext = u32::from_be_bytes([head[15], head[16], head[17], head[18]]) as usize;
        let mut skip = vec![0u8; ext];
        r.read_exact(&mut skip).unwrap();
        CopyReader { r, row: Vec::with_capacity(1 << 16), fields: Vec::new() }
    }
    /// The next row's fields into self.row / self.fields; false at the trailer.
    fn next(&mut self) -> bool {
        let mut b2 = [0u8; 2];
        self.r.read_exact(&mut b2).unwrap();
        let n = i16::from_be_bytes(b2);
        if n < 0 {
            return false;
        }
        self.row.clear();
        self.fields.clear();
        let mut b4 = [0u8; 4];
        for _ in 0..n {
            self.r.read_exact(&mut b4).unwrap();
            let len = i32::from_be_bytes(b4);
            if len < 0 {
                self.fields.push(None);
            } else {
                let start = self.row.len();
                self.row.resize(start + len as usize, 0);
                self.r.read_exact(&mut self.row[start..]).unwrap();
                self.fields.push(Some((start, len as usize)));
            }
        }
        true
    }
}

// ---------------------------------------------------------------- main

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 4 {
        eprintln!("usage: pgdirect_toy OUT_DIR NCOLS file.pgbin [file.pgbin ...]\n  (an edges table: columns 0-3, 5, 6 TEXT; 4, 7 and 8.. TEXT[])");
        std::process::exit(2);
    }
    let out_dir = &args[1];
    let ncols: usize = args[2].parse().unwrap();
    let files = &args[3..];
    std::fs::create_dir_all(out_dir).unwrap();
    let is_array = |c: usize| c == 4 || c >= 7;

    // the loader's eight btree indexes on edges_{sg} (load_postgres.py create_indexes_for_subgraph);
    // columns: 0 edgeId, 1 type, 2 fromNodeId, 3 toNodeId, 4 datasources
    const BROAD: &[u8] = b"biolink:broad_match";
    let specs = vec![
        IndexSpec { name: "edgeId", keys: vec![0], include: vec![], predicate: None },
        IndexSpec { name: "fromNodeId", keys: vec![2], include: vec![], predicate: None },
        IndexSpec { name: "toNodeId", keys: vec![3], include: vec![], predicate: None },
        IndexSpec { name: "type", keys: vec![1], include: vec![], predicate: None },
        IndexSpec { name: "broad_match_to", keys: vec![3], include: vec![2], predicate: Some((1, BROAD)) },
        IndexSpec { name: "broad_match_from", keys: vec![2], include: vec![3], predicate: Some((1, BROAD)) },
        IndexSpec { name: "toNodeId_type", keys: vec![3, 1], include: vec![4], predicate: None },
        IndexSpec { name: "fromNodeId_type", keys: vec![2, 1], include: vec![4], predicate: None },
    ];
    let mut indexes: Vec<IndexData> = specs.into_iter().map(|spec| IndexData { spec, arena: Vec::new(), entries: Vec::new() }).collect();

    let t0 = Instant::now();
    let mut heap = HeapWriter::new(out_dir);
    let mut tuple: Vec<u8> = Vec::with_capacity(MAX_HEAP_TUPLE);
    let mut body: Vec<u8> = Vec::with_capacity(1024);
    let mut ds_body: Vec<u8> = Vec::with_capacity(256);
    let mut rows = 0u64;
    let bitmap_len = (ncols + 7) / 8;
    for path in files {
        let mut rd = CopyReader::new(BufReader::with_capacity(8 << 20, File::open(path).unwrap()));
        while rd.next() {
            assert_eq!(rd.fields.len(), ncols, "{}: a row of {} fields", path, rd.fields.len());
            let hasnull = rd.fields.iter().any(|f| f.is_none());
            let hoff = if hasnull { maxalign(23 + bitmap_len) } else { 24 };
            tuple.clear();
            tuple.resize(hoff, 0);
            // HeapTupleHeaderData: xmin = FrozenTransactionId, xmax 0, cid 0, ctid (set when placed),
            // infomask2 = natts, infomask, hoff, null bitmap
            put32(&mut tuple, 0, 2);
            put16(&mut tuple, 18, ncols as u16);
            // HEAP_HASNULL 0x0001 | HEAP_HASVARWIDTH 0x0002 | HEAP_XMIN_FROZEN 0x0300 | HEAP_XMAX_INVALID 0x0800
            put16(&mut tuple, 20, 0x0002 | 0x0300 | 0x0800 | hasnull as u16);
            tuple[22] = hoff as u8;
            for c in 0..ncols {
                if let Some((start, len)) = rd.fields[c] {
                    if hasnull {
                        tuple[23 + c / 8] |= 1 << (c % 8);
                    }
                    let data = &rd.row[start..start + len];
                    if is_array(c) {
                        array_body(data, &mut body);
                        if c == 4 {
                            ds_body.clear();
                            ds_body.extend_from_slice(&body);
                        }
                        push_varlena(&mut tuple, &body);
                    } else {
                        push_varlena(&mut tuple, data);
                    }
                }
            }
            let tid = heap.add(&mut tuple);
            rows += 1;
            let col = |c: usize| -> &[u8] {
                let (s, l) = rd.fields[c].expect("a NULL key: not handled by this experiment");
                &rd.row[s..s + l]
            };
            for ix in indexes.iter_mut() {
                if let Some((pc, pv)) = ix.spec.predicate {
                    if col(pc) != pv {
                        continue;
                    }
                }
                let off = ix.arena.len() as u64;
                let k0 = col(ix.spec.keys[0]);
                ix.arena.extend_from_slice(k0);
                let k1len = if ix.spec.keys.len() > 1 {
                    let k1 = col(ix.spec.keys[1]);
                    ix.arena.extend_from_slice(k1);
                    k1.len()
                } else {
                    0
                };
                let inc = match ix.spec.include.first() {
                    None => NO_INCLUDE,
                    Some(&4) => {
                        ix.arena.extend_from_slice(&ds_body);
                        ds_body.len() as u32
                    }
                    Some(&c) => {
                        let v = col(c);
                        ix.arena.extend_from_slice(v);
                        v.len() as u32
                    }
                };
                ix.entries.push(Entry { off, k0: k0.len() as u16, k1: k1len as u16, inc, tid });
            }
        }
    }
    let nblocks = heap.finish();
    write_vm(out_dir, nblocks);
    let t_heap = t0.elapsed().as_secs_f64();
    eprintln!("heap: {} rows, {} pages ({:.1} MB) and its visibility map in {:.2} s", rows, nblocks, nblocks as f64 * BLCKSZ as f64 / 1048576.0, t_heap);

    // every index sorted and built at once, a thread each
    let t1 = Instant::now();
    let results: Vec<(Vec<u8>, &'static str, usize, f64)> = std::thread::scope(|s| {
        let handles: Vec<_> = indexes
            .into_iter()
            .map(|ix| {
                s.spawn(move || {
                    let t = Instant::now();
                    let (img, name, n) = ix.build();
                    (img, name, n, t.elapsed().as_secs_f64())
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let t_build = t1.elapsed().as_secs_f64();
    let t2 = Instant::now();
    for (img, name, n, secs) in &results {
        let mut w = RelWriter::new(out_dir, &format!("idx_{}", name));
        for page in img.chunks_exact(BLCKSZ) {
            w.write_page(page);
        }
        let blocks = w.finish();
        eprintln!("idx_{}: {} tuples, {} pages ({:.1} MB), sorted and built in {:.2} s", name, n, blocks, blocks as f64 * BLCKSZ as f64 / 1048576.0, secs);
    }
    eprintln!(
        "indexes: {:.2} s wall for all eight at once (+ {:.2} s writing the files); total {:.2} s",
        t_build,
        t2.elapsed().as_secs_f64(),
        t0.elapsed().as_secs_f64()
    );
}
