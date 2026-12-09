//! Neo4j's record store files, as far as GrEBI reads and writes them itself.
//!
//! This is the aligned record format (PageAlignedV5_0, the default of
//! Community Edition): big-endian, in pages of 8192 bytes that no record
//! crosses. A store file is a sequence of fixed-size records, and a record's
//! id is its place in the file.
//!
//! A property lives in the 8-byte blocks of a property record. A short value
//! is held in the blocks themselves; an array, or a string too long for the
//! blocks, is held in the dynamic records of the array or the string store,
//! and the property's block holds the id of the first of them. Dynamic
//! records are of one size per store, which the store's first record states,
//! and chain to hold a value longer than one of them.

use std::fmt;
use std::io::{self, Write};

pub const PAGE: usize = 8192;

/// Something in a store file that is not as the format has it.
#[derive(Debug)]
pub struct FormatError(pub String);

impl fmt::Display for FormatError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for FormatError {}

fn be32(bytes: &[u8]) -> u32 {
    u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
}

/// Where the record `id` begins in a store file whose records are `size` bytes.
pub fn record_offset(id: u64, size: usize) -> u64 {
    let per_page = (PAGE / size) as u64;
    (id / per_page) * PAGE as u64 + (id % per_page) * size as u64
}

/// Whether a database's `neostore` file says it is in the aligned record
/// format as this knows it, aligned-1.1 (PageAlignedV5_0, what Neo4j 2026.05
/// makes): the file names its storage engine and its format, each a length
/// and the characters, and the format's version after its name. A later
/// version of the format is not taken for this one.
pub fn is_aligned_record_format(neostore: &[u8]) -> bool {
    const NAMED: &[u8] = b"\x06record\x01\x07aligned\x01\x01";
    neostore.windows(NAMED.len()).any(|w| w == NAMED)
}

pub mod property {
    use super::{FormatError, PAGE};

    /// A property record: a byte of high bits, the previous and the next
    /// record of the chain, then four blocks.
    pub const RECORD: usize = 41;
    pub const PER_PAGE: usize = PAGE / RECORD;
    pub const BLOCKS: usize = 4;
    pub const FIRST_BLOCK: usize = 9;

    pub const STRING: u8 = 9;
    pub const ARRAY: u8 = 10;
    pub const SHORT_STRING: u8 = 11;
    pub const SHORT_ARRAY: u8 = 12;

    /// The type of the property a block begins: 0 where the record's properties end.
    pub fn type_of(block: u64) -> u8 {
        ((block >> 24) & 0xF) as u8
    }

    /// The id of the first dynamic record of a string or array property.
    pub fn dynamic_id(block: u64) -> u64 {
        block >> 28
    }

    /// The same property, its value in the dynamic record `id`.
    pub fn with_dynamic_id(block: u64, id: u64) -> u64 {
        (block & 0x0FFF_FFFF) | (id << 28)
    }

    /// How many of a record's blocks the property beginning with this block takes.
    pub fn blocks_used(first: u64) -> Result<usize, FormatError> {
        match type_of(first) {
            // boolean, byte, short, char, int, float; a string or an array in dynamic records
            1..=5 | 7 | STRING | ARRAY => Ok(1),
            // a long is in its first block if it fits beside the key and the type
            6 => Ok(if first & 0x1000_0000 != 0 { 1 } else { 2 }),
            // a double
            8 => Ok(2),
            // a string in the blocks: 39 bits of key, type, encoding and length, then its characters
            SHORT_STRING => {
                let encoding = (first >> 28) & 0x1F;
                let length = ((first >> 33) & 0x3F) as usize;
                let bits_per_character = match encoding {
                    0 | 10 => 8,            // UTF-8, Latin-1
                    1 | 2 | 11 | 12 => 4,   // numbers, dates, hexadecimal
                    3 | 4 | 5 => 5,         // one case of letters, e-mail addresses
                    6 | 7 | 8 => 6,         // URIs, letters and digits, letters and symbols
                    9 => 7,                 // European
                    other => return Err(FormatError(format!("a string in an encoding ({}) this does not know", other))),
                };
                Ok((39 + length * bits_per_character - 1) / 64 + 1)
            }
            // an array of numbers in the blocks: 44 bits of header, then its items
            SHORT_ARRAY => {
                let length = ((first >> 32) & 0x3F) as usize;
                let bits_per_item = match (first >> 38) & 0x3F {
                    0 => 64,
                    bits => bits as usize,
                };
                Ok((44 + length * bits_per_item - 1) / 64 + 1)
            }
            other => Err(FormatError(format!("a property of a type ({}) this does not know the size of", other))),
        }
    }
}

pub mod dynamic {
    use super::*;

    /// What a dynamic record begins with: whether it is in use and begins a
    /// value, how many bytes it holds, and which record carries the value on.
    pub const HEADER: usize = 8;
    /// The id that says "no record": it is never given to one.
    pub const NO_RECORD: u64 = 0xFFFF_FFFF;
    /// A property block has 36 bits for the id of a dynamic record.
    pub const MAX_ID: u64 = (1 << 36) - 1;

    const IN_USE: u32 = 0x1000_0000;
    const CONTINUES: u32 = 0x8000_0000;

    /// What the two integers a record begins with say of it.
    #[derive(Debug, PartialEq)]
    pub struct Header {
        pub in_use: bool,
        /// Not the first record of its value.
        pub continues: bool,
        /// The bytes of the value in this record.
        pub length: usize,
        /// The record the value goes on in, if it does.
        pub next: Option<u64>,
    }

    /// The first integer has the flags in its top four bits, the four bits of
    /// the next record's id that do not fit in the second integer below
    /// them, and the length in the rest. No next record is the second integer
    /// all ones with no bits above it.
    pub fn header(first: u32, second: u32) -> Header {
        let next = second as u64 | (((first >> 24) & 0xF) as u64) << 32;
        Header {
            in_use: first & IN_USE != 0,
            continues: first & CONTINUES != 0,
            length: (first & 0x00FF_FFFF) as usize,
            next: if next == NO_RECORD { None } else { Some(next) },
        }
    }

    /// A store of dynamic records, read where it lies.
    pub struct Reader<'a> {
        bytes: &'a [u8],
        pub record_size: usize,
        records: u64,
    }

    impl<'a> Reader<'a> {
        pub fn new(bytes: &'a [u8]) -> Result<Reader<'a>, FormatError> {
            if bytes.len() < PAGE || bytes.len() % PAGE != 0 {
                return Err(FormatError(format!("a store file of {} bytes, which is not whole pages", bytes.len())));
            }
            // the first record holds the size of the records
            let record_size = be32(bytes) as usize;
            if record_size < HEADER + 1 || record_size > PAGE {
                return Err(FormatError(format!("a store of records of {} bytes", record_size)));
            }
            let records = (bytes.len() / PAGE * (PAGE / record_size)) as u64;
            Ok(Reader { bytes, record_size, records })
        }

        /// Appends to `into` the bytes of the value whose first record is `id`.
        /// Returns how many records hold it.
        pub fn read_value(&self, id: u64, into: &mut Vec<u8>) -> Result<u64, FormatError> {
            let mut current = id;
            let mut count = 0u64;
            // A chain that comes back on itself never ends. One that comes
            // back to its first record is seen there, since that one alone
            // begins a value; for the others a record is remembered, a later
            // one after every doubling of the way come, and a chain that
            // reaches the one remembered is going round.
            let (mut remembered, mut until_next) = (id, 1u64);
            loop {
                if current == 0 || current >= self.records {
                    return Err(FormatError(format!("dynamic record {} (of the value at {}) is outside the store", current, id)));
                }
                let at = record_offset(current, self.record_size) as usize;
                let record = &self.bytes[at..at + self.record_size];
                let header = header(be32(record), be32(&record[4..]));
                if !header.in_use {
                    return Err(FormatError(format!("dynamic record {} (of the value at {}) is not in use", current, id)));
                }
                if header.continues != (count > 0) {
                    return Err(FormatError(format!("dynamic record {} (of the value at {}) is in the wrong place in its chain", current, id)));
                }
                if header.length > self.record_size - HEADER {
                    return Err(FormatError(format!("dynamic record {} says it holds {} bytes", current, header.length)));
                }
                into.extend_from_slice(&record[HEADER..HEADER + header.length]);
                count += 1;
                let next = match header.next {
                    None => return Ok(count),
                    Some(next) => next,
                };
                if next == remembered {
                    return Err(FormatError(format!("the chain of dynamic records at {} does not end: it comes back to record {}", id, next)));
                }
                if count == until_next {
                    remembered = next;
                    until_next *= 2;
                }
                current = next;
            }
        }
    }

    /// A store of dynamic records, written from its first record on.
    pub struct Writer<W: Write> {
        out: W,
        record_size: usize,
        per_page: u64,
        next_id: u64,
        bytes: u64,
    }

    impl<W: Write> Writer<W> {
        pub fn new(out: W, record_size: usize) -> io::Result<Writer<W>> {
            assert!(record_size > HEADER && record_size <= PAGE);
            let mut writer = Writer { out, record_size, per_page: (PAGE / record_size) as u64, next_id: 0, bytes: 0 };
            // the first record holds the size of the records
            let mut header = vec![0u8; record_size];
            header[..4].copy_from_slice(&(record_size as u32).to_be_bytes());
            writer.put(&header)?;
            Ok(writer)
        }

        /// Begins a writer whose next record has this id, as if the records
        /// before it had been written: for testing what happens far into a store.
        pub fn starting_at(out: W, record_size: usize, next_id: u64) -> Writer<W> {
            Writer { out, record_size, per_page: (PAGE / record_size) as u64, next_id, bytes: 0 }
        }

        /// The records written, the first of them included.
        pub fn records(&self) -> u64 {
            self.next_id
        }

        fn put(&mut self, record: &[u8]) -> io::Result<()> {
            self.out.write_all(record)?;
            self.bytes += record.len() as u64;
            self.next_id += 1;
            if self.next_id % self.per_page == 0 {
                // no record crosses a page: what is left of this one stays empty
                let rest = PAGE - self.per_page as usize * self.record_size;
                self.out.write_all(&vec![0u8; rest])?;
                self.bytes += rest as u64;
            }
            Ok(())
        }

        /// The id the next record in use will have.
        fn next_usable(&mut self) -> io::Result<u64> {
            if self.next_id == NO_RECORD {
                let unused = vec![0u8; self.record_size];
                self.put(&unused)?;
            }
            Ok(self.next_id)
        }

        /// Writes a value, in as many records as it takes, and returns the id of the first.
        pub fn append(&mut self, value: &[u8]) -> io::Result<u64> {
            let data = self.record_size - HEADER;
            let count = std::cmp::max(1, (value.len() + data - 1) / data);
            let first_id = self.next_usable()?;
            let mut record = vec![0u8; self.record_size];
            for i in 0..count {
                let id = self.next_usable()?;
                let chunk = &value[std::cmp::min(i * data, value.len())..std::cmp::min((i + 1) * data, value.len())];
                // the record after this one is the next written, unless that id is the one never given
                let next = if i + 1 == count {
                    None
                } else if id + 1 == NO_RECORD {
                    Some(id + 2)
                } else {
                    Some(id + 1)
                };
                if next.unwrap_or(id) > MAX_ID {
                    return Err(io::Error::new(io::ErrorKind::Other, "more dynamic records than a property can point at (2^36)"));
                }
                let mut first = IN_USE | chunk.len() as u32;
                if i > 0 {
                    first |= CONTINUES;
                }
                let next_low = match next {
                    Some(next) => {
                        first |= (((next >> 32) & 0xF) as u32) << 24;
                        (next & 0xFFFF_FFFF) as u32
                    }
                    None => NO_RECORD as u32,
                };
                record[..4].copy_from_slice(&first.to_be_bytes());
                record[4..8].copy_from_slice(&next_low.to_be_bytes());
                record[HEADER..HEADER + chunk.len()].copy_from_slice(chunk);
                for byte in &mut record[HEADER + chunk.len()..] {
                    *byte = 0;
                }
                self.put(&record)?;
            }
            Ok(first_id)
        }

        /// Fills the last page, and returns what was written to with the number of bytes.
        pub fn finish(mut self) -> io::Result<(W, u64)> {
            let rest = (PAGE as u64 - self.bytes % PAGE as u64) % PAGE as u64;
            self.out.write_all(&vec![0u8; rest as usize])?;
            self.bytes += rest;
            self.out.flush()?;
            Ok((self.out, self.bytes))
        }
    }
}

pub mod share {
    //! The pass that stores each value of the string and the array store once.
    //!
    //! `neo4j-admin import` gives every property that has an array or a long
    //! string records of its own, and most of a graph's values are had by many
    //! properties: a list of datasources, a type, an identifier of the node at
    //! the other end. Here the property records are read in their order, and
    //! each value is written to a new store the first time it is met; every
    //! property that has it is pointed at that one copy. The property records
    //! keep their places and their sizes, so nothing else in the database
    //! changes.
    //!
    //! Neo4j reads such a store as it reads any other. It must not write to
    //! it: taking a value from one property (removing it, setting another)
    //! frees the records the other properties still point at.

    use super::*;
    use std::collections::HashMap;
    use std::error::Error;
    use std::hash::{BuildHasherDefault, Hasher};
    use twox_hash::XxHash3_128;

    /// The record sizes a report says what the store would have come to at.
    pub const SIZES_COMPARED: [usize; 8] = [16, 24, 32, 48, 64, 96, 128, 256];

    /// The keys of the map of values met are hashes already.
    #[derive(Default)]
    pub struct KeyIsHash(u64);

    impl Hasher for KeyIsHash {
        fn finish(&self) -> u64 {
            self.0
        }
        fn write(&mut self, _: &[u8]) {
            unreachable!("only the hashes of values are keys")
        }
        fn write_u128(&mut self, key: u128) {
            self.0 = key as u64;
        }
    }

    #[derive(Debug, Default, Clone, PartialEq)]
    pub struct StoreReport {
        /// The properties whose value is in this store.
        pub properties: u64,
        /// The values among them.
        pub values: u64,
        /// The records the properties' values were in, each counted for each property.
        pub records_read: u64,
        /// The bytes of the values, each once.
        pub bytes_of_values: u64,
        /// The records written, the store's first included.
        pub records: u64,
        /// The size of the store written.
        pub bytes: u64,
        /// The records the values would have taken at each of `SIZES_COMPARED`.
        pub records_at: [u64; SIZES_COMPARED.len()],
    }

    #[derive(Debug, Default, Clone, PartialEq)]
    pub struct Report {
        pub property_records: u64,
        pub properties: u64,
        pub arrays: StoreReport,
        pub strings: StoreReport,
    }

    /// The size of a store of this many records, the first included.
    pub fn bytes_of(records: u64, record_size: usize) -> u64 {
        let per_page = (PAGE / record_size) as u64;
        (records + per_page - 1) / per_page * PAGE as u64
    }

    struct Store<'a, W: Write> {
        reader: dynamic::Reader<'a>,
        writer: dynamic::Writer<W>,
        // The first record of each value written, by the 128-bit hash of the
        // value: two values with one hash would be taken for one, which among
        // 2^32 values happens once in 2^65 stores. Never read in its order.
        written: HashMap<u128, u64, BuildHasherDefault<KeyIsHash>>,
        value: Vec<u8>,
        report: StoreReport,
    }

    impl<'a, W: Write> Store<'a, W> {
        fn new(bytes: &'a [u8], out: W, record_size: usize) -> Result<Store<'a, W>, Box<dyn Error>> {
            Ok(Store {
                reader: dynamic::Reader::new(bytes)?,
                writer: dynamic::Writer::new(out, record_size)?,
                written: HashMap::default(),
                value: Vec::new(),
                report: StoreReport::default(),
            })
        }

        /// The first record, in the store being written, of the value that
        /// begins at this record of the store being read.
        fn place(&mut self, id: u64) -> Result<u64, Box<dyn Error>> {
            self.value.clear();
            self.report.records_read += self.reader.read_value(id, &mut self.value)?;
            self.report.properties += 1;
            let key = XxHash3_128::oneshot(&self.value);
            if let Some(placed) = self.written.get(&key) {
                return Ok(*placed);
            }
            let placed = self.writer.append(&self.value)?;
            self.written.insert(key, placed);
            self.report.values += 1;
            self.report.bytes_of_values += self.value.len() as u64;
            for (i, size) in SIZES_COMPARED.iter().enumerate() {
                let data = size - dynamic::HEADER;
                self.report.records_at[i] += std::cmp::max(1, (self.value.len() + data - 1) / data) as u64;
            }
            Ok(placed)
        }

        fn finish(mut self) -> Result<StoreReport, Box<dyn Error>> {
            self.report.records = self.writer.records();
            let (_, bytes) = self.writer.finish()?;
            self.report.bytes = bytes;
            Ok(self.report)
        }
    }

    /// How much of the property store is read between one call of `progress` and the next.
    pub const PROGRESS_EVERY: usize = 1 << 30;

    /// Reads a property store and the two stores its properties' longer values
    /// are in, and writes the three again: the string and the array store
    /// with each value once, in records of `record_size` bytes, and the
    /// property store pointing at them. `progress` is told, every gigabyte of
    /// the property store, how many bytes of it have been read, and how many
    /// properties with a value in the two stores, and how many values, so far.
    pub fn share_values<P: Write, A: Write, S: Write>(
        properties: &[u8], arrays: &[u8], strings: &[u8], record_size: usize,
        mut out_properties: P, out_arrays: A, out_strings: S,
        mut progress: impl FnMut(u64, u64, u64),
    ) -> Result<Report, Box<dyn Error>> {
        use property::*;
        if properties.len() % PAGE != 0 {
            return Err(Box::new(FormatError(format!("a property store of {} bytes, which is not whole pages", properties.len()))));
        }
        let mut arrays = Store::new(arrays, out_arrays, record_size)?;
        let mut strings = Store::new(strings, out_strings, record_size)?;
        let mut report = Report::default();
        let mut page = [0u8; PAGE];
        for (page_number, read) in properties.chunks_exact(PAGE).enumerate() {
            page.copy_from_slice(read);
            for record in 0..PER_PAGE {
                let in_store = |problem: &dyn std::fmt::Display| {
                    FormatError(format!("property record {}: {}", page_number * PER_PAGE + record, problem))
                };
                let mut block_number = 0;
                while block_number < BLOCKS {
                    let at = record * RECORD + FIRST_BLOCK + block_number * 8;
                    let block = u64::from_be_bytes(page[at..at + 8].try_into().unwrap());
                    let kind = type_of(block);
                    if kind == 0 {
                        break;
                    }
                    let used = blocks_used(block).map_err(|e| in_store(&e))?;
                    if block_number + used > BLOCKS {
                        return Err(Box::new(in_store(&"a property that runs past the record's blocks")));
                    }
                    if kind == ARRAY || kind == STRING {
                        let placed = if kind == ARRAY { arrays.place(dynamic_id(block)) } else { strings.place(dynamic_id(block)) };
                        let placed = placed.map_err(|e| in_store(&e))?;
                        page[at..at + 8].copy_from_slice(&with_dynamic_id(block, placed).to_be_bytes());
                    }
                    report.properties += 1;
                    block_number += used;
                }
                if block_number > 0 {
                    report.property_records += 1;
                }
            }
            out_properties.write_all(&page)?;
            let read = (page_number + 1) * PAGE;
            if read % PROGRESS_EVERY == 0 {
                progress(read as u64, arrays.report.properties + strings.report.properties, arrays.report.values + strings.report.values);
            }
        }
        out_properties.flush()?;
        report.arrays = arrays.finish()?;
        report.strings = strings.finish()?;
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_do_not_cross_pages() {
        assert_eq!(record_offset(0, 128), 0);
        assert_eq!(record_offset(64, 128), 8192);
        // 199 property records of 41 bytes to a page, and 33 bytes left over
        assert_eq!(record_offset(198, 41), 198 * 41);
        assert_eq!(record_offset(199, 41), 8192);
        assert_eq!(record_offset(400, 41), 2 * 8192 + 2 * 41);
    }

    #[test]
    fn the_format_is_read_from_the_metadata_file() {
        let mut neostore = vec![0u8; 100];
        neostore.extend_from_slice(b"\x1a\x06record\x01\x07aligned\x01\x01\x01");
        assert!(is_aligned_record_format(&neostore));
        assert!(!is_aligned_record_format(b"\x06record\x01\x08standard\x01\x01"));
        // a version of the aligned format after the one this was written for
        assert!(!is_aligned_record_format(b"\x06record\x01\x07aligned\x01\x02\x01"));
        assert!(!is_aligned_record_format(b"\x06record\x01\x07aligned\x02\x00\x01"));
        assert!(!is_aligned_record_format(&[]));
    }

    fn block(key: u64, kind: u64, rest: u64) -> u64 {
        key | (kind << 24) | (rest << 28)
    }

    #[test]
    fn a_property_takes_the_blocks_its_type_and_length_say() {
        use property::*;
        assert_eq!(blocks_used(block(7, ARRAY as u64, 123456)).unwrap(), 1);
        assert_eq!(blocks_used(block(7, STRING as u64, 1)).unwrap(), 1);
        // an int; a long that fits and one that does not; a double
        assert_eq!(blocks_used(block(7, 5, 42)).unwrap(), 1);
        assert_eq!(blocks_used(block(7, 6, 1)).unwrap(), 1);
        assert_eq!(blocks_used(block(7, 6, 0)).unwrap(), 2);
        assert_eq!(blocks_used(block(7, 8, 0)).unwrap(), 2);
        // strings in the blocks: encoding in 5 bits, length in 6, characters from bit 39
        let short_string = |encoding: u64, length: u64| block(7, SHORT_STRING as u64, encoding | (length << 5));
        assert_eq!(blocks_used(short_string(10, 0)).unwrap(), 1);
        assert_eq!(blocks_used(short_string(10, 3)).unwrap(), 1);       // 39 + 24 bits
        assert_eq!(blocks_used(short_string(10, 4)).unwrap(), 2);       // 39 + 32
        assert_eq!(blocks_used(short_string(10, 27)).unwrap(), 4);      // 39 + 216: the longest in Latin-1
        assert_eq!(blocks_used(short_string(0, 11)).unwrap(), 2);       // UTF-8, 11 bytes
        assert_eq!(blocks_used(short_string(11, 40)).unwrap(), 4);      // an edge id: 40 hexadecimal characters
        assert_eq!(blocks_used(short_string(4, 20)).unwrap(), 3);       // "ebi_monarch_xspecies", lower case
        assert_eq!(blocks_used(short_string(6, 36)).unwrap(), 4);       // a URI of 36 characters
        assert_eq!(blocks_used(short_string(9, 31)).unwrap(), 4);
        assert!(blocks_used(short_string(20, 3)).is_err());
        // arrays of numbers in the blocks: length in 6 bits from bit 32, bits per item in the next 6
        let short_array = |length: u64, bits: u64| block(7, SHORT_ARRAY as u64, (1 << 0) | (length << 4) | (bits << 10));
        assert_eq!(blocks_used(short_array(0, 1)).unwrap(), 1);
        assert_eq!(blocks_used(short_array(2, 10)).unwrap(), 1);        // 44 + 20
        assert_eq!(blocks_used(short_array(3, 10)).unwrap(), 2);        // 44 + 30
        assert_eq!(blocks_used(short_array(1, 0)).unwrap(), 2);         // no bits means 64
        // geometry and temporal values are not sized here
        assert!(blocks_used(block(7, 13, 0)).is_err());
        assert_eq!(type_of(0), 0);
    }

    #[test]
    fn a_property_is_pointed_at_another_record_and_keeps_its_key_and_type() {
        use property::*;
        let before = block(0x00ABCD, ARRAY as u64, 77);
        let after = with_dynamic_id(before, 0xF_1234_5678);
        assert_eq!(dynamic_id(before), 77);
        assert_eq!(dynamic_id(after), 0xF_1234_5678);
        assert_eq!(after & 0x0FFF_FFFF, before & 0x0FFF_FFFF);
        assert_eq!(type_of(after), ARRAY);
    }

    fn written(record_size: usize, values: &[&[u8]]) -> (Vec<u8>, Vec<u64>) {
        let mut writer = dynamic::Writer::new(Vec::new(), record_size).unwrap();
        let ids = values.iter().map(|v| writer.append(v).unwrap()).collect();
        let (bytes, length) = writer.finish().unwrap();
        assert_eq!(bytes.len() as u64, length);
        (bytes, ids)
    }

    #[test]
    fn values_are_written_and_read_back_whatever_the_record_size() {
        let long: Vec<u8> = (0..1000u32).map(|i| (i % 251) as u8).collect();
        let numbered: Vec<Vec<u8>> = (0..3000u32).map(|i| format!("value {} of many, to fill pages", i).into_bytes()).collect();
        let mut values: Vec<&[u8]> = vec![b"OLS.hp", b"", &long, b"exactly 24 bytes of data", b"a value of fifty-seven bytes: one more than 64 bytes hold"];
        assert_eq!((values[3].len(), values[4].len()), (24, 57));
        // enough of them that the store is of several pages at every size, and
        // at the sizes a page is not a whole number of, 24 and 40, has bytes left at the end of each
        values.extend(numbered.iter().map(|v| v.as_slice()));
        for record_size in [16usize, 24, 32, 40, 64, 128, 256] {
            let (bytes, ids) = written(record_size, &values);
            assert_eq!(bytes.len() % PAGE, 0);
            assert!(bytes.len() >= 4 * PAGE);
            // what is left of a page after its last record is empty, and the page after begins with a record in use
            let per_page = PAGE / record_size;
            assert!(bytes[per_page * record_size..PAGE].iter().all(|b| *b == 0));
            assert_eq!(bytes[PAGE] & 0x10, 0x10);
            let reader = dynamic::Reader::new(&bytes).unwrap();
            assert_eq!(reader.record_size, record_size);
            for (value, id) in values.iter().zip(&ids) {
                let mut read = Vec::new();
                let records = reader.read_value(*id, &mut read).unwrap();
                assert_eq!(&read, value, "records of {} bytes", record_size);
                let data = record_size - dynamic::HEADER;
                assert_eq!(records as usize, std::cmp::max(1, (value.len() + data - 1) / data));
            }
            assert_eq!(ids[0], 1, "the first record is the store's header");
        }
    }

    #[test]
    fn a_record_is_laid_out_as_neo4j_lays_it_out() {
        // as in a store neo4j-admin wrote: ["OLS.hp"] is 09 00000001 00000006 "OLS.hp", in one record
        let value = b"\x09\x00\x00\x00\x01\x00\x00\x00\x06OLS.hp";
        let (bytes, ids) = written(128, &[value]);
        assert_eq!(&bytes[..4], &[0, 0, 0, 0x80]);
        let record = &bytes[128..256];
        assert_eq!(&record[..8], &[0x10, 0, 0, 0x0f, 0xff, 0xff, 0xff, 0xff]);
        assert_eq!(&record[8..23], value);
        assert!(record[23..].iter().all(|b| *b == 0));
        assert_eq!(ids, vec![1]);
        // over two records of 16 bytes: the first says where the second is, the second that it continues
        let (bytes, _) = written(16, &[value]);
        assert_eq!(&bytes[16..24], &[0x10, 0, 0, 8, 0, 0, 0, 2]);
        assert_eq!(&bytes[32..40], &[0x90, 0, 0, 7, 0xff, 0xff, 0xff, 0xff]);
    }

    #[test]
    fn the_id_that_means_no_record_is_never_given() {
        // a value of three records beginning two before that id
        let mut writer = dynamic::Writer::starting_at(Vec::new(), 16, dynamic::NO_RECORD - 2);
        let first = writer.append(&[7u8; 20]).unwrap();
        assert_eq!(first, dynamic::NO_RECORD - 2);
        assert_eq!(writer.records(), dynamic::NO_RECORD + 2);
        let (bytes, _) = writer.finish().unwrap();
        // records -2, -1, [the id not given, left unused], +1
        assert_eq!(&bytes[..8], &[0x10, 0, 0, 8, 0xff, 0xff, 0xff, 0xfe]);
        // the second points over the unused one: id 0x1_0000_0000, its high bits beside the flags
        assert_eq!(&bytes[16..24], &[0x91, 0, 0, 8, 0, 0, 0, 0]);
        assert!(bytes[32..48].iter().all(|b| *b == 0));
        assert_eq!(&bytes[48..56], &[0x90, 0, 0, 4, 0xff, 0xff, 0xff, 0xff]);
        // and a value that would begin on it begins after it
        let mut writer = dynamic::Writer::starting_at(Vec::new(), 16, dynamic::NO_RECORD);
        assert_eq!(writer.append(b"x").unwrap(), dynamic::NO_RECORD + 1);
    }

    #[test]
    fn a_header_is_read_as_neo4j_writes_it() {
        use dynamic::{header, Header};
        // one record of 15 bytes, the whole of its value
        assert_eq!(header(0x1000_000f, 0xffff_ffff), Header { in_use: true, continues: false, length: 15, next: None });
        // the first of several, and one that follows
        assert_eq!(header(0x1000_0078, 2), Header { in_use: true, continues: false, length: 120, next: Some(2) });
        assert_eq!(header(0x9000_0007, 0xffff_ffff), Header { in_use: true, continues: true, length: 7, next: None });
        // a next record past 2^32: the bits above the second integer are beside the flags
        assert_eq!(header(0x9100_0078, 0), Header { in_use: true, continues: true, length: 120, next: Some(0x1_0000_0000) });
        assert_eq!(header(0x1f00_0078, 0xffff_fffe), Header { in_use: true, continues: false, length: 120, next: Some(0xf_ffff_fffe) });
        // all ones in the second integer is a record like another when there are bits above it
        assert_eq!(header(0x1300_0078, 0xffff_ffff).next, Some(0x3_ffff_ffff));
        // a record not in use
        assert!(!header(0, 0).in_use);
        // and what the writer writes of such ids is read back as them
        let mut writer = dynamic::Writer::starting_at(Vec::new(), 16, 0xf_ffff_fff0);
        writer.append(&[1u8; 20]).unwrap();
        let (bytes, _) = writer.finish().unwrap();
        let read = |n: usize| header(be32(&bytes[n * 16..]), be32(&bytes[n * 16 + 4..]));
        assert_eq!(read(0).next, Some(0xf_ffff_fff1));
        assert_eq!(read(1), Header { in_use: true, continues: true, length: 8, next: Some(0xf_ffff_fff2) });
        assert_eq!(read(2), Header { in_use: true, continues: true, length: 4, next: None });
    }

    #[test]
    fn a_chain_that_goes_round_is_refused_and_not_followed_for_ever() {
        // a value of six records; then its fourth is made to lead back to its second, its third, itself
        let value = [9u8; 48];
        for back_to in [2u32, 3, 4] {
            let (mut bytes, ids) = written(16, &[&value]);
            assert_eq!(ids, vec![1]);
            let fourth = record_offset(4, 16) as usize;
            bytes[fourth + 4..fourth + 8].copy_from_slice(&back_to.to_be_bytes());
            let reader = dynamic::Reader::new(&bytes).unwrap();
            let mut read = Vec::new();
            let refused = reader.read_value(1, &mut read).unwrap_err();
            assert!(refused.0.contains("does not end"), "{}", refused);
            assert!(read.len() < 20 * 8, "it is seen within a few times round");
        }
    }

    #[test]
    fn a_chain_that_is_not_one_is_refused() {
        let (mut bytes, ids) = written(16, &[b"0123456789abcdef"]);
        let reader = dynamic::Reader::new(&bytes).unwrap();
        assert!(reader.read_value(0, &mut Vec::new()).is_err(), "the header is no value");
        assert!(reader.read_value(2, &mut Vec::new()).is_err(), "nor is the middle of one");
        assert!(reader.read_value(100_000, &mut Vec::new()).is_err());
        // the second record points back at the first
        let second = record_offset(ids[0] + 1, 16) as usize;
        bytes[second + 4..second + 8].copy_from_slice(&1u32.to_be_bytes());
        let reader = dynamic::Reader::new(&bytes).unwrap();
        assert!(reader.read_value(ids[0], &mut Vec::new()).is_err());
        // a record not in use
        bytes[16] = 0;
        let reader = dynamic::Reader::new(&bytes).unwrap();
        assert!(reader.read_value(ids[0], &mut Vec::new()).is_err());
    }
}
