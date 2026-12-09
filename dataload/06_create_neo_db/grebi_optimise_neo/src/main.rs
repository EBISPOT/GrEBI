//! Makes the store `neo4j-admin import` wrote smaller, for a database that is
//! only read: each array and each long string is stored once, however many
//! properties have it, and in records of a size that suits what is left.
//!
//!     grebi_optimise_neo --database <neo4j home>/data/databases/neo4j
//!
//! The database must not be running, and must have been stopped cleanly (or
//! never started: straight from the import). Three of its files are written
//! again beside the old ones, which they then replace: the property store,
//! the array store and the string store. Nothing else of the database is
//! touched, and records of the two stores that no property points at any
//! more are not carried over. With `--out` the three are written to another
//! folder and the database is left as it is.
//!
//! The database that results answers every query as before. It must be kept
//! read-only (`server.databases.read_only` in neo4j.conf): see `share` in the
//! library for why.

use std::error::Error;
use std::fs::{self, File};
use std::io::BufWriter;
use std::path::{Path, PathBuf};
use std::time::Instant;

use clap::Parser;
use memmap2::{Advice, Mmap};

use grebi_optimise_neo::share::{bytes_of, share_values, StoreReport, SIZES_COMPARED};
use grebi_optimise_neo::{dynamic, is_aligned_record_format, FormatError, PAGE};

const PROPERTIES: &str = "neostore.propertystore.db";
const ARRAYS: &str = "neostore.propertystore.db.arrays";
const STRINGS: &str = "neostore.propertystore.db.strings";
const STORES: [&str; 3] = [PROPERTIES, ARRAYS, STRINGS];
/// What a file is called until it takes the place of the one it was made from.
const WRITTEN: &str = ".optimised";
/// In the database while the files written are taking the places of the old
/// ones: a run that finds it finishes that, and does nothing else.
const REPLACING: &str = "grebi_optimise_neo.replacing";

#[derive(Parser, Debug)]
#[command(about = "Stores each array and long string of a Neo4j database once. The database is then for reading only.")]
struct Args {
    /// The folder of the database's store files (<neo4j home>/data/databases/<name>), not running
    #[arg(long)]
    database: PathBuf,

    /// The size in bytes of the records of the string and the array store written, 8 of them a header
    #[arg(long, default_value_t = 64)]
    record_size: usize,

    /// Write the three files here and leave the database as it is. (Put in a database by hand, they
    /// need its neostore.propertystore.db.arrays.id and .strings.id files removed.)
    #[arg(long)]
    out: Option<PathBuf>,
}

fn main() {
    let args = Args::parse();
    if let Err(e) = run(&args) {
        eprintln!("ERROR: {}", e);
        std::process::exit(1);
    }
}

fn problem(message: String) -> Box<dyn Error> {
    Box::new(FormatError(message))
}

fn open(path: &Path) -> Result<Mmap, Box<dyn Error>> {
    let file = File::open(path).map_err(|e| problem(format!("{}: {}", path.display(), e)))?;
    if file.metadata()?.len() == 0 {
        return Err(problem(format!("{} is empty", path.display())));
    }
    let map = unsafe { Mmap::map(&file) }.map_err(|e| problem(format!("{}: {}", path.display(), e)))?;
    // read from its beginning to its end, near enough: the import wrote the values in the order of the properties
    let _ = map.advise(Advice::Sequential);
    Ok(map)
}

fn create(path: &Path) -> Result<BufWriter<File>, Box<dyn Error>> {
    let file = File::create(path).map_err(|e| problem(format!("{}: {}", path.display(), e)))?;
    Ok(BufWriter::with_capacity(1 << 20, file))
}

fn sync(path: &Path) -> Result<(), Box<dyn Error>> {
    File::open(path).and_then(|f| f.sync_all()).map_err(|e| problem(format!("{}: {}", path.display(), e)))
}

/// The files written take the places of the ones they were made from. The
/// free-id files of the two stores written anew say which of the old records
/// were free: without them Neo4j makes them again from the stores.
fn replace(database: &Path) -> Result<(), Box<dyn Error>> {
    for store in STORES {
        let written = database.join(format!("{}{}", store, WRITTEN));
        if written.exists() {
            fs::rename(&written, database.join(store))?;
        }
    }
    for store in [ARRAYS, STRINGS] {
        let ids = database.join(format!("{}.id", store));
        if ids.exists() {
            fs::remove_file(&ids)?;
        }
    }
    sync(database)?;
    fs::remove_file(database.join(REPLACING))?;
    sync(database)
}

fn run(args: &Args) -> Result<(), Box<dyn Error>> {
    let database = &args.database;
    if args.record_size <= dynamic::HEADER + 7 || args.record_size > PAGE {
        return Err(problem(format!("records of {} bytes: between 16 and {} are possible", args.record_size, PAGE)));
    }
    let neostore = fs::read(database.join("neostore"))
        .map_err(|e| problem(format!("{}: {} (is this the folder of a database's store files?)", database.join("neostore").display(), e)))?;
    if !is_aligned_record_format(&neostore) {
        return Err(problem(format!("{} is not in the aligned record format, the only one this reads", database.display())));
    }
    if database.join(REPLACING).exists() {
        if args.out.is_some() {
            return Err(problem(format!("{} is half way through an earlier run: run again without --out to finish it", database.display())));
        }
        replace(database)?;
        println!("finished putting in place the files an earlier run wrote");
        return Ok(());
    }

    let properties = open(&database.join(PROPERTIES))?;
    let arrays = open(&database.join(ARRAYS))?;
    let strings = open(&database.join(STRINGS))?;
    let before = [dynamic::Reader::new(&arrays)?.record_size, dynamic::Reader::new(&strings)?.record_size];

    let written_as = |store: &str| match &args.out {
        Some(out) => out.join(store),
        None => database.join(format!("{}{}", store, WRITTEN)),
    };
    if let Some(out) = &args.out {
        fs::create_dir_all(out)?;
        if fs::canonicalize(out)? == fs::canonicalize(database)? {
            return Err(problem("--out is the database itself: leave it out to replace the database's files".to_string()));
        }
    }
    let (started, whole) = (Instant::now(), properties.len() as u64);
    let report = share_values(
        &properties, &arrays, &strings, args.record_size,
        create(&written_as(PROPERTIES))?, create(&written_as(ARRAYS))?, create(&written_as(STRINGS))?,
        // a store of a terabyte takes a while: say every 16 GB of the property store that it is going
        |read, with_values, values| {
            if read % (16 << 30) == 0 {
                eprintln!("{} of {} GB of the property store read in {}s: {} arrays and strings, {} values among them",
                    read >> 30, whole >> 30, started.elapsed().as_secs(), commas(with_values), commas(values));
            }
        },
    )?;
    for store in STORES {
        sync(&written_as(store))?;
    }

    println!("{}: {} properties in {} records", PROPERTIES, commas(report.properties), commas(report.property_records));
    describe(ARRAYS, &report.arrays, arrays.len() as u64, before[0], args.record_size);
    describe(STRINGS, &report.strings, strings.len() as u64, before[1], args.record_size);

    if args.out.is_none() {
        drop((properties, arrays, strings));
        File::create(database.join(REPLACING))?.sync_all()?;
        sync(database)?;
        replace(database)?;
    }
    Ok(())
}

fn describe(store: &str, report: &StoreReport, bytes_before: u64, record_before: usize, record_size: usize) {
    println!("{}: {} properties, {} values among them", store, commas(report.properties), commas(report.values));
    println!("    was {} MB: {} records of {} bytes held them", megabytes(bytes_before), commas(report.records_read), record_before);
    println!("    now {} MB: {} records of {} bytes, {} bytes of values", megabytes(report.bytes), commas(report.records - 1), record_size, commas(report.bytes_of_values));
    let compared: Vec<String> = SIZES_COMPARED.iter().zip(&report.records_at)
        .map(|(size, records)| format!("{}: {}", size, megabytes(bytes_of(records + 1, *size))))
        .collect();
    println!("    in records of other sizes (MB): {}", compared.join(", "));
}

fn megabytes(bytes: u64) -> String {
    format!("{}.{}", commas(bytes / 1_000_000), bytes % 1_000_000 / 100_000)
}

fn commas(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i) % 3 == 0 {
            out.push(',');
        }
        out.push(c);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_are_written_to_be_read() {
        assert_eq!(commas(0), "0");
        assert_eq!(commas(999), "999");
        assert_eq!(commas(1000), "1,000");
        assert_eq!(commas(1_234_567), "1,234,567");
        assert_eq!(megabytes(1_406_337_024), "1,406.3");
        assert_eq!(megabytes(8192), "0.0");
    }
}
