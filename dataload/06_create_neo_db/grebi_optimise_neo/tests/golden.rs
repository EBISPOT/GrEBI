use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use grebi_golden::GoldenCase;
use grebi_optimise_neo::{dynamic, property, PAGE};

const BIN: &str = env!("CARGO_BIN_EXE_grebi_optimise_neo");
const PROPERTIES: &str = "neostore.propertystore.db";
const ARRAYS: &str = "neostore.propertystore.db.arrays";
const STRINGS: &str = "neostore.propertystore.db.strings";

// Each case's `store` is four files of a database that `neo4j-admin database
// import full` of Neo4j 2026.05.0 made, taken before Neo4j was started on it:
// the three this binary reads, and `neostore`, which names the record format.

fn optimises(case: &str) {
    GoldenCase::new(BIN, format!("tests/golden/{}", case))
        .args(["--database", "$CASE/store", "--out", "."])
        .output(PROPERTIES).output(ARRAYS).output(STRINGS)
        .stdout("stdout.txt")
        .run();
}

/// The store of the test_clique_merge subgraph, from the CSVs recorded for
/// grebi_make_neo_csv and grebi_make_neo_ids_csv: GrEBI's own shape, every
/// property but a few an array of strings.
#[test]
fn stores_each_value_of_a_grebi_store_once() {
    optimises("test_clique_merge");
    same_values("test_clique_merge");
}

/// A store of the CSVs in the case's `csv`: booleans, longs that fit their
/// first block and that do not, doubles, short and long strings in several
/// encodings, short arrays of numbers and long ones, so that the properties
/// around the strings and the arrays take one to four blocks, and values run
/// over many records.
#[test]
fn passes_over_properties_of_many_kinds() {
    optimises("property_types");
    same_values("property_types");
}

struct Store {
    properties: Vec<u8>,
    arrays: Vec<u8>,
    strings: Vec<u8>,
}

fn store(folder: &Path) -> Store {
    let read = |name: &str| fs::read(folder.join(name)).unwrap_or_else(|e| panic!("{}: {}", folder.join(name).display(), e));
    Store { properties: read(PROPERTIES), arrays: read(ARRAYS), strings: read(STRINGS) }
}

/// What the recorded output is for: every property has the value it had, read
/// as Neo4j reads it, and nothing else of a property record differs; and no
/// value is there twice.
fn same_values(case: &str) {
    let case = PathBuf::from(format!("tests/golden/{}", case));
    let (before, after) = (store(&case.join("store")), store(&case));
    assert_eq!(before.properties.len(), after.properties.len());
    let (before, after) = (&before, &after);
    let (arrays_before, strings_before) = (dynamic::Reader::new(&before.arrays).unwrap(), dynamic::Reader::new(&before.strings).unwrap());
    let (arrays_after, strings_after) = (dynamic::Reader::new(&after.arrays).unwrap(), dynamic::Reader::new(&after.strings).unwrap());
    let mut values = [std::collections::BTreeMap::new(), std::collections::BTreeMap::new()];
    let mut compared = 0;
    for page in 0..before.properties.len() / PAGE {
        for record in 0..property::PER_PAGE {
            let at = page * PAGE + record * property::RECORD;
            assert_eq!(before.properties[at..at + property::FIRST_BLOCK], after.properties[at..at + property::FIRST_BLOCK]);
            let block = |s: &Store, n: usize| {
                let at = at + property::FIRST_BLOCK + n * 8;
                u64::from_be_bytes(s.properties[at..at + 8].try_into().unwrap())
            };
            let mut n = 0;
            while n < property::BLOCKS && property::type_of(block(before, n)) != 0 {
                let (was, is) = (block(before, n), block(after, n));
                let kind = property::type_of(was);
                let used = property::blocks_used(was).unwrap();
                if kind == property::ARRAY || kind == property::STRING {
                    assert_eq!(was & 0x0FFF_FFFF, is & 0x0FFF_FFFF, "the key and the type of a property");
                    let (from, to, which) = if kind == property::ARRAY { (&arrays_before, &arrays_after, 0) } else { (&strings_before, &strings_after, 1) };
                    let (mut old, mut new) = (Vec::new(), Vec::new());
                    from.read_value(property::dynamic_id(was), &mut old).unwrap();
                    to.read_value(property::dynamic_id(is), &mut new).unwrap();
                    assert_eq!(old, new, "the value of a property in record {}", page * property::PER_PAGE + record);
                    let first = values[which].entry(new).or_insert(property::dynamic_id(is));
                    assert_eq!(*first, property::dynamic_id(is), "a value is in one place");
                    compared += 1;
                } else {
                    for i in 0..used {
                        assert_eq!(block(before, n + i), block(after, n + i));
                    }
                }
                n += used;
            }
            // and what follows the record's last property is as it was
            for i in n..property::BLOCKS {
                assert_eq!(block(before, i), block(after, i));
            }
        }
    }
    assert!(compared > 0);
    assert_eq!(arrays_after.record_size, 64);
    assert_eq!(strings_after.record_size, 64);
}

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("grebi_optimise_neo_{}_{}", std::process::id(), name));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn copy_of_store(case: &str, name: &str) -> PathBuf {
    let dir = scratch(name);
    for entry in fs::read_dir(format!("tests/golden/{}/store", case)).unwrap() {
        let entry = entry.unwrap();
        fs::copy(entry.path(), dir.join(entry.file_name())).unwrap();
    }
    // the files of free ids that the import leaves beside each store
    for store in [PROPERTIES, ARRAYS, STRINGS] {
        fs::write(dir.join(format!("{}.id", store)), b"ids").unwrap();
    }
    dir
}

fn names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
    names.sort();
    names
}

fn is_as_recorded(dir: &Path, case: &str) {
    for store in [PROPERTIES, ARRAYS, STRINGS] {
        assert!(fs::read(dir.join(store)).unwrap() == fs::read(format!("tests/golden/{}/{}", case, store)).unwrap(), "{} is not as recorded", store);
    }
    // the two stores written anew have lost their files of free ids, which Neo4j makes again; nothing is left over
    assert_eq!(names(dir), vec!["neostore", PROPERTIES, ARRAYS, "neostore.propertystore.db.id", STRINGS]);
}

/// Without --out the database's own files are replaced.
#[test]
fn replaces_the_files_of_the_database() {
    let dir = copy_of_store("property_types", "in_place");
    let run = Command::new(BIN).args(["--database", dir.to_str().unwrap()]).output().unwrap();
    assert!(run.status.success(), "{}", String::from_utf8_lossy(&run.stderr));
    is_as_recorded(&dir, "property_types");
    // and on what it wrote it finds nothing more to do
    let again = Command::new(BIN).args(["--database", dir.to_str().unwrap()]).output().unwrap();
    assert!(again.status.success(), "{}", String::from_utf8_lossy(&again.stderr));
    is_as_recorded(&dir, "property_types");
    let _ = fs::remove_dir_all(&dir);
}

/// A run that was stopped while its files were taking the places of the old
/// ones left a database of old and new: the next run finishes it.
#[test]
fn finishes_a_replacement_that_was_interrupted() {
    let dir = copy_of_store("property_types", "interrupted");
    // the property store is in place; the other two are still beside the old ones
    fs::copy(format!("tests/golden/property_types/{}", PROPERTIES), dir.join(PROPERTIES)).unwrap();
    for store in [ARRAYS, STRINGS] {
        fs::copy(format!("tests/golden/property_types/{}", store), dir.join(format!("{}.optimised", store))).unwrap();
    }
    fs::write(dir.join("grebi_optimise_neo.replacing"), b"").unwrap();
    let run = Command::new(BIN).args(["--database", dir.to_str().unwrap()]).output().unwrap();
    assert!(run.status.success(), "{}", String::from_utf8_lossy(&run.stderr));
    is_as_recorded(&dir, "property_types");
    let _ = fs::remove_dir_all(&dir);
}

/// Files left by a run that was stopped before it had written them all are written again.
#[test]
fn writes_over_what_an_unfinished_run_left() {
    let dir = copy_of_store("property_types", "unfinished");
    fs::write(dir.join(format!("{}.optimised", ARRAYS)), b"half of an array store").unwrap();
    let run = Command::new(BIN).args(["--database", dir.to_str().unwrap()]).output().unwrap();
    assert!(run.status.success(), "{}", String::from_utf8_lossy(&run.stderr));
    is_as_recorded(&dir, "property_types");
    let _ = fs::remove_dir_all(&dir);
}

/// A database in another record format is left alone: here the case's
/// `neostore` names the standard format where a real one names the aligned.
#[test]
fn refuses_a_store_in_another_format() {
    let dir = scratch("refused");
    let run = Command::new(BIN).args(["--database", "tests/golden/not_aligned/store", "--out", dir.to_str().unwrap()]).output().unwrap();
    assert!(!run.status.success());
    assert!(String::from_utf8_lossy(&run.stderr).contains("not in the aligned record format"), "{}", String::from_utf8_lossy(&run.stderr));
    assert!(names(&dir).is_empty());
    let _ = fs::remove_dir_all(&dir);
}

/// Nor is a record size that no store could have.
#[test]
fn refuses_records_too_small_to_hold_anything() {
    let dir = copy_of_store("property_types", "record_size");
    let before = names(&dir);
    let run = Command::new(BIN).args(["--database", dir.to_str().unwrap(), "--record-size", "8"]).output().unwrap();
    assert!(!run.status.success());
    assert_eq!(names(&dir), before);
    let _ = fs::remove_dir_all(&dir);
}
