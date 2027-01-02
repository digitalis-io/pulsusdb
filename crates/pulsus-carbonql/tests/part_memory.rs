//! Issue #1146: a small file cannot take more memory than is allowed for its
//! rows, however much it unfolds to.
//!
//! A binary of its own, for its counting `#[global_allocator]`.

use std::alloc::{GlobalAlloc, Layout, System};
use std::fs::File;
use std::io::Write;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use bytes::Bytes;
use flate2::Compression;
use flate2::write::GzEncoder;
use pulsus_carbonql::amounts::{Publishes, ScopesIn};
use pulsus_carbonql::reader::{Plan, read_part};
use pulsus_carbonql::terms::Month;
use pulsus_delivery::part::{LineSink, SinkError};

/// What is allocated now, and the most since [`peak_of`] began.
static HELD: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

struct Counting;

// SAFETY: every call goes to the system allocator as it came; beside it only
// two counters change, which allocates nothing.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let bytes = layout.size();
        PEAK.fetch_max(HELD.fetch_add(bytes, Relaxed) + bytes, Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, memory: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(memory, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

const MIB: usize = 1 << 20;

/// What `run` answers, and the most it had allocated, in MiB.
fn peak_of<Answer>(run: impl FnOnce() -> Answer) -> (Answer, usize) {
    let before = HELD.load(Relaxed);
    PEAK.store(before, Relaxed);
    let answer = run();
    (answer, (PEAK.load(Relaxed) - before) / MIB)
}

/// Takes everything and keeps nothing.
struct Nowhere;

impl LineSink for Nowhere {
    fn chunk(&mut self, _bytes: Bytes) -> Result<(), SinkError> {
        Ok(())
    }

    fn insert_ends(&mut self, _first_row: u64, _digests: Vec<u8>) -> Result<(), SinkError> {
        Ok(())
    }

    fn break_off(&mut self) -> Result<(), SinkError> {
        Ok(())
    }

    fn is_wanted(&self) -> Result<(), SinkError> {
        Ok(())
    }
}

/// The faults of a part of `rows` rows, of more than two the first and how
/// many there are, and the MiB its reading took.
fn read(file: &[u8], rows: u64) -> (Vec<String>, usize) {
    let path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("part-memory-{}", std::process::id()));
    std::fs::write(&path, file).expect("the file is written");
    let opened = File::open(&path).expect("the file");
    std::fs::remove_file(&path).expect("its name is removed");
    let plan = Plan {
        tenant: "t1".to_owned(),
        batch_id: (1, 2),
        provider: "gcp".to_owned(),
        account: "GB-1".to_owned(),
        month_name: "2026-11".to_owned(),
        month: Month::parse("2026-11").expect("a month"),
        method_version: None,
        row_key: vec!["place".to_owned()],
        publishes: Publishes {
            bases: vec!["market".to_owned()],
            scopes_in: ScopesIn::OneRow,
        },
        first_row: 1,
        row_count: rows,
        stores_lines: true,
    };
    let (summary, peak) = peak_of(|| read_part(opened, &plan, &mut Nowhere));
    let faults = summary.expect("the sink takes everything").faults;
    let total = faults.total;
    let named = faults.rows().into_iter();
    let named = named.map(|(row, column, check)| format!("{row} {column} {check}"));
    let mut named: Vec<String> = named.collect();
    if named.len() > 2 {
        named.truncate(1);
        named.push(format!("{total} in all"));
    }
    (named, peak)
}

/// `text` as a gzip member. Members one after the other are one file, so what
/// is sent often is zipped once.
fn zipped(text: &[u8]) -> Vec<u8> {
    let mut writer = GzEncoder::new(Vec::new(), Compression::fast());
    writer.write_all(text).expect("zipped");
    writer.finish().expect("zipped")
}

/// These rows with `more`, each with `filler`, zipped, before its `mark`.
fn rows_with(rows: Range<usize>, more: &str, filler: &[u8], mark: &str) -> Vec<u8> {
    let of_row = |number| {
        let row = row(number, more);
        let text = String::from_utf8(row).expect("UTF-8");
        let (before, after) = text.split_once(mark).expect("its mark");
        let rest = [mark, after].concat();
        [
            zipped(before.as_bytes()),
            filler.to_vec(),
            zipped(rest.as_bytes()),
        ]
        .concat()
    };
    rows.flat_map(of_row).collect()
}

/// A row without a fault; its place has the number `row`, and `more` stands
/// behind it.
fn row(row: usize, more: &str) -> Vec<u8> {
    let amounts =
        r#"[{"measure":"emissions","scope":"1","basis":"both","value":"1","unit":"kgCO2e"}]"#;
    let line = format!(
        r#"{{"provider":"gcp","billing_account_id":"GB-1","place_level":"region","place":"p{row:09}","period_start":"2026-11-01","period_end":"2026-12-01","amounts":{amounts},"delivered":{{}}{more}}}"#
    );
    (line + "\n").into_bytes()
}

/// T8.
#[test]
fn a_small_file_takes_little() {
    let (_, empty) = read(&zipped(b""), 0);
    let mut seen = Vec::new();
    let mut check = |case: &str, file: Vec<u8>, rows: u64, faults: &[&str]| {
        let sent = file.len() / 1024;
        let (found, peak) = read(&file, rows);
        eprintln!("{case}: {sent} KiB sent, {peak} MiB taken, {found:?}");
        if found != faults || peak > empty + 64 {
            seen.push(format!("{case}: {peak} MiB, {found:?}"));
        }
    };

    let spaces = zipped(&vec![b' '; MIB]).repeat(100);
    check("100 MiB of spaces", spaces, 1, &["0  too_large"]);

    // As many rows as the create says, and then 2 GiB more.
    let rows =
        |rows: Range<usize>| -> Vec<u8> { rows.flat_map(|number| row(number, "")).collect() };
    let more = zipped(&rows(0..4_096)).repeat((2 << 30) / rows(0..4_096).len() + 1);
    let file = [zipped(&rows(0..100_000)), more].concat();
    check("2 GiB of short rows", file, 100_000, &["0  row_count"]);

    // Without a fault for 100 rows; a row after one is read and not hashed.
    let called = r#","sub_account_name":"x""#;
    let text = zipped(&vec![b'x'; MIB - row(0, called).len()]);
    let long = rows_with(0..100, called, &text, r#"x""#);
    let faulty = zipped(&row(100, r#","other":1"#));
    let more = rows_with(101..1_100, called, &text, r#"x""#);
    check(
        "rows of 1 MiB",
        [long, faulty, more].concat(),
        1_100,
        &["0  too_large", "101 other unknown_field"],
    );

    let name = zipped(&vec![b'x'; MIB - 1024]);
    let named = rows_with(0..1_000, r#","x":1"#, &name, r#"x":1"#);
    check(
        "1,000 names of nearly 1 MiB",
        named,
        1_000,
        &[
            &*format!("1 {} unknown_field", "x".repeat(100)),
            "1000 in all",
        ],
    );

    assert!(seen.is_empty(), "{seen:#?}");
}
