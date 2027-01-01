//! Issue #1043: a part's file cannot take more memory than is allowed for
//! its lines, however small the file is and whatever it says of itself.
//!
//! A binary of its own, for its counting `#[global_allocator]`.

use std::alloc::{GlobalAlloc, Layout, System};
use std::fs::File;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use bytes::Bytes;
use parquet::basic::{Compression, Encoding};
use parquet::data_type::{ByteArray, ByteArrayType, Int64Type};
use parquet::file::metadata::{
    ColumnChunkMetaData, ParquetMetaData, ParquetMetaDataReader, ParquetMetaDataWriter,
};
use parquet::file::properties::{WriterProperties, WriterPropertiesBuilder};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use pulsus_costql::focus::Version;
use pulsus_costql::part::reader::{LineSink, Plan, SinkError, read_part};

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

/// The first fault of a part of `lines` lines, how many faults there are if
/// they are more, and the MiB its reading took.
fn read(file: &[u8], lines: usize) -> (Vec<String>, usize) {
    let path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("part-memory-{}", std::process::id()));
    std::fs::write(&path, file).expect("the file is written");
    let opened = File::open(&path).expect("the file");
    std::fs::remove_file(&path).expect("its name is removed");
    let plan = Plan {
        tenant: "t1".to_owned(),
        source_id: "gcp-main".to_owned(),
        batch_id: (1, 2),
        focus_version: Version::V1_5,
        unsupplied: Vec::new(),
        resource_id: None,
        first_row: 1,
        row_count: lines as u64,
        stores_lines: true,
    };
    let (summary, peak) = peak_of(|| read_part(opened, &plan, &mut Nowhere));
    let faults = summary.expect("the sink takes everything").faults;
    let more = (faults.total > 1).then(|| format!("{} in all", faults.total));
    let first = faults.rows().into_iter().next();
    let first = first.map(|(row, column, check)| format!("{row} {column} {check}"));
    (first.into_iter().chain(more).collect(), peak)
}

fn snappy() -> WriterPropertiesBuilder {
    WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_dictionary_page_size_limit(64 * MIB)
}

/// A file of `lines` lines: the two times each line has, and `columns` of
/// text. The first line has no `BillingPeriodStart` if `is_faulty`: then the
/// file is read to its end, and no line is hashed or encoded.
fn file(
    lines: usize,
    is_faulty: bool,
    columns: &[(&str, &dyn Fn(usize) -> ByteArray)],
    properties: WriterPropertiesBuilder,
) -> Vec<u8> {
    let mut fields = String::new();
    for name in ["BillingPeriodStart", "ChargePeriodStart"] {
        fields += &format!("optional int64 {name} (TIMESTAMP(MICROS,true)); ");
    }
    for (name, _) in columns {
        let kind = if *name == "BilledCost" {
            "DECIMAL(38,0)"
        } else {
            "STRING"
        };
        fields += &format!("optional binary {name} ({kind}); ");
    }
    let schema = parse_message_type(&format!("message part {{ {fields} }}")).expect("a schema");
    let mut out = Vec::new();
    let mut writer =
        SerializedFileWriter::new(&mut out, Arc::new(schema), Arc::new(properties.build()))
            .expect("a writer");
    let mut group = writer.next_row_group().expect("a row group");
    for is_first in [true, false] {
        let mut levels = vec![1; lines];
        if is_first && is_faulty {
            levels[0] = 0;
        }
        let values =
            vec![1_794_736_800_000_000; levels.iter().filter(|level| **level == 1).count()];
        let mut column = group.next_column().expect("no error").expect("a column");
        column
            .typed::<Int64Type>()
            .write_batch(&values, Some(&levels), None)
            .expect("the times");
        column.close().expect("the column ends");
    }
    for (_, text) in columns {
        let mut column = group.next_column().expect("no error").expect("a column");
        for line in 0..lines {
            column
                .typed::<ByteArrayType>()
                .write_batch(&[text(line)], Some(&[1]), None)
                .expect("the text");
        }
        column.close().expect("the column ends");
    }
    group.close().expect("the row group ends");
    writer.close().expect("the file ends");
    out
}

/// `file` with the last column's chunk replaced by `pages`, and a footer
/// that says so.
fn with_last_chunk(file: &[u8], pages: &[u8]) -> Vec<u8> {
    let metadata: ParquetMetaData = ParquetMetaDataReader::new()
        .parse_and_finish(&Bytes::copy_from_slice(file))
        .expect("a footer");
    let length = u32::from_le_bytes(file[file.len() - 8..][..4].try_into().expect("four bytes"));
    let mut out = file[..file.len() - 8 - length as usize].to_vec();
    let begins = out.len() as i64;
    out.extend_from_slice(pages);
    let group = metadata.row_group(0).clone();
    let mut columns: Vec<ColumnChunkMetaData> = group.columns().to_vec();
    let last = columns.pop().expect("a column").into_builder();
    let last = last
        .set_dictionary_page_offset(None)
        .set_data_page_offset(begins)
        .set_total_compressed_size(pages.len() as i64)
        .build();
    columns.push(last.expect("a column chunk"));
    let group = group.into_builder().set_column_metadata(columns).build();
    let metadata = metadata
        .into_builder()
        .set_row_groups(vec![group.expect("a row group")])
        .build();
    ParquetMetaDataWriter::new(&mut out, &metadata)
        .finish()
        .expect("the footer");
    out
}

/// `file`, and a footer that names its one row group `count` times.
fn with_row_groups(file: &[u8], count: usize) -> Vec<u8> {
    let metadata: ParquetMetaData = ParquetMetaDataReader::new()
        .parse_and_finish(&Bytes::copy_from_slice(file))
        .expect("a footer");
    let group = metadata.row_group(0).clone();
    let columns = group.columns().iter().map(|column| {
        ColumnChunkMetaData::builder(column.column_descr_ptr())
            .set_data_page_offset(4)
            .set_compression(column.compression())
            .build()
            .expect("a column chunk")
    });
    let columns = columns.collect();
    let group = group
        .into_builder()
        .set_num_rows(0)
        .set_column_metadata(columns);
    let group = group.build().expect("a row group");
    let metadata = metadata
        .into_builder()
        .set_row_groups(vec![group; count])
        .build();
    let mut out = file.to_vec();
    ParquetMetaDataWriter::new(&mut out, &metadata)
        .finish()
        .expect("the footer");
    out
}

/// A page's header, in Thrift's compact form: its kind, its size unfolded
/// and as it is, and the fields of its kind.
fn header(kind: i64, unfolded: i64, sent: i64, field: u8, fields: &[i64]) -> Vec<u8> {
    fn number(out: &mut Vec<u8>, value: i64) {
        let mut rest = (value << 1) as u64;
        out.push(0x15);
        while rest >= 0x80 {
            out.push(rest as u8 | 0x80);
            rest >>= 7;
        }
        out.push(rest as u8);
    }
    let mut out = Vec::new();
    for value in [kind, unfolded, sent] {
        number(&mut out, value);
    }
    out.push((field - 3) << 4 | 0x0c);
    for value in fields {
        number(&mut out, *value);
    }
    out.extend_from_slice(&[0, 0]);
    out
}

#[test]
fn memory_of_a_file() {
    let of = |bytes: usize| {
        let text = ByteArray::from(vec![b'1'; bytes]);
        move |_: usize| text.clone()
    };
    let mut seen = Vec::new();
    let mut check = |case: &str, file: Vec<u8>, lines: usize, faults: &[&str], at_most: usize| {
        let sent = file.len() / 1024;
        let (found, peak) = read(&file, lines);
        eprintln!("{case}: {sent} KiB sent, {peak} MiB taken, {found:?}");
        if found != faults || peak > at_most {
            seen.push(format!("{case}: {peak} MiB, {found:?}"));
        }
    };
    let not_null = ["1 BillingPeriodStart not_null"];
    let too_large = ["0  too_large"];
    let format = ["0  format"];

    let one = of(MIB / 4);
    let two: [(&str, &dyn Fn(usize) -> ByteArray); 2] = [("x_a", &one), ("x_b", &one)];
    check(
        "a value of 256 KiB on each of 1,024 lines",
        file(1024, true, &two, snappy()),
        1024,
        &not_null,
        32,
    );

    let small = of(8);
    let plain = file(1024, true, &[("x_a", &small)], snappy());
    let two_gib = i64::from(i32::MAX);
    let page = header(0, two_gib, 4, 5, &[1024, 0, 3, 3]);
    check(
        "a page that says 2 GiB",
        with_last_chunk(&plain, &[page, vec![1, 0, 0, 0]].concat()),
        1024,
        &too_large,
        16,
    );

    let size = 260 * MIB;
    let page = header(0, 4, size as i64, 5, &[1024, 0, 3, 3]);
    check(
        "a page of 260 MiB",
        with_last_chunk(&plain, &[page, vec![0; size]].concat()),
        1024,
        &too_large,
        16,
    );

    let names: Vec<String> = (0..8).map(|i| format!("x_{i}")).collect();
    let columns: Vec<(&str, &dyn Fn(usize) -> ByteArray)> = names
        .iter()
        .map(|name| (name.as_str(), &small as _))
        .collect();
    check(
        "a footer of 32,000 row groups",
        with_row_groups(&file(1, false, &columns, snappy()), 32_000),
        0,
        &[],
        256,
    );

    // 1,024 levels of 1; then the lengths of 2^28 texts, in blocks of 128.
    let levels = [3, 0, 0, 0, 0x80, 0x10, 1];
    let many = [0x80, 0x80, 0x80, 0x80, 1];
    let lengths = [&levels[..], &[0x80, 1, 1], &many, &[0, 0, 0]].concat();
    let size = lengths.len() as i64;
    let page = header(0, size, size, 5, &[1024, 6, 3, 3]);
    let plain = file(
        1024,
        true,
        &[("x_a", &small)],
        snappy().set_compression(Compression::UNCOMPRESSED),
    );
    check(
        "a page that says 268,435,456 texts",
        with_last_chunk(&plain, &[page, lengths].concat()),
        1024,
        &too_large,
        16,
    );

    // The same where the levels stand without their length, as they may in
    // pages of version 1: 1,024 bits. Read as a length, the first of them
    // lead to a list of none.
    let mut levels = vec![0; 128];
    levels[..8].copy_from_slice(&[0, 0, 0, 0, 0x80, 1, 1, 0]);
    let lengths = [&levels[..], &[0x80, 1, 1], &many, &[0, 0, 0]].concat();
    let size = lengths.len() as i64;
    let page = header(0, size, size, 5, &[1024, 6, 4, 3]);
    check(
        "a page that says 268,435,456 texts behind levels of 1,024 bits",
        with_last_chunk(&plain, &[page, lengths].concat()),
        1024,
        &too_large,
        16,
    );

    // A list of parts of the schema, and there is none.
    let footer = [&[0x15, 2, 0x19, 0xfc][..], &[0x80, 0x80, 0x80, 8]].concat();
    let length = (footer.len() as u32).to_le_bytes();
    check(
        "a footer that says 16,777,216 columns",
        [b"PAR1", &footer[..], &length, b"PAR1"].concat(),
        1,
        &format,
        1,
    );

    let delta = ["x_a", "x_b"].into_iter().fold(
        snappy().set_dictionary_enabled(false),
        |properties, name| properties.set_column_encoding(name.into(), Encoding::DELTA_BYTE_ARRAY),
    );
    let many = 1 << 27;
    let dictionary = [header(2, 8, 8, 7, &[many, 0]), vec![0; 8]].concat();
    let times = file(
        1024,
        true,
        &[],
        snappy().set_compression(Compression::UNCOMPRESSED),
    );
    check(
        "a dictionary that says 134,217,728 numbers",
        with_last_chunk(&times, &dictionary),
        1024,
        &too_large,
        16,
    );

    check(
        "text written as its difference",
        file(200, true, &two, delta),
        200,
        &too_large,
        32,
    );

    let page_of_text = of(MIB);
    let pages = snappy().set_dictionary_enabled(false);
    check(
        "270 pages of 1 MiB",
        file(270, true, &[("x_a", &page_of_text)], pages),
        270,
        &too_large,
        256,
    );

    let currency = |line: usize| ByteArray::from(format!("{line:0100}").into_bytes());
    check(
        "200,000 currencies",
        file(200_000, false, &[("BillingCurrency", &currency)], snappy()),
        200_000,
        &["1001 BillingCurrency too_large", "199000 in all"],
        64,
    );

    let names: Vec<String> = (0..20_000).map(|i| format!("x_{i}")).collect();
    let wide: Vec<(&str, &dyn Fn(usize) -> ByteArray)> = names
        .iter()
        .map(|name| (name.as_str(), &small as _))
        .collect();
    check(
        "20,000 columns",
        file(1, false, &wide, snappy()),
        1,
        &too_large,
        300,
    );

    let line = of(40 * MIB);
    check(
        "a line of 40 MiB",
        file(1, false, &[("x_a", &line)], snappy()),
        1,
        &["1  too_large"],
        128,
    );

    // Each becomes six in the text whose digest is the line's.
    let controls = ByteArray::from(vec![1; 32 * MIB]);
    let controls = move |_: usize| controls.clone();
    check(
        "a line of 32 MiB of control characters",
        file(1, false, &[("x_a", &controls)], snappy()),
        1,
        &[],
        512,
    );

    check(
        "a long number on each line",
        file(1024, true, &[("BilledCost", &one)], snappy()),
        1024,
        &format,
        32,
    );

    assert!(seen.is_empty(), "{seen:#?}");
}
