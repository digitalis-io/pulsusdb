//! Small Parquet files, and what the tests of this folder read from them.

use std::fs::File;
use std::io::{Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use parquet::basic::Compression;
use parquet::data_type::{
    ByteArray, ByteArrayType, DoubleType, FixedLenByteArray, FixedLenByteArrayType, Int64Type,
};
use parquet::file::metadata::{
    FileMetaData, ParquetMetaData, ParquetMetaDataReader, ParquetMetaDataWriter,
};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;

use super::cell::Cells;
use super::check::Faults;
use super::columns::{Target, targets};
use super::line::Delivered;
use super::reader::{LineSink, PartSummary, Plan, SinkError, read_part};
use crate::focus::Version;

/// 1 November 2026 and 15 November 2026, 10:00.
pub(super) const NOVEMBER: i64 = 1_793_491_200;
pub(super) const CHARGED: i64 = 1_794_736_800;

/// The values of one column; `None` is a null.
#[derive(Clone)]
pub(super) enum Written {
    Text(Vec<Option<Vec<u8>>>),
    Fixed(Vec<Option<Vec<u8>>>),
    Int64(Vec<Option<i64>>),
    Double(Vec<Option<f64>>),
}

pub(super) fn texts(values: &[Option<&str>]) -> Written {
    Written::Text(
        values
            .iter()
            .map(|text| text.map(|text| text.as_bytes().to_vec()))
            .collect(),
    )
}

/// A column as a Parquet message declares it, without its repetition.
pub(super) type Column<'a> = (&'a str, Written);

/// A file of these columns, all optional.
pub(super) fn file(columns: &[Column<'_>]) -> File {
    file_with(columns, WriterProperties::builder().build())
}

pub(super) fn compressed(columns: &[Column<'_>], compression: Compression) -> File {
    let properties = WriterProperties::builder().set_compression(compression);
    file_with(columns, properties.build())
}

pub(super) fn file_with(columns: &[Column<'_>], properties: WriterProperties) -> File {
    let fields: Vec<String> = columns
        .iter()
        .map(|(declared, _)| match declared.strip_prefix("repeated ") {
            Some(declared) => format!("repeated {declared};"),
            None => format!("optional {declared};"),
        })
        .collect();
    let schema = parse_message_type(&format!("message part {{ {} }}", fields.join(" ")))
        .expect("the columns are declared as Parquet declares them");
    let mut file = temporary();
    let mut writer = SerializedFileWriter::new(&mut file, Arc::new(schema), Arc::new(properties))
        .expect("a writer");
    let mut group = writer.next_row_group().expect("a row group");
    for (declared, written) in columns {
        let mut column = group.next_column().expect("no error").expect("a column");
        macro_rules! write {
            ($type:ty, $values:expr, $of:expr) => {{
                let levels: Vec<i16> = $values.iter().map(|one| one.is_some().into()).collect();
                let values: Vec<_> = $values.iter().flatten().map($of).collect();
                let repeats = vec![0; levels.len()];
                let repeats = declared.starts_with("repeated ").then_some(&repeats[..]);
                column
                    .typed::<$type>()
                    .write_batch(&values, Some(&levels), repeats)
                    .expect("the values are written");
            }};
        }
        match written {
            Written::Text(values) => {
                write!(ByteArrayType, values, |text| ByteArray::from(text.clone()))
            }
            Written::Fixed(values) => write!(FixedLenByteArrayType, values, |bytes| {
                FixedLenByteArray::from(bytes.clone())
            }),
            Written::Int64(values) => write!(Int64Type, values, |number| *number),
            Written::Double(values) => write!(DoubleType, values, |number| *number),
        }
        column.close().expect("the column ends");
    }
    group.close().expect("the row group ends");
    writer.close().expect("the file ends");
    file.rewind().expect("the file is read from its start");
    file
}

/// The two columns every line has to have, for `lines` lines.
pub(super) fn needed(lines: usize) -> Vec<Column<'static>> {
    vec![
        (
            "int64 BillingPeriodStart (TIMESTAMP(MICROS,true))",
            Written::Int64(vec![Some(NOVEMBER * 1_000_000); lines]),
        ),
        (
            "int64 ChargePeriodStart (TIMESTAMP(MICROS,true))",
            Written::Int64(vec![Some(CHARGED * 1_000_000); lines]),
        ),
    ]
}

/// A file of `needed` and these columns.
pub(super) fn lines_with(lines: usize, columns: &[Column<'_>]) -> File {
    file(&[needed(lines), columns.to_vec()].concat())
}

pub(super) fn bytes_file(bytes: &[u8]) -> File {
    let mut file = temporary();
    file.write_all(bytes).expect("the file is written");
    file.rewind().expect("the file is read from its start");
    file
}

/// The Parquet file `whole` of one row group, with a footer that says it
/// has `lines` lines.
pub(super) fn declaring(whole: &[u8], lines: u64) -> Vec<u8> {
    let bytes = Bytes::copy_from_slice(whole);
    let metadata = ParquetMetaDataReader::new().parse_and_finish(&bytes);
    let metadata = metadata.expect("a footer");
    let group = metadata.row_group(0).clone().into_builder();
    let group = group.set_num_rows(lines as i64).build().expect("a group");
    let file = metadata.file_metadata();
    let said = FileMetaData::new(
        file.version(),
        lines as i64,
        None,
        None,
        file.schema_descr_ptr(),
        None,
    );
    let said = ParquetMetaData::new(said, vec![group]);
    let (rest, _) = whole.split_last_chunk::<8>().expect("a footer");
    let length = u32::from_le_bytes(whole[rest.len()..][..4].try_into().expect("four bytes"));
    let mut file = rest[..rest.len() - length as usize].to_vec();
    ParquetMetaDataWriter::new(&mut file, &said)
        .finish()
        .expect("the footer is written");
    file
}

/// A file without a name.
fn temporary() -> File {
    static COUNT: AtomicU64 = AtomicU64::new(0);
    let name = format!(
        "pulsus-costql-{}-{}",
        std::process::id(),
        COUNT.fetch_add(1, Ordering::Relaxed)
    );
    let path: PathBuf = std::env::temp_dir().join(name);
    let file = File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)
        .expect("a temporary file");
    std::fs::remove_file(&path).expect("its name is removed");
    file
}

/// A file the cost agent's own writer made.
pub(super) fn of_the_agent(name: &str) -> File {
    let files = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/files");
    File::open(files.join(name)).unwrap_or_else(|failure| panic!("{name}: {failure}"))
}

/// Calls `see` with each line of the file that can be read.
pub(super) fn each_line(
    file: File,
    version: Version,
    mut see: impl FnMut(&[Target], &Delivered<'_>),
) {
    let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
    let opened = ParquetRecordBatchReaderBuilder::try_new_with_options(file, options)
        .expect("a Parquet file");
    let found = targets(opened.parquet_schema(), version, &mut Faults::default());
    for batch in opened.build().expect("a reader") {
        let batch = batch.expect("a batch of lines");
        let cells: Vec<Cells<'_>> = found
            .iter()
            .map(|target| Cells::of(batch.column(target.in_file)).expect("a type that is read"))
            .collect();
        for i in 0..batch.num_rows() {
            let line: Vec<_> = cells
                .iter()
                .map(|cells| cells.value(i).expect("a value that is kept"))
                .collect();
            see(&found, &line);
        }
    }
}

pub(super) fn plan(row_count: u64) -> Plan {
    Plan {
        tenant: "t1".to_owned(),
        source_id: "gcp-main".to_owned(),
        batch_id: (1, 2),
        focus_version: Version::V1_5,
        unsupplied: Vec::new(),
        resource_id: None,
        first_row: 1,
        row_count,
        stores_lines: true,
    }
}

/// What a part handed on.
#[derive(Debug, Default, PartialEq)]
pub(super) struct Taken {
    /// Of each insert that ended: its first line, its lines, its bytes.
    pub(super) inserts: Vec<(u64, usize, usize)>,
    pub(super) digests: Vec<u8>,
    pub(super) largest_chunk: usize,
    pub(super) is_broken_off: bool,
    open: usize,
    /// Nobody waits any more once the first fault is found.
    pub(super) ends_at_a_fault: bool,
}

impl LineSink for Taken {
    fn chunk(&mut self, bytes: Bytes) -> Result<(), SinkError> {
        assert!(!self.is_broken_off, "a line after the fault");
        self.open += bytes.len();
        self.largest_chunk = self.largest_chunk.max(bytes.len());
        Ok(())
    }

    fn insert_ends(&mut self, first_row: u64, digests: Vec<u8>) -> Result<(), SinkError> {
        assert!(!self.is_broken_off, "an insert after the fault");
        let lines = digests.len() / 32;
        self.inserts
            .push((first_row, lines, std::mem::take(&mut self.open)));
        self.digests.extend(digests);
        Ok(())
    }

    fn break_off(&mut self) -> Result<(), SinkError> {
        self.is_broken_off = true;
        Ok(())
    }

    fn is_wanted(&self) -> Result<(), SinkError> {
        match self.ends_at_a_fault && self.is_broken_off {
            true => Err(SinkError),
            false => Ok(()),
        }
    }
}

pub(super) fn read(file: File, plan: &Plan) -> (PartSummary, Taken) {
    let mut taken = Taken::default();
    let summary = read_part(file, plan, &mut taken).expect("the sink takes everything");
    (summary, taken)
}

/// The faults as `row column check`.
pub(super) fn named(faults: &Faults) -> Vec<String> {
    let text = |fault: &super::check::Fault| {
        format!(
            "{} {} {}",
            fault.row_ordinal,
            fault.column,
            fault.check.name()
        )
    };
    faults.named.iter().map(text).collect()
}
