//! The batches of lines of a part's file, read within an allowance.
//!
//! A Parquet file is made of pages, and a small file can say, or unfold to,
//! many times its size. So what is in memory at a time is counted, and a
//! page is counted before it is unfolded:
//!
//! ```text
//! footer ──► its columns ──► a page's header: how large is it unfolded?
//!                              within the allowance ──► unfolded and read
//!                              over it ──► the file is refused, `too_large`
//! ```
//!
//! Texts are read as views into their page, so that a dictionary's value is
//! in memory once, on however many lines it stands.

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Fields};
use bytes::Bytes;
use parquet::arrow::arrow_reader::{ParquetRecordBatchReader, RowGroups};
use parquet::arrow::{ProjectionMask, parquet_to_arrow_field_levels, parquet_to_arrow_schema};
use parquet::basic::{Compression, ConvertedType, Encoding, Type as PhysicalType};
use parquet::column::page::{Page, PageIterator, PageMetadata, PageReader};
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader, RowGroupMetaData};
use parquet::file::reader::{ChunkReader, Length};
use parquet::file::serialized_reader::SerializedPageReader;
use parquet::schema::types::SchemaDescriptor;

use super::check::Check;
use super::columns::NUMBER_BYTES;

/// Lines in memory at a time.
const LINES_AT_ONCE: usize = 1024;

/// The most bytes of one file in memory at a time. Seventy columns whose
/// every page and dictionary is 1 MiB, as writers make them at most unless
/// told otherwise, are 140 MiB.
const ALLOWED_BYTES: usize = 256 << 20;

/// What a byte of the footer becomes when it is read.
const FOOTER_GROWS: usize = 16;

/// What a column takes beside its pages: a view for each line of a batch.
const COLUMN_BYTES: usize = VIEW_BYTES * LINES_AT_ONCE;

/// Where a text stands in its page, and how long it is.
const VIEW_BYTES: usize = 16;

/// What a file has in memory.
#[derive(Debug, Default)]
struct Allowance {
    taken: AtomicUsize,
    /// Of `taken`, what the batch that was read last may still hold.
    done_with: AtomicUsize,
    is_passed: AtomicBool,
}

impl Allowance {
    fn take(&self, bytes: usize) -> ParquetResult<()> {
        self.taken.store(self.with(bytes)?, Relaxed);
        Ok(())
    }

    /// What is taken with `bytes` more, if that is allowed.
    fn with(&self, bytes: usize) -> ParquetResult<usize> {
        let taken = self.taken.load(Relaxed).saturating_add(bytes);
        if taken > ALLOWED_BYTES {
            self.is_passed.store(true, Relaxed);
            return Err(refused("more than is allowed in memory"));
        }
        Ok(taken)
    }

    /// The batch that was read last is gone.
    fn batch_is_gone(&self) {
        let bytes = self.done_with.swap(0, Relaxed);
        self.taken.fetch_sub(bytes, Relaxed);
    }

    /// What was wrong when the library could not read on.
    fn fault(&self) -> Check {
        match self.is_passed.load(Relaxed) {
            true => Check::TooLarge,
            false => Check::Format,
        }
    }
}

/// What `read` answers. The library panics on some files that are none.
fn guarded<Read>(read: impl FnOnce() -> ParquetResult<Read>) -> ParquetResult<Read> {
    catch_unwind(AssertUnwindSafe(read)).unwrap_or_else(|_| Err(refused("no Parquet file")))
}

fn refused(why: &str) -> ParquetError {
    ParquetError::General(why.to_owned())
}

/// A file whose footer has been read.
pub(super) struct Opened {
    file: Arc<File>,
    metadata: Arc<ParquetMetaData>,
    /// The lines its footer says it has.
    pub(super) line_count: u64,
    allowance: Arc<Allowance>,
}

impl Opened {
    pub(super) fn of(file: File) -> Result<Opened, Check> {
        let allowance = Arc::new(Allowance::default());
        let footer = Footer {
            file: &file,
            allowance: &allowance,
        };
        let metadata = guarded(|| ParquetMetaDataReader::new().parse_and_finish(&footer))
            .map_err(|_| allowance.fault())?;
        let line_count = line_count(&metadata).filter(|_| is_readable(&metadata));
        Ok(Opened {
            file: Arc::new(file),
            line_count: line_count.ok_or(Check::Format)?,
            metadata: Arc::new(metadata),
            allowance,
        })
    }

    pub(super) fn schema(&self) -> &SchemaDescriptor {
        self.metadata.file_metadata().schema_descr()
    }

    /// The lines of these columns. In a batch they stand as in the file.
    pub(super) fn batches(self, in_file: Vec<usize>) -> Result<Batches, Check> {
        let allowance = Arc::clone(&self.allowance);
        let batches = guarded(|| {
            allowance.take(in_file.len().saturating_mul(COLUMN_BYTES))?;
            let schema = self.schema();
            let whole = parquet_to_arrow_schema(schema, None)?;
            let columns = ProjectionMask::roots(schema, in_file);
            let views = as_views(whole.fields());
            let levels = parquet_to_arrow_field_levels(schema, columns, Some(&views))?;
            ParquetRecordBatchReader::try_new_with_row_groups(&levels, &self, LINES_AT_ONCE, None)
        });
        Ok(Batches {
            batches: batches.map_err(|_| allowance.fault())?,
            allowance,
        })
    }
}

fn line_count(metadata: &ParquetMetaData) -> Option<u64> {
    let mut groups = metadata.row_groups().iter();
    groups.try_fold(0_u64, |lines, group| {
        lines.checked_add(u64::try_from(group.num_rows()).ok()?)
    })
}

/// Whether each column is compressed in a way that is read.
fn is_readable(metadata: &ParquetMetaData) -> bool {
    metadata.row_groups().iter().all(|group| {
        group.columns().iter().all(|column| {
            matches!(
                column.compression(),
                Compression::UNCOMPRESSED | Compression::SNAPPY
            )
        })
    })
}

fn as_views(fields: &Fields) -> Fields {
    let view = |field: &Arc<Field>| match field.data_type() {
        DataType::Utf8 => Arc::new(field.as_ref().clone().with_data_type(DataType::Utf8View)),
        DataType::Binary => Arc::new(field.as_ref().clone().with_data_type(DataType::BinaryView)),
        _ => Arc::clone(field),
    };
    fields.iter().map(view).collect()
}

/// A file's lines, batch by batch.
pub(super) struct Batches {
    batches: ParquetRecordBatchReader,
    allowance: Arc<Allowance>,
}

impl Batches {
    /// The next batch. The one before it has to be gone.
    pub(super) fn next(&mut self) -> Result<Option<RecordBatch>, Check> {
        self.allowance.batch_is_gone();
        guarded(|| Ok(self.batches.next().transpose()?)).map_err(|_| self.allowance.fault())
    }
}

/// The file as its footer is read.
struct Footer<'a> {
    file: &'a File,
    allowance: &'a Allowance,
}

impl Length for Footer<'_> {
    fn len(&self) -> u64 {
        Length::len(self.file)
    }
}

impl ChunkReader for Footer<'_> {
    type T = BufReader<File>;

    fn get_read(&self, start: u64) -> ParquetResult<Self::T> {
        self.file.get_read(start)
    }

    fn get_bytes(&self, start: u64, length: usize) -> ParquetResult<Bytes> {
        self.allowance.take(length.saturating_mul(FOOTER_GROWS))?;
        self.file.get_bytes(start, length)
    }
}

impl RowGroups for Opened {
    fn num_rows(&self) -> usize {
        self.line_count as usize
    }

    fn column_chunks(&self, column: usize) -> ParquetResult<Box<dyn PageIterator>> {
        Ok(Box::new(Chunks {
            file: Arc::clone(&self.file),
            metadata: Arc::clone(&self.metadata),
            allowance: Arc::clone(&self.allowance),
            column,
            groups: 0..self.metadata.num_row_groups(),
        }))
    }

    fn row_groups(&self) -> Box<dyn Iterator<Item = &RowGroupMetaData> + '_> {
        Box::new(self.metadata.row_groups().iter())
    }

    fn metadata(&self) -> &ParquetMetaData {
        &self.metadata
    }
}

/// One column, through all row groups.
struct Chunks {
    file: Arc<File>,
    metadata: Arc<ParquetMetaData>,
    allowance: Arc<Allowance>,
    column: usize,
    groups: Range<usize>,
}

impl Chunks {
    fn chunk(&self, group: usize) -> ParquetResult<Box<dyn PageReader>> {
        let group = self.metadata.row_group(group);
        let column = group.column(self.column);
        let chunk = Arc::new(Chunk {
            file: Arc::clone(&self.file),
            allowance: Arc::clone(&self.allowance),
            page: AtomicUsize::new(0),
            dictionary: AtomicUsize::new(0),
        });
        let lines = group.num_rows() as usize;
        // Whichever way it was declared, the library gives it both.
        let is_decimal = column.column_descr().converted_type() == ConvertedType::DECIMAL;
        Ok(Box::new(Pages {
            has_long_numbers: column.column_type() == PhysicalType::BYTE_ARRAY && is_decimal,
            has_nulls: column.column_descr().max_def_level() > 0,
            chunk: Arc::clone(&chunk),
            pages: SerializedPageReader::new(chunk, column, lines, None)?,
        }))
    }
}

impl Iterator for Chunks {
    type Item = ParquetResult<Box<dyn PageReader>>;

    fn next(&mut self) -> Option<Self::Item> {
        let group = self.groups.next()?;
        Some(self.chunk(group))
    }
}

impl PageIterator for Chunks {}

/// The file as the pages of one column of one row group are read. Each page
/// is asked for twice: its header, then its bytes.
struct Chunk {
    file: Arc<File>,
    allowance: Arc<Allowance>,
    /// What the page and the dictionary read last took.
    page: AtomicUsize,
    dictionary: AtomicUsize,
}

impl Chunk {
    /// Counts a page before it is unfolded. The one it follows may still be
    /// held by the batch under way.
    fn page_comes(&self, header: &[u8]) -> ParquetResult<()> {
        let (kind, bytes) = kind_and_size(header).ok_or_else(|| refused("no page's header"))?;
        self.allowance.take(bytes)?;
        let held = match kind {
            DICTIONARY_PAGE => &self.dictionary,
            _ => &self.page,
        };
        let before = held.swap(bytes, Relaxed);
        self.allowance.done_with.fetch_add(before, Relaxed);
        Ok(())
    }

    /// Counts what `held`, one of its two, takes beside its bytes.
    fn takes(&self, held: &AtomicUsize, bytes: usize) -> ParquetResult<()> {
        self.allowance.take(bytes)?;
        held.fetch_add(bytes, Relaxed);
        Ok(())
    }
}

impl Drop for Chunk {
    fn drop(&mut self) {
        let held = *self.page.get_mut() + *self.dictionary.get_mut();
        self.allowance.done_with.fetch_add(held, Relaxed);
    }
}

impl Length for Chunk {
    fn len(&self) -> u64 {
        Length::len(self.file.as_ref())
    }
}

impl ChunkReader for Chunk {
    type T = BufReader<File>;

    fn get_read(&self, start: u64) -> ParquetResult<Self::T> {
        let mut read = self.file.get_read(start)?;
        self.page_comes(read.fill_buf()?)?;
        Ok(read)
    }

    fn get_bytes(&self, start: u64, length: usize) -> ParquetResult<Bytes> {
        // As it was sent, a page is in memory beside itself unfolded.
        self.allowance.with(length)?;
        self.file.get_bytes(start, length)
    }
}

const DICTIONARY_PAGE: u32 = 2;

/// Of one text of a page that has the lengths of all its texts first.
const LENGTH_BYTES: usize = 4;

/// What a page's header begins with: its kind, and its size unfolded and as
/// it was sent. A page that is not compressed is held as it was sent.
fn kind_and_size(header: &[u8]) -> Option<(u32, usize)> {
    let (kind, rest) = next_number(header)?;
    let (unfolded, rest) = next_number(rest)?;
    let (sent, _) = next_number(rest)?;
    Some((kind, unfolded.max(sent) as usize))
}

/// A field of Thrift's compact form that follows the one before it and is a
/// 32-bit whole number, not negative; and what comes after it.
fn next_number(bytes: &[u8]) -> Option<(u32, &[u8])> {
    const NEXT_FIELD_I32: u8 = 0x15;
    let (number, rest) = count_at(bytes.strip_prefix(&[NEXT_FIELD_I32])?)?;
    let is_negative = number & 1 == 1;
    Some(((number >> 1).try_into().ok()?, rest)).filter(|_| !is_negative)
}

/// A count, seven bits a byte, the lowest first; and what comes after it.
fn count_at(bytes: &[u8]) -> Option<(u64, &[u8])> {
    let mut rest = bytes;
    let mut number: u64 = 0;
    for shift in (0..35).step_by(7) {
        let (byte, after) = rest.split_first()?;
        rest = after;
        number |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some((number, rest));
        }
    }
    None
}

/// The pages of one column of one row group.
struct Pages {
    /// The column holds numbers of any length.
    has_long_numbers: bool,
    has_nulls: bool,
    chunk: Arc<Chunk>,
    pages: SerializedPageReader<Chunk>,
}

impl Pages {
    /// Refuses a page whose values would take far more than its bytes.
    fn checked(&self, page: Page) -> ParquetResult<Page> {
        let chunk = &self.chunk;
        let is_kept = match (&page, page.encoding()) {
            (
                Page::DictionaryPage {
                    buf, num_values, ..
                },
                _,
            ) => {
                let views = (*num_values as usize).saturating_mul(VIEW_BYTES);
                chunk.takes(&chunk.dictionary, views)?;
                !self.has_long_numbers || are_short_enough(buf)
            }
            // All lengths are read at once.
            (_, Encoding::DELTA_LENGTH_BYTE_ARRAY) => {
                let count = self.length_count(&page);
                let count = count.ok_or_else(|| refused("no count of lengths"))?;
                chunk.takes(&chunk.page, count.saturating_mul(LENGTH_BYTES))?;
                true
            }
            // Each text is the one before it and what differs.
            (_, encoding) => encoding != Encoding::DELTA_BYTE_ARRAY,
        };
        is_kept
            .then_some(page)
            .ok_or_else(|| refused("values that take more than their page"))
    }

    /// How many lengths the texts of a page begin with, by its own word.
    fn length_count(&self, page: &Page) -> Option<usize> {
        let texts = match page {
            Page::DataPageV2 {
                buf,
                def_levels_byte_len,
                rep_levels_byte_len,
                ..
            } => buf.get((*def_levels_byte_len + *rep_levels_byte_len) as usize..)?,
            Page::DataPage { buf, .. } if self.has_nulls => {
                let (levels, rest) = buf.split_first_chunk()?;
                rest.get(u32::from_le_bytes(*levels) as usize..)?
            }
            Page::DataPage { buf, .. } | Page::DictionaryPage { buf, .. } => buf,
        };
        // A block's values, its parts, and then all values.
        let (_, rest) = count_at(texts)?;
        let (_, rest) = count_at(rest)?;
        let (count, _) = count_at(rest)?;
        count.try_into().ok()
    }
}

/// Whether no number of a dictionary is longer than one that is kept: each
/// stands after its length, and is copied to every line it is on.
fn are_short_enough(mut dictionary: &[u8]) -> bool {
    while let Some((length, rest)) = dictionary.split_first_chunk() {
        let length = u32::from_le_bytes(*length) as usize;
        match rest.get(length..).filter(|_| length <= NUMBER_BYTES) {
            Some(rest) => dictionary = rest,
            None => return false,
        }
    }
    true
}

impl Iterator for Pages {
    type Item = ParquetResult<Page>;

    fn next(&mut self) -> Option<Self::Item> {
        self.get_next_page().transpose()
    }
}

impl PageReader for Pages {
    fn get_next_page(&mut self) -> ParquetResult<Option<Page>> {
        let page = self.pages.get_next_page()?;
        page.map(|page| self.checked(page)).transpose()
    }

    /// Every line is read, so no page is looked at before its turn.
    fn peek_next_page(&mut self) -> ParquetResult<Option<PageMetadata>> {
        Err(refused("no page is skipped"))
    }

    fn skip_next_page(&mut self) -> ParquetResult<()> {
        Err(refused("no page is skipped"))
    }
}
