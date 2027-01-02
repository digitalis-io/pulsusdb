//! What a part is read into, whatever it holds: its faults, and the inserts
//! of its lines, with the table they go to.

use bytes::Bytes;

use crate::catalogue::StoredFault;
use crate::kind::DataKind;

/// Where the lines of one kind are stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinesTable {
    /// Of every shard on a cluster.
    pub name: String,
    /// In the order in which a part's reader writes them.
    pub columns: Vec<&'static str>,
}

impl LinesTable {
    /// `dist_suffix` is given on a cluster.
    pub fn of<Kind: DataKind>(dist_suffix: Option<&str>) -> LinesTable {
        LinesTable {
            name: format!("{}{}", Kind::ROWS_TABLE, dist_suffix.unwrap_or_default()),
            columns: Kind::row_columns(),
        }
    }
}

/// How many faults of one part are named; the others are counted.
const NAMED: usize = 1000;

/// The most lines of one insert.
const INSERT_LINES: u64 = 16_384;
/// The most bytes of one insert, and of the texts of one line.
pub const INSERT_BYTES: usize = 32 << 20;
/// The bytes handed on at a time.
const CHUNK_BYTES: usize = 1 << 20;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fault {
    /// The line in its delivery; 0 for the file as a whole.
    pub row_ordinal: u64,
    /// Empty when it is no column's.
    pub column: String,
    /// What it is, by the name the sender reads.
    pub check: &'static str,
}

/// The faults of one part: those of the file, then those of its lines.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Faults {
    /// The first [`NAMED`].
    pub named: Vec<Fault>,
    pub total: u64,
}

impl Faults {
    pub fn is_empty(&self) -> bool {
        self.total == 0
    }

    /// As a part's row holds them: row, column and check.
    pub fn rows(&self) -> Vec<StoredFault> {
        let rows = self.named.iter().map(|fault| {
            let check = fault.check.to_owned();
            (fault.row_ordinal, fault.column.clone(), check)
        });
        rows.collect()
    }

    /// A fault of the file. It stands before those of lines, whenever it is
    /// found.
    pub fn of_file(&mut self, column: &str, check: impl Into<&'static str>) {
        let after = self.named.partition_point(|fault| fault.row_ordinal == 0);
        let fault = Fault {
            row_ordinal: 0,
            column: column.to_owned(),
            check: check.into(),
        };
        self.named.insert(after, fault);
        self.named.truncate(NAMED);
        self.total += 1;
    }

    /// A fault of a line. Lines come in their order.
    pub fn of_line(&mut self, row_ordinal: u64, column: &str, check: impl Into<&'static str>) {
        if self.named.len() < NAMED {
            self.named.push(Fault {
                row_ordinal,
                column: column.to_owned(),
                check: check.into(),
            });
        }
        self.total += 1;
    }
}

/// What a part turned out to be.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartRead<Summary> {
    /// The lines read.
    pub row_count: u64,
    /// That of nothing when there is a fault.
    pub summary: Summary,
    pub faults: Faults,
}

/// Nobody takes what is read any more: the request has ended, or storing
/// has failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SinkError;

/// Where the lines go.
pub trait LineSink {
    /// A piece of the insert that is open; the first one opens it.
    fn chunk(&mut self, bytes: Bytes) -> Result<(), SinkError>;

    /// The insert ends here. `digests` are those of its lines, from line
    /// `first_row` on, 32 bytes each.
    fn insert_ends(&mut self, first_row: u64, digests: Vec<u8>) -> Result<(), SinkError>;

    /// A fault was found: the insert that is open is not to be stored, and
    /// no other comes.
    fn break_off(&mut self) -> Result<(), SinkError>;

    /// Asked before each batch of lines is read, also when nothing more is
    /// handed on.
    fn is_wanted(&self) -> Result<(), SinkError>;
}

/// The insert that is being filled.
#[derive(Default)]
pub struct Insert {
    /// Another insert begins at each line whose ordinal is a multiple of it.
    begins_at: Option<u64>,
    lines: u64,
    bytes: usize,
    /// The ordinal of its first line.
    first_row: u64,
    digests: Vec<u8>,
    /// Encoded, and not handed on yet.
    chunk: Vec<u8>,
}

impl Insert {
    /// For lines that go to one shard as long as their ordinals, divided by
    /// `lines`, are equal: no insert has lines of two such runs.
    pub fn in_runs_of(lines: u64) -> Insert {
        Insert {
            begins_at: Some(lines),
            ..Insert::default()
        }
    }

    /// Takes one line, after ending the insert when the line no longer
    /// belongs to it.
    pub fn take(
        &mut self,
        row_ordinal: u64,
        digest: [u8; 32],
        encoded: &[u8],
        sink: &mut impl LineSink,
    ) -> Result<(), SinkError> {
        if self.lines == INSERT_LINES
            || self.bytes + encoded.len() > INSERT_BYTES
            || self
                .begins_at
                .is_some_and(|lines| row_ordinal.is_multiple_of(lines))
        {
            self.end(sink)?;
        }
        if self.lines == 0 {
            self.first_row = row_ordinal;
        }
        self.lines += 1;
        self.bytes += encoded.len();
        self.digests.extend_from_slice(&digest);
        self.chunk.extend_from_slice(encoded);
        if self.chunk.len() >= CHUNK_BYTES {
            self.hand_on(sink)?;
        }
        Ok(())
    }

    pub fn end(&mut self, sink: &mut impl LineSink) -> Result<(), SinkError> {
        if self.lines == 0 {
            return Ok(());
        }
        self.hand_on(sink)?;
        (self.lines, self.bytes) = (0, 0);
        sink.insert_ends(self.first_row, std::mem::take(&mut self.digests))
    }

    fn hand_on(&mut self, sink: &mut impl LineSink) -> Result<(), SinkError> {
        if self.chunk.is_empty() {
            return Ok(());
        }
        sink.chunk(Bytes::from(std::mem::take(&mut self.chunk)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The last line of each insert that has ended.
    #[derive(Default)]
    struct Ends(Vec<u64>);

    impl LineSink for Ends {
        fn chunk(&mut self, _: Bytes) -> Result<(), SinkError> {
            Ok(())
        }

        fn insert_ends(&mut self, first_row: u64, digests: Vec<u8>) -> Result<(), SinkError> {
            self.0.push(first_row + digests.len() as u64 / 32 - 1);
            Ok(())
        }

        fn break_off(&mut self) -> Result<(), SinkError> {
            Ok(())
        }

        fn is_wanted(&self) -> Result<(), SinkError> {
            Ok(())
        }
    }

    /// Only lines that are kept together in runs make an insert end early.
    #[test]
    fn where_inserts_end() {
        let ends = |mut insert: Insert| {
            let mut ends = Ends::default();
            for line in 1..=70_000 {
                let taken = insert.take(line, [0; 32], b"a", &mut ends);
                taken.expect("everything is taken");
            }
            insert.end(&mut ends).expect("everything is taken");
            ends.0
        };
        assert_eq!(
            ends(Insert::default()),
            [16_384, 32_768, 49_152, 65_536, 70_000]
        );
        assert_eq!(
            ends(Insert::in_runs_of(65_536)),
            [16_384, 32_768, 49_152, 65_535, 70_000]
        );
    }
}
