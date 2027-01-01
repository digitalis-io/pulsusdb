//! The way through a part's file: a thousand lines in memory at a time, each
//! checked, made into what is stored, and handed on.

use std::fs::File;

use bytes::Bytes;

use super::check::Faults;
use super::line::Totals;
use crate::focus::Version;
use crate::source::{Manifest, ResourceId, RowClass};

/// What a part is read by.
#[derive(Debug, Clone)]
pub struct Plan {
    pub tenant: String,
    pub source_id: String,
    /// The batch its lines are stored under.
    pub batch_id: (u64, u64),
    pub focus_version: Version,
    pub unsupplied: Vec<RowClass>,
    pub resource_id: Option<ResourceId>,
    /// The ordinal of its first line, and how many lines it has to have.
    pub first_row: u64,
    pub row_count: u64,
    /// Whether the lines are stored, or their digests alone.
    pub stores_lines: bool,
}

impl Plan {
    /// What a manifest says of how a part is read.
    pub fn by_manifest(self, manifest: &Manifest) -> Plan {
        Plan {
            focus_version: manifest.focus_version,
            unsupplied: manifest.unsupplied.clone(),
            resource_id: manifest.resource_id.clone(),
            ..self
        }
    }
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
}

/// What a part turned out to be.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartSummary {
    /// The lines read.
    pub row_count: u64,
    /// None when there is a fault.
    pub totals: Totals,
    pub faults: Faults,
}

/// Reads a part to its end, or to where it can be read no further.
pub fn read_part(
    file: File,
    plan: &Plan,
    sink: &mut impl LineSink,
) -> Result<PartSummary, SinkError> {
    Ok(PartSummary {
        row_count: 0,
        totals: Totals::default(),
        faults: Faults::default(),
    })
}

#[cfg(test)]
mod tests {
    use super::super::testing::{lines_with, plan, read, texts};
    use super::*;

    /// T9.
    #[test]
    fn where_inserts_end() {
        let ends = |first_row: u64, lines: usize| -> Vec<u64> {
            let plan = Plan {
                first_row,
                ..plan(lines as u64)
            };
            let (summary, taken) = read(lines_with(lines, &[]), &plan);
            assert_eq!(summary.row_count, lines as u64);
            assert_eq!(taken.digests.len(), 32 * lines);
            let mut next = first_row;
            for (first, lines, _) in &taken.inserts {
                assert_eq!(*first, next, "an insert begins where the last one ended");
                next += *lines as u64;
            }
            let ends = taken.inserts.iter();
            ends.map(|(first, lines, _)| first + *lines as u64 - 1)
                .collect()
        };
        assert_eq!(ends(1, 70_000), [16_384, 32_768, 49_152, 65_535, 70_000]);
        // 1,048,576 is the next multiple of 65,536.
        assert_eq!(
            ends(1_000_001, 50_000),
            [1_016_384, 1_032_768, 1_048_575, 1_050_000]
        );

        let long = "a".repeat(8 << 10);
        let lines = 5000;
        let file = lines_with(
            lines,
            &[(
                "binary ServiceName (STRING)",
                texts(&vec![Some(long.as_str()); lines]),
            )],
        );
        let (_, taken) = read(file, &plan(lines as u64));
        let inserts = &taken.inserts;
        assert_eq!(inserts.len(), 2);
        let a_line = inserts[0].2 / inserts[0].1;
        assert!(inserts[0].2 <= 32 << 20, "{inserts:?}");
        assert!(inserts[0].2 + a_line > 32 << 20, "{inserts:?}");
        assert!(taken.largest_chunk <= (1 << 20) + a_line);
        assert!(!taken.is_broken_off);
    }
}
