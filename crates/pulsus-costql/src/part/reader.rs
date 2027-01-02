//! The way through a part's file: a thousand lines in memory at a time, each
//! checked, made into what is stored, and handed on.

use std::fs::File;

use super::cell::{Cells, Value};
use super::check::{Check, LineChecks, missing_columns};
use super::columns::targets;
use super::encode::{Encoder, SHARD_LINES};
use super::line::{CURRENCY, Delivered, Maker, Stored, digest, write_line};
use super::pages::Opened;
use crate::focus::Version;
use crate::source::{Manifest, ResourceId, RowClass};
use crate::totals::Totals;
use pulsus_delivery::part::{Faults, INSERT_BYTES, Insert, LineSink, SinkError};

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
    /// The conditions of FOCUS that the source declares.
    pub conditions: Vec<String>,
    /// The billing accounts whose lines the source may send.
    pub account_scope: Vec<String>,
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
            conditions: manifest.conditions.clone(),
            ..self
        }
    }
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
    let mut faults = Faults::default();
    let mut row_count = 0;
    let mut totals = Totals::default();
    match Opened::of(file) {
        Ok(opened) => {
            let columns = opened.schema().root_schema().get_fields();
            let sent = columns.iter().map(|column| column.name()).collect();
            let targets = targets(opened.schema(), plan.focus_version, &mut faults);
            missing_columns(&sent, plan, &mut faults);
            let mut part = Part {
                checks: LineChecks::new(plan, &targets),
                maker: Maker::new(targets, &plan.unsupplied, plan.resource_id.as_ref()),
                encoder: Encoder::new(&plan.tenant, &plan.source_id, plan.batch_id),
                plan,
                faults,
                row_count,
                totals,
                insert: Insert::in_runs_of(SHARD_LINES),
            };
            if opened.line_count != plan.row_count {
                part.faults.of_file("", Check::RowCount);
            }
            part.read(opened, sink)?;
            (faults, row_count, totals) = (part.faults, part.row_count, part.totals);
        }
        Err(check) => faults.of_file("", check),
    }
    if !faults.is_empty() {
        totals = Totals::default();
    }
    Ok(PartSummary {
        row_count,
        totals,
        faults,
    })
}

/// A part under way.
struct Part<'a> {
    plan: &'a Plan,
    checks: LineChecks,
    maker: Maker,
    encoder: Encoder,
    faults: Faults,
    row_count: u64,
    totals: Totals,
    insert: Insert,
}

impl Part<'_> {
    fn read(&mut self, opened: Opened, sink: &mut impl LineSink) -> Result<(), SinkError> {
        let mut in_file: Vec<usize> = self
            .maker
            .targets()
            .iter()
            .map(|target| target.in_file)
            .collect();
        in_file.sort_unstable();
        // Of each target, the place of its column in a batch: as in the file.
        let in_batch: Vec<usize> = self
            .maker
            .targets()
            .iter()
            .map(|target| in_file.partition_point(|other| *other < target.in_file))
            .collect();
        let line_count = opened.line_count;
        let mut batches = match opened.batches(in_file) {
            Ok(batches) => batches,
            Err(check) => return self.unreadable(check, sink),
        };
        let (mut text, mut encoded) = (String::new(), Vec::new());
        loop {
            sink.is_wanted()?;
            let batch = match batches.next() {
                Ok(Some(batch)) => batch,
                Ok(None) => break,
                Err(check) => return self.unreadable(check, sink),
            };
            let cells: Option<Vec<Cells<'_>>> = in_batch
                .iter()
                .map(|at| Cells::of(batch.column(*at)))
                .collect();
            let Some(cells) = cells else {
                return self.unreadable(Check::Format, sink);
            };
            let mut line: Vec<Option<Value<'_>>> = Vec::with_capacity(cells.len());
            let mut not_kept: Vec<&str> = Vec::new();
            let mut stored = Stored::default();
            for i in 0..batch.num_rows() {
                let row_ordinal = self.plan.first_row + self.row_count;
                line.clear();
                not_kept.clear();
                let had_faults = !self.faults.is_empty();
                for (cells, target) in cells.iter().zip(self.maker.targets()) {
                    match cells.value(i) {
                        Ok(value) => line.push(value),
                        Err(Check::Format) => return self.unreadable(Check::Format, sink),
                        Err(check) => {
                            line.push(None);
                            not_kept.push(&target.name);
                            self.faults.of_line(row_ordinal, &target.name, check);
                        }
                    }
                }
                self.row_count += 1;
                self.checks
                    .of_line(row_ordinal, &line, &not_kept, &mut self.faults);
                if let Err(column) = add(&self.maker, &line, &mut self.totals) {
                    self.faults.of_line(row_ordinal, column, Check::TooLarge);
                }
                if self.faults.is_empty() {
                    write_line(&mut text, &line);
                    encoded.clear();
                    if self.plan.stores_lines {
                        self.maker.store(&line, &mut stored);
                        self.encoder.line(&mut encoded, row_ordinal, &stored);
                    }
                    self.insert
                        .take(row_ordinal, digest(&text), &encoded, sink)?;
                } else if !had_faults {
                    sink.break_off()?;
                }
            }
        }
        if self.row_count != line_count {
            return self.unreadable(Check::Format, sink);
        }
        if self.faults.is_empty() {
            self.insert.end(sink)?;
        }
        Ok(())
    }

    /// The rest of the file cannot be read.
    fn unreadable(&mut self, check: Check, sink: &mut impl LineSink) -> Result<(), SinkError> {
        if self.faults.is_empty() {
            sink.break_off()?;
        }
        self.faults.of_file("", check);
        Ok(())
    }
}

/// Adds the line to the sums, unless it or they grow too large: then the
/// column that did.
fn add(maker: &Maker, line: &Delivered<'_>, totals: &mut Totals) -> Result<(), &'static str> {
    let texts = line.iter().flatten().filter_map(|value| value.text());
    if texts.map(str::len).sum::<usize>() > INSERT_BYTES {
        return Err("");
    }
    maker.add(line, totals).map_err(|_| CURRENCY)
}

#[cfg(test)]
mod tests {
    use parquet::file::properties::{WriterProperties, WriterVersion};

    use super::super::testing::{
        Taken, Written, bill, bytes_file, lines_with, named, plan, read, texts,
    };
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

    /// A writer ends a dictionary that has grown to its limit, and writes the
    /// rest in another encoding: with pages of version 2, each value as what
    /// it has more than the one before it.
    #[test]
    fn values_past_a_dictionary() {
        let lines = 100_000;
        let numbers = (0..lines).map(|line| Some((line as i128 * 1_000_003).to_be_bytes().into()));
        let names: Vec<String> = (0..lines)
            .map(|line| format!("projects/production/instances/a-long-common-name-{line:07}"))
            .collect();
        let names: Vec<Option<&str>> = names.iter().map(|name| Some(name.as_str())).collect();
        let bill = bill(lines).with_declared(&[
            (
                "fixed_len_byte_array(16) BilledCost (DECIMAL(38,12))",
                Written::Fixed(numbers.collect()),
            ),
            ("binary ResourceId (STRING)", texts(&names)),
        ]);
        let read_of = |version| {
            let properties = WriterProperties::builder().set_writer_version(version);
            let file = bytes_file(&bill.parquet_with(properties.build()));
            let (summary, taken) = read(file, &plan(lines as u64));
            assert_eq!(named(&summary.faults), [""; 0], "{version:?}");
            assert_eq!(summary.row_count, lines as u64);
            (summary.totals, taken)
        };
        assert!(read_of(WriterVersion::PARQUET_1_0) == read_of(WriterVersion::PARQUET_2_0));
    }

    /// After a fault nothing more is handed on, and still the file is read
    /// no further than somebody waits for it.
    #[test]
    fn reading_ends_when_nobody_waits() {
        let end = "int64 ChargePeriodEnd (TIMESTAMP(MICROS,true))";
        let lines = 3000;
        let file = lines_with(lines, &[(end, Written::Int64(vec![Some(-1); lines]))]);
        let mut gone = Taken::default();
        gone.ends_at_a_fault = true;
        assert!(read_part(file, &plan(lines as u64), &mut gone).is_err());
    }
}
