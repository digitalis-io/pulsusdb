//! A line as the `INSERT` sends it: RowBinary, and the list of its columns.

use super::cell::Value;
use super::columns::STORED_VERSION;
use super::line::Stored;
use crate::focus::{self, Column, Dataset};

/// The table the lines go to, without what its distributed form adds.
pub const LINE_TABLE: &str = "focus_rows_CostAndUsage";

/// Lines whose ordinals divided by this are equal go to one shard.
pub(super) const SHARD_LINES: u64 = 65_536;

/// The columns before those of the specification.
const FIRST: [&str; 4] = ["tenant_id", "source_id", "batch_id", "row_ordinal"];
/// And after them.
const LAST: [&str; 2] = ["extensions", "resource_key"];

/// The columns without which no line can be stored.
const NEEDED: [&str; 2] = ["BillingPeriodStart", "ChargePeriodStart"];

fn specified() -> &'static [Column] {
    focus::columns(STORED_VERSION, Dataset::CostAndUsage)
}

/// The columns of a line, in the order [`Encoder::line`] writes them.
pub fn line_columns() -> Vec<&'static str> {
    FIRST
        .into_iter()
        .chain(specified().iter().map(|column| column.name))
        .chain(LAST)
        .collect()
}

/// Writes the lines of one batch.
pub struct Encoder {
    /// The first three columns, the same on every line.
    of_batch: Vec<u8>,
    /// Of each specified column, whether a null can be written.
    nullable: Vec<bool>,
}

impl Encoder {
    pub fn new(tenant: &str, source_id: &str, batch_id: (u64, u64)) -> Encoder {
        let mut of_batch = Vec::new();
        write_text(&mut of_batch, tenant);
        write_text(&mut of_batch, source_id);
        of_batch.extend_from_slice(&batch_id.0.to_le_bytes());
        of_batch.extend_from_slice(&batch_id.1.to_le_bytes());
        Encoder {
            of_batch,
            nullable: specified()
                .iter()
                .map(|column| !NEEDED.contains(&column.name))
                .collect(),
        }
    }

    pub fn line(&self, out: &mut Vec<u8>, row_ordinal: u64, line: &Stored<'_>) {
        out.extend_from_slice(&self.of_batch);
        out.extend_from_slice(&row_ordinal.to_le_bytes());
        for (value, nullable) in line.columns.iter().zip(&self.nullable) {
            if *nullable {
                out.push(u8::from(value.is_none()));
            }
            match value {
                None => {}
                Some(Value::Text(text)) => write_text(out, text),
                Some(Value::Number(number)) => out.extend_from_slice(&number.to_le_bytes()),
                Some(Value::Time(seconds)) => out.extend_from_slice(&seconds.to_le_bytes()),
            }
        }
        write_count(out, line.extensions.len());
        for (name, text) in &line.extensions {
            write_text(out, name);
            write_text(out, text);
        }
        out.push(u8::from(line.resource_key.is_none()));
        if let Some(key) = &line.resource_key {
            write_text(out, key);
        }
    }
}

fn write_text(out: &mut Vec<u8>, text: &str) {
    write_count(out, text.len());
    out.extend_from_slice(text.as_bytes());
}

/// A length, seven bits a byte, the lowest first.
fn write_count(out: &mut Vec<u8>, mut count: usize) {
    while count >= 0x80 {
        out.push((count & 0x7f) as u8 | 0x80);
        count >>= 7;
    }
    out.push(count as u8);
}
