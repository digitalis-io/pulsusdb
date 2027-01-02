//! A row as the insert sends it: RowBinary, and the list of its columns.

use crate::amounts::{Kilograms, MEASURE, RowAmounts, StoredAmount};
use crate::reader::Plan;
use crate::record::{Cell, FIELDS, Row};

/// The table the rows go to, without what its distributed form adds.
pub(crate) const ROWS_TABLE: &str = "carbon_rows";

/// The columns that are no field's.
const FIRST: [&str; 4] = ["tenant_id", "usage_month", "batch_id", "row_id"];

/// Those that the field `amounts` becomes.
const OF_AMOUNTS: [&str; 8] = [
    "gas",
    "`amounts.measure`",
    "`amounts.scope`",
    "`amounts.basis`",
    "`amounts.kg`",
    "`amounts.total_on`",
    "total_differences",
    "amounts_sent",
];

/// The columns of a row, in the order [`write_row`] writes them.
pub(crate) fn row_columns() -> Vec<&'static str> {
    let of_field = |name: &'static str| match name {
        "amounts" => OF_AMOUNTS.to_vec(),
        name => vec![name],
    };
    let fields = FIELDS.iter().flat_map(|field| of_field(field.name));
    FIRST.into_iter().chain(fields).collect()
}

/// Writes a row without a fault to the end of `out`.
pub(crate) fn write_row(out: &mut Vec<u8>, plan: &Plan, row_id: [u8; 16], row: &Row) {
    write_text(out, &plan.tenant);
    out.extend_from_slice(&plan.month.first.to_le_bytes());
    out.extend_from_slice(&plan.batch_id.0.to_le_bytes());
    out.extend_from_slice(&plan.batch_id.1.to_le_bytes());
    out.extend_from_slice(&row_id);
    for (field, cell) in FIELDS.iter().zip(&row.cells) {
        if field.is_nullable {
            out.push(u8::from(cell.is_none()));
        }
        match cell {
            // A scope alone is of a row with a fault.
            None | Some(Cell::ScopeAlone(_)) => {}
            Some(Cell::Text(text)) => write_text(out, text),
            Some(Cell::Day(number) | Cell::Number(number)) => {
                out.extend_from_slice(&number.to_le_bytes());
            }
            Some(Cell::Amounts(amounts)) => write_amounts(out, amounts),
        }
    }
}

fn write_amounts(out: &mut Vec<u8>, amounts: &RowAmounts) {
    let stored = &amounts.stored;
    write_text(out, amounts.gas);
    write_list(out, stored, |out, _| write_text(out, MEASURE));
    write_list(out, stored, |out, amount| write_text(out, amount.scope));
    write_list(out, stored, |out, amount| write_text(out, &amount.basis));
    write_list(out, stored, |out, amount: &StoredAmount| {
        write_kilograms(out, amount.kilograms);
    });
    write_list(out, stored, |out, amount| {
        write_list(out, &amount.total_on, |out, basis| write_text(out, basis));
    });
    write_list(
        out,
        &amounts.total_differences,
        |out, (basis, kilograms)| {
            write_text(out, basis);
            write_kilograms(out, *kilograms);
        },
    );
    write_text(out, &amounts.sent);
}

fn write_list<Item>(out: &mut Vec<u8>, items: &[Item], write: impl Fn(&mut Vec<u8>, &Item)) {
    write_count(out, items.len());
    for item in items {
        write(out, item);
    }
}

fn write_kilograms(out: &mut Vec<u8>, kilograms: Kilograms) {
    out.extend_from_slice(&kilograms.to_le_bytes());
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
