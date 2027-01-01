//! The value of one cell, or why it cannot be kept.

use arrow_array::{ArrayRef, BinaryArray, StringArray};
use arrow_buffer::i256;

use super::check::Check;

/// The value of a cell that is not null.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Value<'a> {
    Text(&'a str),
    /// In units of the 12th decimal place.
    Number(i128),
    /// Seconds since 1970.
    Time(u32),
}

/// The cells of one column, of one batch of lines.
pub(super) struct Cells<'a> {
    array: &'a ArrayRef,
    values: Values<'a>,
}

enum Values<'a> {
    Text(&'a StringArray),
    /// Text the reader has not looked at.
    Bytes(&'a BinaryArray),
    Number {
        values: &'a [i128],
        scale: u32,
    },
    LongNumber {
        values: &'a [i256],
        scale: u32,
    },
    Time {
        values: &'a [i64],
        in_a_second: i64,
    },
}

impl<'a> Cells<'a> {
    /// `None` for a type that `columns` does not let through.
    pub(super) fn of(array: &'a ArrayRef) -> Option<Cells<'a>> {
        None
    }

    /// The cell of line `line` of the batch; `None` for a null.
    pub(super) fn value(&self, line: usize) -> Result<Option<Value<'a>>, Check> {
        Ok(None)
    }
}
