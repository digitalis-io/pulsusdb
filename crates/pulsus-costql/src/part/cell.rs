//! The value of one cell, or why it cannot be kept.

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Decimal128Type, Decimal256Type, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType,
};
use arrow_array::{Array, ArrayRef, BinaryViewArray};
use arrow_buffer::i256;
use arrow_schema::{DataType, TimeUnit};

use super::check::Check;

/// The decimal places a stored number has.
pub(super) const PLACES: u32 = 12;

/// One more than the largest stored number, in units of the last place.
const TOO_LARGE: i128 = 10_i128.pow(38);

/// The value of a cell that is not null.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Value<'a> {
    Text(&'a str),
    /// In units of the 12th decimal place.
    Number(i128),
    /// Seconds since 1970.
    Time(u32),
}

impl<'a> Value<'a> {
    pub(super) fn text(self) -> Option<&'a str> {
        match self {
            Value::Text(text) => Some(text),
            _ => None,
        }
    }

    pub(super) fn number(self) -> Option<i128> {
        match self {
            Value::Number(number) => Some(number),
            _ => None,
        }
    }
}

/// The cells of one column, of one batch of lines.
pub(super) struct Cells<'a> {
    array: &'a ArrayRef,
    values: Values<'a>,
}

enum Values<'a> {
    /// Views into the pages. Not every kind of text was looked at as the
    /// pages were read.
    Text(BinaryViewArray),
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
        let scale = |scale: &i8| u32::try_from(*scale).ok();
        let values = match array.data_type() {
            DataType::Utf8View => Values::Text(array.as_string_view().clone().to_binary_view()),
            DataType::BinaryView => Values::Text(array.as_binary_view().clone()),
            DataType::Decimal128(_, places) => Values::Number {
                values: array.as_primitive::<Decimal128Type>().values(),
                scale: scale(places)?,
            },
            DataType::Decimal256(_, places) => Values::LongNumber {
                values: array.as_primitive::<Decimal256Type>().values(),
                scale: scale(places)?,
            },
            DataType::Timestamp(unit, _) => {
                let (values, in_a_second) = match unit {
                    TimeUnit::Millisecond => (
                        array.as_primitive::<TimestampMillisecondType>().values(),
                        1_000,
                    ),
                    TimeUnit::Microsecond => (
                        array.as_primitive::<TimestampMicrosecondType>().values(),
                        1_000_000,
                    ),
                    TimeUnit::Nanosecond => (
                        array.as_primitive::<TimestampNanosecondType>().values(),
                        1_000_000_000,
                    ),
                    TimeUnit::Second => return None,
                };
                Values::Time {
                    values,
                    in_a_second,
                }
            }
            _ => return None,
        };
        Some(Cells { array, values })
    }

    /// The cell of line `line` of the batch; `None` for a null.
    pub(super) fn value(&self, line: usize) -> Result<Option<Value<'_>>, Check> {
        if self.array.is_null(line) {
            return Ok(None);
        }
        let value = match &self.values {
            Values::Text(texts) => {
                let text = std::str::from_utf8(texts.value(line));
                Value::Text(text.map_err(|_| Check::Format)?)
            }
            Values::Number {
                values,
                scale: PLACES,
            } => Value::Number(in_range(values[line])?),
            Values::Number { values, scale } => {
                Value::Number(at_places(i256::from_i128(values[line]), *scale)?)
            }
            Values::LongNumber { values, scale } => Value::Number(at_places(values[line], *scale)?),
            Values::Time {
                values,
                in_a_second,
            } => {
                let sent = values[line];
                if sent.rem_euclid(*in_a_second) != 0 {
                    return Err(Check::PrecisionLoss);
                }
                let seconds = u32::try_from(sent.div_euclid(*in_a_second));
                Value::Time(seconds.map_err(|_| Check::TimeRange)?)
            }
        };
        Ok(Some(value))
    }
}

fn in_range(number: i128) -> Result<i128, Check> {
    match number.unsigned_abs() < TOO_LARGE.unsigned_abs() {
        true => Ok(number),
        false => Err(Check::PrecisionLoss),
    }
}

/// `number` at `scale` decimal places, exactly, at [`PLACES`].
fn at_places(number: i256, scale: u32) -> Result<i128, Check> {
    let ten = i256::from_i128(10);
    let power = ten.checked_pow(scale.abs_diff(PLACES));
    let exact = power.and_then(|power| {
        if scale <= PLACES {
            return number.checked_mul(power);
        }
        (number.checked_rem(power)? == i256::ZERO)
            .then(|| number.checked_div(power))
            .flatten()
    });
    in_range(exact.and_then(i256::to_i128).ok_or(Check::PrecisionLoss)?)
}
