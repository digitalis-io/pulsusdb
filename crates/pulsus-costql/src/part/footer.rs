//! A Parquet file's footer, read only when it has what it says it has.
//!
//! The library makes room for as many parts of a list as the footer says
//! there are, before it reads the first. So the footer, which is written in
//! Thrift's compact form, is gone through once before.

use std::fs::File;

use parquet::errors::Result as ParquetResult;
use parquet::file::FOOTER_SIZE;
use parquet::file::metadata::{FooterTail, ParquetMetaData, ParquetMetaDataReader};
use parquet::file::reader::{ChunkReader, Length};

use super::lengths::count_at;
use super::pages::{Allowance, refused};

/// What a byte of the footer becomes when it is read.
const FOOTER_GROWS: usize = 16;

/// How deep one part of a footer may lie in others. Parquet's own lie at
/// most nine deep.
const DEPTH: usize = 16;

pub(super) fn read(file: &File, allowance: &Allowance) -> ParquetResult<ParquetMetaData> {
    let none = || refused("no Parquet file");
    let tail_at = Length::len(file).checked_sub(FOOTER_SIZE as u64);
    let tail_at = tail_at.ok_or_else(none)?;
    let tail = file.get_bytes(tail_at, FOOTER_SIZE)?;
    let length = FooterTail::try_from(tail.as_ref())?.metadata_length();
    let begins = tail_at.checked_sub(length as u64).ok_or_else(none)?;
    allowance.take(length.saturating_mul(FOOTER_GROWS))?;
    let footer = file.get_bytes(begins, length)?;
    after(STRUCT, &footer, DEPTH).ok_or_else(none)?;
    ParquetMetaDataReader::decode_metadata(&footer)
}

const LIST: u8 = 9;
const SET: u8 = 10;
const STRUCT: u8 = 12;

/// What comes after a value of this kind, all parts of which are there.
fn after(kind: u8, bytes: &[u8], depth: usize) -> Option<&[u8]> {
    let depth = depth.checked_sub(1)?;
    match kind {
        // True and false in a list, and a byte.
        1..=3 => bytes.get(1..),
        // Whole numbers.
        4..=6 => Some(count_at(bytes)?.1),
        // A number of 64 bits, with places.
        7 => bytes.get(8..),
        // A text, after its length.
        8 => {
            let (length, rest) = count_at(bytes)?;
            rest.get(usize::try_from(length).ok()?..)
        }
        LIST | SET => {
            let (head, rest) = bytes.split_first()?;
            let (count, mut rest) = match head >> 4 {
                15 => count_at(rest)?,
                count => (count.into(), rest),
            };
            for _ in 0..count {
                rest = after(head & 15, rest, depth)?;
            }
            Some(rest)
        }
        STRUCT => {
            let mut rest = bytes;
            loop {
                let (head, field) = rest.split_first()?;
                // The field's number, or how far it is from the last one's.
                let field = match (head >> 4, head & 15) {
                    (_, 0) => return Some(field),
                    (0, _) => count_at(field)?.1,
                    _ => field,
                };
                rest = match head & 15 {
                    // True and false are in the head.
                    1 | 2 => field,
                    kind => after(kind, field, depth)?,
                };
            }
        }
        _ => None,
    }
}
