//! Issue #989 step P3a: the ID table a read carries beside its SQL, as a
//! `RowBinary` external table of structure [`STRUCTURE`].

use bytes::BytesMut;
use clickhouse::query::ExternalTable;

/// The ID table's columns, in order.
pub const STRUCTURE: &str = "fp UInt128, rank UInt64, labels String";

/// Where [`put_row`] writes: the output buffer, or a byte count.
trait Sink {
    fn put(&mut self, bytes: &[u8]);
}

impl Sink for BytesMut {
    fn put(&mut self, bytes: &[u8]) {
        self.extend_from_slice(bytes);
    }
}

/// A byte count: what [`put_row`] would write, with nothing written.
struct Count(u64);

impl Sink for Count {
    fn put(&mut self, bytes: &[u8]) {
        self.0 += bytes.len() as u64;
    }
}

/// The one row writer: `fp` (16 bytes, little-endian), `rank` (8 bytes,
/// little-endian), the label's length as leb128, then the label's bytes.
fn put_row(sink: &mut impl Sink, fp: u128, rank: u64, labels: &str) {
    sink.put(&fp.to_le_bytes());
    sink.put(&rank.to_le_bytes());
    let (len, used) = length(labels.len());
    sink.put(&len[..used]);
    sink.put(labels.as_bytes());
}

/// How many elements follow, as leb128: its bytes, and how many are used.
fn length(elements: usize) -> ([u8; 10], usize) {
    let mut len = [0u8; 10];
    let unused = {
        let mut rest = &mut len[..];
        clickhouse_types::put_leb128(&mut rest, elements as u64);
        rest.len()
    };
    (len, len.len() - unused)
}

/// Appends the length of an array or a text of `elements` to `out`, as every
/// `RowBinary` table has it.
pub fn put_length(out: &mut Vec<u8>, elements: usize) {
    let (len, used) = length(elements);
    out.extend_from_slice(&len[..used]);
}

/// The encoded size of `rows`, written into a count: nothing is allocated.
pub fn size(rows: impl Iterator<Item = (u128, u64, impl AsRef<str>)>) -> u64 {
    let mut count = Count(0);
    for (fp, rank, labels) in rows {
        put_row(&mut count, fp, rank, labels.as_ref());
    }
    count.0
}

/// One encoded ID table.
pub struct Rows(bytes::Bytes);

impl Rows {
    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The external table `name` holding these rows.
    pub fn into_table(self, name: String) -> ExternalTable {
        ExternalTable {
            name,
            structure: STRUCTURE,
            format: "RowBinary",
            data: self.0,
        }
    }
}

/// The ID table of `rows`: [`size`] first, one allocation of exactly that,
/// then [`put_row`] over `rows()` into it.
///
/// Precondition: `rows` traverses its data without allocating and
/// yields the same rows on each call (e.g. `|| v.iter().map(|r| (r.fp,
/// r.rank, r.labels.as_str()))`); a factory that clones or collects breaks
/// the one-allocation guarantee.
pub fn encode<L: AsRef<str>, I: Iterator<Item = (u128, u64, L)>>(rows: impl Fn() -> I) -> Rows {
    let mut out = BytesMut::with_capacity(size(rows()) as usize);
    for (fp, rank, labels) in rows() {
        put_row(&mut out, fp, rank, labels.as_ref());
    }
    Rows(out.freeze())
}

/// A number's text, on the stack: a label for [`encode`].
pub struct Digits {
    text: [u8; 10],
    from: usize,
}

impl Digits {
    pub fn of(mut number: u32) -> Self {
        let mut digits = Digits {
            text: [b'0'; 10],
            from: 10,
        };
        loop {
            digits.from -= 1;
            digits.text[digits.from] = b'0' + (number % 10) as u8;
            number /= 10;
            if number == 0 {
                return digits;
            }
        }
    }
}

impl AsRef<str> for Digits {
    fn as_ref(&self) -> &str {
        std::str::from_utf8(&self.text[self.from..]).expect("digits")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The table's bytes for a group's number are its digits.
    #[test]
    fn a_number_is_written_as_its_digits() {
        for number in [0, 7, 10, 4_294_967_295u32] {
            assert_eq!(Digits::of(number).as_ref(), number.to_string());
        }
    }

    #[derive(crate::Row, serde::Serialize, serde::Deserialize, Debug, PartialEq)]
    struct IdRow {
        fp: u128,
        rank: u64,
        labels: String,
    }

    /// T-P3a-2: the size equals the encoded length, and each row decodes
    /// back to its input, at every leb128 length boundary of the label.
    #[test]
    fn the_size_is_the_encoded_length_and_each_row_decodes_to_its_input() {
        let fps = [0u128, 1u128 << 64, u128::MAX];
        let input: Vec<IdRow> = [0usize, 1, 127, 128, 16_383, 16_384, 2_097_151, 2_097_152]
            .into_iter()
            .enumerate()
            .map(|(i, len)| IdRow {
                fp: fps[i % fps.len()],
                rank: if i == 0 { u64::MAX } else { i as u64 },
                labels: "l".repeat(len),
            })
            .collect();
        let rows = || input.iter().map(|r| (r.fp, r.rank, r.labels.as_str()));
        // 16 + 8 bytes, the label's length in leb128, then its bytes.
        let leb = |mut left: usize| {
            let mut bytes = 1;
            while left >= 0x80 {
                left >>= 7;
                bytes += 1;
            }
            bytes
        };
        let want: usize = input
            .iter()
            .map(|r| 24 + leb(r.labels.len()) + r.labels.len())
            .sum();
        let size = size(rows());
        assert_eq!(size, want as u64, "size against the row layout");
        let table = encode(rows).into_table("ids_a".to_string());
        assert_eq!(size, table.data.len() as u64, "size against the bytes");
        let mut cursor: &[u8] = &table.data;
        for want in &input {
            let got: IdRow = clickhouse::_priv::deserialize_row_unvalidated(&mut cursor)
                .unwrap_or_else(|e| panic!("row of {} label bytes: {e}", want.labels.len()));
            assert_eq!(&got, want);
        }
        assert!(cursor.is_empty(), "{} bytes left over", cursor.len());
    }
}
