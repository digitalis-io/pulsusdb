//! Issue #989 step P3a: the ID table a read carries beside its SQL, as a
//! `RowBinary` external table of structure [`STRUCTURE`].

use clickhouse::query::ExternalTable;

/// The ID table's columns, in order.
pub const STRUCTURE: &str = "fp UInt128, rank UInt64, labels String";

/// Tests-commit stub: counts nothing.
pub fn size<'a>(_rows: impl Iterator<Item = (u128, u64, &'a str)>) -> u64 {
    0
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

/// Tests-commit stub: encodes nothing.
pub fn encode<'a, I: Iterator<Item = (u128, u64, &'a str)>>(_rows: impl Fn() -> I) -> Rows {
    Rows(bytes::Bytes::new())
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let leb = |mut n: usize| {
            let mut k = 1;
            while n >= 0x80 {
                n >>= 7;
                k += 1;
            }
            k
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
