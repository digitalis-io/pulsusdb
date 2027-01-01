//! The faults a part can have that a stored line cannot.

/// How many faults of one part are named; the others are counted.
const NAMED: usize = 1000;

/// What a fault is, by the name the sender reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Check {
    /// Not a Parquet file, cut short, with other lines than its footer says,
    /// compressed in another way than Snappy, encoded in a way that is not
    /// read, or text that is not UTF-8. The file is read no further.
    Format,
    /// A column the import's FOCUS version does not have.
    UnknownColumn,
    /// One name twice.
    RepeatedColumn,
    /// A column of a type that its kind does not take.
    ColumnType,
    /// A column without which no line can be stored.
    MissingColumn,
    /// The same, on one line.
    NotNull,
    /// A number or a time with more digits than are kept.
    PrecisionLoss,
    /// A time that no stored time can be.
    TimeRange,
    /// Another number of lines than the create says.
    RowCount,
    /// More than is held in memory: of the file, which is then read no
    /// further, of one line, or of a part's currencies.
    TooLarge,
}

impl Check {
    pub fn name(self) -> &'static str {
        match self {
            Check::Format => "format",
            Check::UnknownColumn => "unknown_column",
            Check::RepeatedColumn => "repeated_column",
            Check::ColumnType => "column_type",
            Check::MissingColumn => "missing_column",
            Check::NotNull => "not_null",
            Check::PrecisionLoss => "PRECISION_LOSS",
            Check::TimeRange => "time_range",
            Check::RowCount => "row_count",
            Check::TooLarge => "too_large",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fault {
    /// The line in its delivery; 0 for the file as a whole.
    pub row_ordinal: u64,
    /// Empty when it is no column's.
    pub column: String,
    pub check: Check,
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
    pub fn rows(&self) -> Vec<(u64, String, String)> {
        let rows = self.named.iter().map(|fault| {
            let check = fault.check.name().to_owned();
            (fault.row_ordinal, fault.column.clone(), check)
        });
        rows.collect()
    }

    /// A fault of the file. It stands before those of lines, whenever it is
    /// found.
    pub fn of_file(&mut self, column: &str, check: Check) {
        let after = self.named.partition_point(|fault| fault.row_ordinal == 0);
        let fault = Fault {
            row_ordinal: 0,
            column: column.to_owned(),
            check,
        };
        self.named.insert(after, fault);
        self.named.truncate(NAMED);
        self.total += 1;
    }

    /// A fault of a line. Lines come in their order.
    pub fn of_line(&mut self, row_ordinal: u64, column: &str, check: Check) {
        if self.named.len() < NAMED {
            self.named.push(Fault {
                row_ordinal,
                column: column.to_owned(),
                check,
            });
        }
        self.total += 1;
    }
}

#[cfg(test)]
mod tests {
    use parquet::basic::{Compression, Encoding};
    use parquet::file::properties::{WriterProperties, WriterVersion};

    use super::super::testing::{
        CHARGED, Column, Written, bytes_file, compressed, declaring, file, file_with, lines_with,
        named, needed, plan, read, texts,
    };

    /// A decimal of 38 digits, as a file holds it.
    fn fixed(number: i128) -> Option<Vec<u8>> {
        Some(number.to_be_bytes().to_vec())
    }

    fn time(declared: &'static str, values: Vec<Option<i64>>) -> Column<'static> {
        (declared, Written::Int64(values))
    }

    /// T7.
    #[test]
    fn every_fault_is_named() {
        let check = |case: &str, file, lines, faults: &[&str]| {
            let (summary, taken) = read(file, &plan(lines));
            assert_eq!(named(&summary.faults), faults, "{case}");
            assert_eq!(summary.faults.total, faults.len() as u64, "{case}");
            let stores_nothing = lines == 0 || !faults.is_empty();
            assert_eq!(taken.inserts.is_empty(), stores_nothing, "{case}");
            assert_eq!(summary.totals.0.is_empty(), stores_nothing, "{case}");
            summary.row_count
        };
        let not_a_file = ["0  format"];
        assert_eq!(check("text", bytes_file(b"a bill"), 1, &not_a_file), 0);
        assert_eq!(check("nothing", bytes_file(b""), 1, &not_a_file), 0);
        let whole = {
            use std::io::Read;
            let mut bytes = Vec::new();
            lines_with(2, &[])
                .read_to_end(&mut bytes)
                .expect("the file is read");
            bytes
        };
        let cut = bytes_file(&whole[..whole.len() - 9]);
        assert_eq!(check("cut short", cut, 2, &not_a_file), 0);
        // The footer says another number of lines than the pages hold.
        for declared in [1, 3] {
            check(
                &format!("2 lines, and a footer that says {declared}"),
                bytes_file(&declaring(&whole, declared)),
                declared,
                &not_a_file,
            );
        }
        // Its third field is the lines of the file, before the one row group.
        let in_all = whole
            .windows(4)
            .rposition(|bytes| bytes == [0x16, 2 * 2, 0x19, 0x1c])
            .expect("the lines of the file");
        let mut of_its_own = whole.clone();
        of_its_own[in_all + 1] = 2 * 3;
        check(
            "2 lines in the row group, and 3 in all",
            bytes_file(&of_its_own),
            2,
            &not_a_file,
        );
        let empty = compressed(&needed(0), Compression::UNCOMPRESSED);
        assert_eq!(check("no lines", empty, 0, &[]), 0);
        let snappy = compressed(&needed(2), Compression::SNAPPY);
        assert_eq!(check("Snappy", snappy, 2, &[]), 2);
        let not_utf8 = |declared| {
            let bytes = vec![Some(b"a".to_vec()), Some(vec![0xff])];
            lines_with(2, &[(declared, Written::Text(bytes))])
        };
        check(
            "a STRING that is not UTF-8",
            not_utf8("binary ServiceName (STRING)"),
            2,
            &not_a_file,
        );
        check(
            "an ENUM that is not UTF-8",
            not_utf8("binary ServiceName (ENUM)"),
            2,
            &not_a_file,
        );
        check(
            "a JSON that is not UTF-8",
            not_utf8("binary Tags (JSON)"),
            2,
            &not_a_file,
        );

        let service = || ("binary ServiceName (STRING)", texts(&[Some("a")]));
        check(
            "unknown_column",
            lines_with(1, &[("binary Service (STRING)", texts(&[Some("a")]))]),
            1,
            &["0 Service unknown_column"],
        );
        check(
            "repeated_column",
            lines_with(1, &[service(), service()]),
            1,
            &["0 ServiceName repeated_column"],
        );
        check(
            "column_type",
            lines_with(
                1,
                &[("double BilledCost", Written::Double(vec![Some(1.5)]))],
            ),
            1,
            &["0 BilledCost column_type"],
        );
        check(
            "column_type, a whole number",
            lines_with(1, &[("int64 BilledCost", Written::Int64(vec![Some(1)]))]),
            1,
            &["0 BilledCost column_type"],
        );
        check(
            "missing_column",
            file(&[service()]),
            1,
            &[
                "0 BillingPeriodStart missing_column",
                "0 ChargePeriodStart missing_column",
            ],
        );
        let micros = CHARGED * 1_000_000;
        let billing = "int64 BillingPeriodStart (TIMESTAMP(MICROS,true))";
        let charge = "int64 ChargePeriodStart (TIMESTAMP(MICROS,true))";
        check(
            "not_null",
            file(&[
                time(billing, vec![Some(micros), None]),
                time(charge, vec![None, Some(micros)]),
            ]),
            2,
            &[
                "1 ChargePeriodStart not_null",
                "2 BillingPeriodStart not_null",
            ],
        );

        // Thirteen places; the last one 0, then 1.
        let places = "fixed_len_byte_array(16) BilledCost (DECIMAL(38,13))";
        check(
            "a 13th place",
            lines_with(2, &[(places, Written::Fixed(vec![fixed(10), fixed(11)]))]),
            2,
            &["2 BilledCost PRECISION_LOSS"],
        );
        // 26 whole digits, then 27.
        let whole = "fixed_len_byte_array(16) BilledCost (DECIMAL(38,0))";
        let largest = 10_i128.pow(26) - 1;
        check(
            "a 27th whole digit",
            lines_with(
                3,
                &[(
                    whole,
                    Written::Fixed(vec![fixed(largest), fixed(-largest), fixed(largest + 1)]),
                )],
            ),
            3,
            &["3 BilledCost PRECISION_LOSS"],
        );
        let end = "int64 ChargePeriodEnd (TIMESTAMP(MICROS,true))";
        check(
            "a part of a second",
            lines_with(2, &[time(end, vec![Some(micros), Some(micros + 1)])]),
            2,
            &["2 ChargePeriodEnd PRECISION_LOSS"],
        );
        let last = i64::from(u32::MAX) * 1_000_000;
        check(
            "time_range",
            lines_with(
                4,
                &[time(
                    end,
                    vec![
                        Some(0),
                        Some(last),
                        Some(-1_000_000),
                        Some(last + 1_000_000),
                    ],
                )],
            ),
            4,
            &[
                "3 ChargePeriodEnd time_range",
                "4 ChargePeriodEnd time_range",
            ],
        );
        check(
            "row_count, one less",
            lines_with(1, &[]),
            2,
            &["0  row_count"],
        );
        check(
            "row_count, one more",
            lines_with(2, &[]),
            1,
            &["0  row_count"],
        );
        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            let lengths_first = WriterProperties::builder()
                .set_writer_version(version)
                .set_dictionary_enabled(false)
                .set_column_encoding("ServiceName".into(), Encoding::DELTA_LENGTH_BYTE_ARRAY);
            let columns = [needed(1), vec![service()]].concat();
            check(
                "the lengths of all texts first",
                file_with(&columns, lengths_first.build()),
                1,
                &[],
            );
        }

        let long = "E".repeat(1001);
        check(
            "two currencies that are too long",
            lines_with(
                3,
                &[(
                    "binary BillingCurrency (STRING)",
                    texts(&[Some(long.as_str()), Some("EUR"), Some(long.as_str())]),
                )],
            ),
            3,
            &["1 BillingCurrency too_large", "3 BillingCurrency too_large"],
        );

        check(
            "four at once",
            lines_with(
                2,
                &[
                    ("binary Service (STRING)", texts(&[Some("a"), None])),
                    ("double ListCost", Written::Double(vec![Some(1.5), None])),
                    (places, Written::Fixed(vec![fixed(11), fixed(0)])),
                    time(end, vec![None, Some(-1_000_000)]),
                ],
            ),
            2,
            &[
                "0 ListCost column_type",
                "0 Service unknown_column",
                "1 BilledCost PRECISION_LOSS",
                "2 ChargePeriodEnd time_range",
            ],
        );

        let lines = 1001;
        let (summary, taken) = read(
            lines_with(lines, &[(places, Written::Fixed(vec![fixed(1); lines]))]),
            &plan(lines as u64),
        );
        assert_eq!(
            (summary.faults.named.len(), summary.faults.total),
            (1000, 1001)
        );
        assert_eq!(
            summary.faults.named.last().map(|fault| fault.row_ordinal),
            Some(1000)
        );
        assert_eq!(summary.row_count, 1001);
        assert!(taken.inserts.is_empty());
    }
}
