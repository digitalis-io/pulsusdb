//! The faults a part can have that a stored line cannot, and what a file and
//! its lines are held against.
//!
//! What a cell cannot hold, and a file that cannot be read, are found on the
//! way through the file (`cell.rs`, `columns.rs`, `reader.rs`). Everything
//! that the FOCUS version and the source ask beyond that is a row of
//! [`OF_A_FILE`] or [`OF_A_LINE`].

use std::collections::HashSet;

use serde::de::IgnoredAny;
use serde_json::{Map, Value as Json};

use super::cell::Value;
use super::columns::{Target, todays_name};
use super::line::{Delivered, PlacedClass, place_of, text_at};
use super::reader::Plan;
use crate::focus::{self, Column, Dataset, Kind, Level, Version};
use crate::source::Unknown;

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
    /// A column that every file of its FOCUS version has.
    MissingColumn,
    /// One that every line has a value in.
    NotNull,
    /// A number or a time with more digits than are kept.
    PrecisionLoss,
    /// A time that no stored time can be.
    TimeRange,
    /// A column that a condition the source declares asks for.
    ConditionalColumn,
    /// A billing account that the source was not registered for.
    AccountScope,
    /// A JSON column whose text is not JSON, or not of its column's form.
    JsonShape,
    /// A property with a value that FOCUS does not know.
    AllowedValue,
    /// A cost that was divided without the service it was divided for.
    AllocatedService,
    /// A line that a commitment paid for, billed once more.
    CommitmentBilled,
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
            Check::ConditionalColumn => "conditional_column",
            Check::AccountScope => "account_scope",
            Check::JsonShape => "json_shape",
            Check::AllowedValue => "allowed_value",
            Check::AllocatedService => "allocated_service",
            Check::CommitmentBilled => "commitment_billed",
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

type NeededColumns = fn(&Plan) -> Vec<&'static Column>;

/// The columns that have to be in the file, and the fault when one is not.
const OF_A_FILE: [(Check, NeededColumns); 2] = [
    (Check::MissingColumn, |plan| {
        mandatory(plan.focus_version).collect()
    }),
    (Check::ConditionalColumn, |plan| {
        focus::wanted(plan.focus_version, &plan.conditions).collect()
    }),
];

fn mandatory(version: Version) -> impl Iterator<Item = &'static Column> {
    focus::columns(version, Dataset::CostAndUsage)
        .iter()
        .filter(|column| column.level == Level::Mandatory)
}

/// Names the columns that a file with the columns `sent` lacks.
pub(super) fn missing_columns(sent: &HashSet<&str>, plan: &Plan, faults: &mut Faults) {
    for (check, columns) in OF_A_FILE {
        for column in columns(plan) {
            if !sent.contains(column.name) {
                faults.of_file(column.name, check);
            }
        }
    }
}

/// Whether a line fails a check.
type Fails = Box<dyn Fn(&Delivered<'_>) -> bool>;

/// The columns a check names, each with the lines that it is a fault on.
type OfColumns = Vec<(String, Fails)>;

/// What is asked of a line.
struct LineCheck {
    check: Check,
    /// The first FOCUS version that asks it.
    since: Version,
    /// Made once for a file, whose columns are looked up then.
    of_columns: fn(&Plan, &[Target]) -> OfColumns,
}

/// In the order in which the faults of one line are named.
const OF_A_LINE: [LineCheck; 6] = [
    LineCheck {
        check: Check::NotNull,
        since: Version::V1_0,
        of_columns: null_where_none_may_be,
    },
    LineCheck {
        check: Check::AccountScope,
        since: Version::V1_0,
        of_columns: of_another_account,
    },
    LineCheck {
        check: Check::JsonShape,
        since: Version::V1_5,
        of_columns: of_another_shape,
    },
    LineCheck {
        check: Check::AllowedValue,
        since: Version::V1_5,
        of_columns: with_an_unknown_value,
    },
    LineCheck {
        check: Check::AllocatedService,
        since: Version::V1_5,
        of_columns: allocated_to_no_service,
    },
    LineCheck {
        check: Check::CommitmentBilled,
        since: Version::V1_0,
        of_columns: billed_beside_a_commitment,
    },
];

/// A Mandatory column without a value, except where the source declares that
/// its provider has none.
fn null_where_none_may_be(plan: &Plan, targets: &[Target]) -> OfColumns {
    let columns = mandatory(plan.focus_version).filter(|column| !column.nullable);
    let placed = columns.filter_map(|column| {
        let at = place_of(targets, column.name)?;
        let name = todays_name(column.name, plan.focus_version);
        let unknown = plan
            .unsupplied
            .iter()
            .find(|class| class.column == name && class.is_written_as(Unknown::Null))
            .map(|class| PlacedClass::of(class, targets));
        let fails: Fails = Box::new(move |line| {
            line[at].is_none() && !unknown.as_ref().is_some_and(|class| class.meets(line))
        });
        Some((column.name.to_owned(), fails))
    });
    placed.collect()
}

/// A line of a billing account that the source was not registered for.
fn of_another_account(plan: &Plan, targets: &[Target]) -> OfColumns {
    let accounts: HashSet<String> = plan.account_scope.iter().cloned().collect();
    of_text("BillingAccountId", targets, move |account| {
        !accounts.contains(account)
    })
}

type HasShape = fn(&str) -> bool;

/// The JSON columns that have to be more than JSON.
const SHAPES: [(&str, HasShape); 2] = [
    ("RequesterDetails", |text| {
        let entries: Option<Vec<Map<String, Json>>> = serde_json::from_str(text).ok();
        let is_whole =
            |entry: &Map<String, Json>| entry.contains_key("key") && entry.contains_key("value");
        entries.is_some_and(|entries| entries.iter().all(is_whole))
    }),
    (SKU_PRICE_DETAILS, |text| object(text).is_some()),
];

const SKU_PRICE_DETAILS: &str = "SkuPriceDetails";

fn object(text: &str) -> Option<Map<String, Json>> {
    serde_json::from_str(text).ok()
}

fn of_another_shape(_: &Plan, targets: &[Target]) -> OfColumns {
    let columns = targets.iter().filter(|target| target.kind == Kind::Json);
    let placed = columns.flat_map(|target| {
        let own = SHAPES.iter().find(|(name, _)| *name == target.name);
        let has_shape = own.map_or(is_json as HasShape, |(_, has_shape)| *has_shape);
        of_text(&target.name, targets, move |text| !has_shape(text))
    });
    placed.collect()
}

fn is_json(text: &str) -> bool {
    serde_json::from_str::<IgnoredAny>(text).is_ok()
}

/// A property of `SkuPriceDetails` with a value outside its list.
fn with_an_unknown_value(plan: &Plan, targets: &[Target]) -> OfColumns {
    let allowed = focus::allowed_values(plan.focus_version);
    of_text(SKU_PRICE_DETAILS, targets, move |text| {
        let details = object(text).unwrap_or_default();
        allowed.iter().any(|(property, values)| {
            let is_allowed =
                |value: &Json| value.as_str().is_some_and(|text| values.contains(&text));
            details
                .get(*property)
                .is_some_and(|value| !is_allowed(value))
        })
    })
}

/// A cost that was divided, without the service it was divided for. The
/// column of the service may be missing from the file.
fn allocated_to_no_service(_: &Plan, targets: &[Target]) -> OfColumns {
    let service = "AllocatedServiceName";
    let method = place_of(targets, "AllocatedMethodId");
    let allocated_to = place_of(targets, service);
    let fails: Fails = Box::new(move |line| {
        text_at(line, method).is_some() && text_at(line, allocated_to).is_none()
    });
    vec![(service.to_owned(), fails)]
}

/// A line that a commitment has paid for, or that is what was left of one:
/// the commitment itself was billed.
fn billed_beside_a_commitment(_: &Plan, targets: &[Target]) -> OfColumns {
    let billed = "BilledCost";
    let status = place_of(targets, "CommitmentDiscountStatus");
    let Some(at) = place_of(targets, billed) else {
        return Vec::new();
    };
    let fails: Fails = Box::new(move |line| {
        matches!(text_at(line, status), Some("Used" | "Unused"))
            && line[at]
                .and_then(Value::number)
                .is_some_and(|cost| cost != 0)
    });
    vec![(billed.to_owned(), fails)]
}

/// The column `name`, where the file has it, with the texts that are a fault.
fn of_text(name: &str, targets: &[Target], fails: impl Fn(&str) -> bool + 'static) -> OfColumns {
    let Some(at) = place_of(targets, name) else {
        return Vec::new();
    };
    let fails: Fails = Box::new(move |line| text_at(line, Some(at)).is_some_and(&fails));
    vec![(name.to_owned(), fails)]
}

/// What each line of one file is held against.
pub(super) struct LineChecks(Vec<(Check, String, Fails)>);

impl LineChecks {
    pub(super) fn new(plan: &Plan, targets: &[Target]) -> LineChecks {
        let asked = OF_A_LINE
            .iter()
            .filter(|asked| plan.focus_version >= asked.since);
        let placed = asked.flat_map(|asked| {
            let columns = (asked.of_columns)(plan, targets);
            columns
                .into_iter()
                .map(|(column, fails)| (asked.check, column, fails))
        });
        LineChecks(placed.collect())
    }

    /// Names what is wrong with `line`. The columns `named` have been, since
    /// their cells cannot be kept; they stand in the line as nulls.
    pub(super) fn of_line(
        &self,
        row_ordinal: u64,
        line: &Delivered<'_>,
        named: &[&str],
        faults: &mut Faults,
    ) {
        for (check, column, fails) in &self.0 {
            if fails(line) && !named.contains(&column.as_str()) {
                faults.of_line(row_ordinal, column, *check);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use parquet::basic::{Compression, Encoding};
    use parquet::file::properties::{WriterProperties, WriterVersion};

    use super::super::reader::Plan;
    use super::super::testing::{
        BillLines, CHARGED, Column, Written, bill, bytes_file, declaring, file, lines_with, named,
        plan, read, texts,
    };
    use crate::focus::{self, Dataset, Level, Version};
    use crate::source::{Condition, RowClass, Test};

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
        for (case, lines, compression) in [
            ("no lines", 0, Compression::UNCOMPRESSED),
            ("Snappy", 2, Compression::SNAPPY),
        ] {
            let compressed = WriterProperties::builder().set_compression(compression);
            let compressed = bytes_file(&bill(lines).parquet_with(compressed.build()));
            assert_eq!(check(case, compressed, lines as u64, &[]), lines as u64);
        }
        let not_utf8 = |declared| {
            let bytes = [b"{}".to_vec(), vec![0xff]].map(|bytes| Some(bytes.into()));
            lines_with(2, &[(declared, Written::Text(bytes.to_vec()))])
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
        let micros = CHARGED * 1_000_000;
        let billing = "int64 BillingPeriodStart (TIMESTAMP(MICROS,true))";
        let charge = "int64 ChargePeriodStart (TIMESTAMP(MICROS,true))";
        check(
            "not_null",
            lines_with(
                2,
                &[
                    time(billing, vec![Some(micros), None]),
                    time(charge, vec![None, Some(micros)]),
                ],
            ),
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
            check(
                "the lengths of all texts first",
                bytes_file(&bill(1).parquet_with(lengths_first.build())),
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
                    time(end, vec![Some(micros), Some(-1_000_000)]),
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

    /// The faults of `bill`, read by `plan`; a good one is stored.
    fn faults_of(bill: &BillLines, plan: &Plan) -> Vec<String> {
        let (summary, taken) = read(bytes_file(&bill.to_parquet()), plan);
        assert_eq!(summary.faults.total, summary.faults.named.len() as u64);
        assert_eq!(taken.inserts.is_empty(), !summary.faults.is_empty());
        named(&summary.faults)
    }

    /// `column` comes without a value where `of` is null.
    fn unsupplied(column: &str, of: &str) -> Plan {
        let condition = Condition {
            column: of.to_owned(),
            test: Test::Null,
        };
        Plan {
            unsupplied: vec![RowClass {
                column: column.to_owned(),
                rows: vec![vec![condition]],
            }],
            ..plan(1)
        }
    }

    /// T5: a column that has to be there, and a null where none may be.
    #[test]
    fn a_column_or_a_value_is_missing() {
        let service = ("binary ServiceName (STRING)", texts(&[Some("a")]));
        let (summary, _) = read(file(&[service]), &plan(1));
        let mandatory = focus::columns(Version::V1_5, Dataset::CostAndUsage)
            .iter()
            .filter(|column| column.level == Level::Mandatory && column.name != "ServiceName");
        let missing: Vec<String> = mandatory
            .map(|column| format!("0 {} missing_column", column.name))
            .collect();
        assert_eq!(named(&summary.faults), missing);

        let declares = |conditions: &[&str]| Plan {
            conditions: conditions.iter().map(|id| (*id).to_owned()).collect(),
            ..plan(1)
        };
        let requester = declares(&["IncludesRequesterAttribution"]);
        let attributed = bill(1)
            .with_all("PrincipalId", Some("p"))
            .with_all("CredentialId", None);
        for (case, bill, plan, faults) in [
            ("no condition", bill(1), plan(1), &[][..]),
            (
                "all three of a condition",
                bill(1),
                requester.clone(),
                &[
                    "0 CredentialId conditional_column",
                    "0 PrincipalId conditional_column",
                    "0 RequesterDetails conditional_column",
                ],
            ),
            (
                "one of three",
                attributed.clone(),
                requester.clone(),
                &["0 RequesterDetails conditional_column"],
            ),
            (
                "none",
                attributed.with_all("RequesterDetails", Some("[]")),
                requester,
                &[],
            ),
            (
                "a Recommended column",
                bill(1),
                declares(&["IncludesAvailabilityZones"]),
                &[],
            ),
        ] {
            assert_eq!(faults_of(&bill, &plan), faults, "{case}");
        }

        // Every column that may not be null, and those that may.
        for column in focus::columns(Version::V1_5, Dataset::CostAndUsage) {
            if column.level != Level::Mandatory {
                continue;
            }
            let bill = match column.kind {
                focus::Kind::DateTime => bill(1).with_times(column.name, &[None]),
                _ => bill(1).with_all(column.name, None),
            };
            let faults: Vec<String> = (!column.nullable)
                .then(|| format!("1 {} not_null", column.name))
                .into_iter()
                .collect();
            assert_eq!(faults_of(&bill, &plan(1)), faults, "{}", column.name);
        }

        // A name that is left out on a class of lines. The class is declared
        // for one column, and is none for another.
        let nameless = |column: &str| bill(1).with_all(column, None);
        for column in ["ServiceName", "ServiceProviderName", "InvoiceIssuerName"] {
            let of_class = unsupplied(column, "ChargeClass");
            assert_eq!(faults_of(&nameless(column), &of_class), [""; 0], "{column}");
            let outside = nameless(column).with_all("ChargeClass", Some("Correction"));
            let fault = [format!("1 {column} not_null")];
            assert_eq!(faults_of(&outside, &of_class), fault, "{column}");
        }
        let of_service = unsupplied("ServiceName", "ChargeClass");
        assert_eq!(
            faults_of(&nameless("InvoiceIssuerName"), &of_service),
            ["1 InvoiceIssuerName not_null"]
        );
        // The class of a cost is for a 0.
        let of_list = unsupplied("ListCost", "ChargeClass");
        let zero = bill(1).with_all("ListCost", Some("0"));
        assert_eq!(faults_of(&zero, &of_list), [""; 0]);
        assert_eq!(
            faults_of(&nameless("ListCost"), &of_list),
            ["1 ListCost not_null"]
        );
        // What 1.2 calls `ProviderName`, and 1.3 beside the other name.
        for (version, faults) in [
            (Version::V1_2, &[][..]),
            (Version::V1_3, &["1 ProviderName not_null"]),
        ] {
            let plan = Plan {
                focus_version: version,
                ..unsupplied("ServiceProviderName", "ChargeClass")
            };
            let bill = BillLines::new(version, 1).with_all("ProviderName", None);
            assert_eq!(faults_of(&bill, &plan), faults, "{version:?}");
        }
    }

    /// T5: a value that is none for its column, or not beside another.
    #[test]
    fn a_value_is_refused() {
        let of = |column: &str, value: &str| bill(1).with_all(column, Some(value));
        let shape = |column: &str| vec![format!("1 {column} json_shape")];
        let allowed = || vec!["1 SkuPriceDetails allowed_value".to_owned()];
        let billed = || vec!["1 BilledCost commitment_billed".to_owned()];
        let (sku, requester) = ("SkuPriceDetails", "RequesterDetails");
        let status = |status: &str, cost: &str| {
            of("CommitmentDiscountStatus", status).with_all("BilledCost", Some(cost))
        };
        let method = of("AllocatedMethodId", "m");
        let mut cases = vec![
            (of(requester, "[]"), vec![]),
            (of(requester, r#"[{"key":"a","value":"b"}]"#), vec![]),
            (
                of(requester, r#"[{"key":"a","value":"b","Name":"c"}]"#),
                vec![],
            ),
            (
                of(requester, r#"{"key":"a","value":"b"}"#),
                shape(requester),
            ),
            (of(requester, r#"[{"key":"a"}]"#), shape(requester)),
            (of(requester, r#"["a"]"#), shape(requester)),
            (of("Tags", r#"{"team":"pay"}"#), vec![]),
            (of("Tags", "{"), shape("Tags")),
            (of(sku, "[]"), shape(sku)),
            (of(sku, "{"), shape(sku)),
            (of(sku, r#"{"CoreCount":4}"#), vec![]),
            (of(sku, r#"{"TokenDirection":"input"}"#), allowed()),
            (of(sku, r#"{"TokenCacheAction":"Cached"}"#), allowed()),
            (
                method.clone(),
                vec!["1 AllocatedServiceName allocated_service".to_owned()],
            ),
            (
                method.clone().with_all("AllocatedServiceName", None),
                vec!["1 AllocatedServiceName allocated_service".to_owned()],
            ),
            (
                method.clone().with_all("AllocatedServiceName", Some("s")),
                vec![],
            ),
            (
                bill(1)
                    .with_all("AllocatedMethodId", None)
                    .with_all("AllocatedServiceName", None),
                vec![],
            ),
            (status("Used", "0.000000000000"), vec![]),
            (status("Used", "0.000000000001"), billed()),
            (status("Unused", "1.20"), billed()),
            (
                of("CapacityReservationStatus", "Unused").with_all("BilledCost", Some("4")),
                vec![],
            ),
            (
                of("ContractedUnitPrice", "0.00292353")
                    .with_all("PricingQuantity", Some("20.06066639"))
                    .with_all("ContractedCost", Some("0.058648")),
                vec![],
            ),
        ];
        for (property, values) in [
            ("TokenDirection", &["Input", "Output"][..]),
            ("TokenCacheAction", &["Uncached", "Read", "Write", "Other"]),
        ] {
            for value in values {
                let details = format!(r#"{{"{property}":"{value}"}}"#);
                cases.push((of(sku, &details), vec![]));
            }
        }
        for (i, (bill, faults)) in cases.into_iter().enumerate() {
            assert_eq!(faults_of(&bill, &plan(1)), faults, "case {i}");
        }

        // The accounts the source was registered for.
        let accounts = Plan {
            account_scope: vec!["A".to_owned(), "C".to_owned()],
            ..plan(5)
        };
        let of_five = bill(5).with(
            "BillingAccountId",
            &[Some("A"), Some("C"), Some("B"), Some("a"), None],
        );
        assert_eq!(
            faults_of(&of_five, &accounts),
            [
                "3 BillingAccountId account_scope",
                "4 BillingAccountId account_scope",
                "5 BillingAccountId not_null"
            ]
        );

        // FOCUS 1.4 asks none of what 1.5 does.
        let of_1_4 = Plan {
            focus_version: Version::V1_4,
            ..plan(1)
        };
        for (column, value) in [
            (sku, "[]"),
            (sku, r#"{"TokenDirection":"input"}"#),
            ("AllocatedMethodId", "m"),
        ] {
            let bill = BillLines::new(Version::V1_4, 1).with_all(column, Some(value));
            assert_eq!(faults_of(&bill, &of_1_4), [""; 0], "{column} {value}");
        }
    }

    /// T6.
    #[test]
    fn mandatory_columns() {
        let counts = [21, 21, 21, 23, 21, 21];
        for ((version, _), count) in Version::ALL.into_iter().zip(counts) {
            let plan = Plan {
                focus_version: version,
                ..plan(1)
            };
            let whole = BillLines::new(version, 1);
            assert_eq!(faults_of(&whole, &plan), [""; 0], "{version:?}");
            let mut missing = 0;
            for column in focus::columns(version, Dataset::CostAndUsage) {
                if column.level != Level::Mandatory {
                    continue;
                }
                let fault = [format!("0 {} missing_column", column.name)];
                let without = whole.clone().without(column.name);
                assert_eq!(faults_of(&without, &plan), fault, "{version:?}");
                missing += 1;
            }
            assert_eq!(missing, count, "{version:?}");
        }
    }
}
