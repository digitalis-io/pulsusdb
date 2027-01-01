//! Lines of a bill for tests (issue #1043): every column that a FOCUS
//! version calls Mandatory, each with an ordinary value, and one call to
//! change a column.
//!
//! ```text
//! BillLines::new(Version::V1_5, 2)
//!     .with("BilledCost", &[Some("10.5"), Some("-0.01")])
//!     .to_parquet()
//! ```

#![allow(dead_code)]

use std::sync::Arc;

use parquet::basic::Compression;
use parquet::data_type::{
    ByteArray, ByteArrayType, DoubleType, FixedLenByteArray, FixedLenByteArrayType, Int64Type,
};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use pulsus_costql::focus::{self, Dataset, Kind, Level, Version};

/// 1 November 2026, 15 November 2026 10:00 and 1 December 2026, in Unix
/// seconds.
pub const NOVEMBER: i64 = 1_793_491_200;
pub const CHARGED: i64 = 1_794_736_800;
pub const DECEMBER: i64 = 1_796_083_200;

/// The billing account of a line that names no other.
pub const ACCOUNT: &str = "A";

/// The values of one column; `None` is a null.
#[derive(Clone)]
pub enum Written {
    Text(Vec<Option<ByteArray>>),
    Fixed(Vec<Option<Vec<u8>>>),
    Int64(Vec<Option<i64>>),
    Double(Vec<Option<f64>>),
}

pub fn texts(values: &[Option<&str>]) -> Written {
    let value = |text: &Option<&str>| text.map(ByteArray::from);
    Written::Text(values.iter().map(value).collect())
}

/// Times given in Unix seconds.
pub fn times(values: &[Option<i64>]) -> Written {
    let value = |seconds: &Option<i64>| seconds.map(|seconds| seconds * 1_000_000);
    Written::Int64(values.iter().map(value).collect())
}

/// Numbers of at most 12 decimal places, as `-0.01`.
pub fn amounts(values: &[Option<&str>]) -> Written {
    let value = |text: &Option<&str>| text.map(|text| in_places(text).to_be_bytes().to_vec());
    Written::Fixed(values.iter().map(value).collect())
}

fn in_places(text: &str) -> i128 {
    let (sign, digits) = match text.strip_prefix('-') {
        Some(digits) => (-1, digits),
        None => (1, text),
    };
    let (whole, places) = digits.split_once('.').unwrap_or((digits, ""));
    assert!(places.len() <= 12, "{text}: more than 12 places");
    let number: i128 = format!("{whole}{places:0<12}").parse().expect("a number");
    sign * number
}

/// A column as a Parquet message declares it, without its repetition.
pub type Column<'a> = (&'a str, Written);

#[derive(Clone)]
pub struct BillLines {
    lines: usize,
    version: Version,
    /// By declaration, in the file's order.
    columns: Vec<(String, Written)>,
}

impl BillLines {
    /// So many lines with the Mandatory columns of `version`.
    pub fn new(version: Version, lines: usize) -> BillLines {
        let bare = BillLines {
            lines,
            version,
            columns: Vec::new(),
        };
        focus::columns(version, Dataset::CostAndUsage)
            .iter()
            .filter(|column| column.level == Level::Mandatory)
            .fold(bare, |bill, column| match ordinary(column.name) {
                Ordinary::Text(value) => bill.with_all(column.name, value),
                Ordinary::Time(seconds) => {
                    bill.with_times(column.name, &vec![Some(seconds); lines])
                }
            })
    }

    /// The column `name` with one value for each line: a number as `-0.01`.
    pub fn with(self, name: &str, values: &[Option<&str>]) -> BillLines {
        assert_eq!(values.len(), self.lines, "{name}: a value for each line");
        let kind = focus::column(self.version, Dataset::CostAndUsage, name)
            .map_or(Kind::String, |column| column.kind);
        let (declared, written) = match kind {
            Kind::String => (format!("binary {name} (STRING)"), texts(values)),
            Kind::Json => (format!("binary {name} (JSON)"), texts(values)),
            Kind::Decimal => (
                format!("fixed_len_byte_array(16) {name} (DECIMAL(38,12))"),
                amounts(values),
            ),
            Kind::DateTime => panic!("{name} holds times: with_times"),
        };
        self.with_declared(&[(&declared, written)])
    }

    /// The same value on every line.
    pub fn with_all(self, name: &str, value: Option<&str>) -> BillLines {
        let values = vec![value; self.lines];
        self.with(name, &values)
    }

    /// The column `name` with a time in Unix seconds for each line.
    pub fn with_times(self, name: &str, values: &[Option<i64>]) -> BillLines {
        let declared = format!("int64 {name} (TIMESTAMP(MICROS,true))");
        self.with_declared(&[(&declared, times(values))])
    }

    /// These columns, of whatever type, in place of any of their names.
    pub fn with_declared(mut self, columns: &[Column<'_>]) -> BillLines {
        for (declared, _) in columns {
            self.columns
                .retain(|(other, _)| name_of(other) != name_of(declared));
        }
        let columns = columns.iter().cloned();
        self.columns
            .extend(columns.map(|(declared, written)| (declared.to_owned(), written)));
        self
    }

    pub fn without(mut self, name: &str) -> BillLines {
        let before = self.columns.len();
        self.columns
            .retain(|(declared, _)| name_of(declared) != name);
        assert!(self.columns.len() < before, "no column {name}");
        self
    }

    /// A file as the cost agent compresses it.
    pub fn to_parquet(&self) -> Vec<u8> {
        let properties = WriterProperties::builder().set_compression(Compression::SNAPPY);
        self.parquet_with(properties.build())
    }

    pub fn parquet_with(&self, properties: WriterProperties) -> Vec<u8> {
        let columns = self.columns.iter();
        let columns: Vec<Column<'_>> = columns
            .map(|(declared, written)| (declared.as_str(), written.clone()))
            .collect();
        parquet_of(&columns, properties)
    }
}

enum Ordinary {
    Text(Option<&'static str>),
    Time(i64),
}

/// What an ordinary line has in a Mandatory column.
fn ordinary(name: &str) -> Ordinary {
    Ordinary::Text(Some(match name {
        "BillingPeriodStart" => return Ordinary::Time(NOVEMBER),
        "BillingPeriodEnd" => return Ordinary::Time(DECEMBER),
        "ChargePeriodStart" => return Ordinary::Time(CHARGED),
        "ChargePeriodEnd" => return Ordinary::Time(CHARGED + 3600),
        "ChargeClass" => return Ordinary::Text(None),
        "BilledCost" | "ContractedCost" | "EffectiveCost" | "ListCost" | "PricingQuantity" => "1",
        "BillingAccountId" => ACCOUNT,
        "BillingAccountName" => "Acme",
        "BillingCurrency" => "USD",
        "ChargeCategory" => "Usage",
        "ChargeDescription" => "Compute, N2 core",
        "HostProviderName"
        | "InvoiceIssuerName"
        | "ProviderName"
        | "PublisherName"
        | "ServiceProviderName" => "Google Cloud",
        "PricingUnit" => "hour",
        "ServiceCategory" => "Compute",
        "ServiceName" => "Compute Engine",
        _ => panic!("no ordinary value for {name}"),
    }))
}

/// The name in `[repeated ]<type> <name>[ (<logical type>)]`.
fn name_of(declared: &str) -> &str {
    let declared = declared.strip_prefix("repeated ").unwrap_or(declared);
    declared.split(' ').nth(1).expect("a type and a name")
}

/// A file of one row group with these columns, all optional.
pub fn parquet_of(columns: &[Column<'_>], properties: WriterProperties) -> Vec<u8> {
    let fields: Vec<String> = columns
        .iter()
        .map(|(declared, _)| match declared.strip_prefix("repeated ") {
            Some(declared) => format!("repeated {declared};"),
            None => format!("optional {declared};"),
        })
        .collect();
    let schema = parse_message_type(&format!("message part {{ {} }}", fields.join(" ")))
        .expect("the columns are declared as Parquet declares them");
    let mut file = Vec::new();
    let mut writer = SerializedFileWriter::new(&mut file, Arc::new(schema), Arc::new(properties))
        .expect("a writer");
    let mut group = writer.next_row_group().expect("a row group");
    for (declared, written) in columns {
        let mut column = group.next_column().expect("no error").expect("a column");
        macro_rules! write {
            ($type:ty, $values:expr, $of:expr) => {{
                let levels: Vec<i16> = $values.iter().map(|one| one.is_some().into()).collect();
                let values: Vec<_> = $values.iter().flatten().map($of).collect();
                let repeats = vec![0; levels.len()];
                let repeats = declared.starts_with("repeated ").then_some(&repeats[..]);
                column
                    .typed::<$type>()
                    .write_batch(&values, Some(&levels), repeats)
                    .expect("the values are written");
            }};
        }
        match written {
            Written::Text(values) => write!(ByteArrayType, values, ByteArray::clone),
            Written::Fixed(values) => write!(FixedLenByteArrayType, values, |bytes| {
                FixedLenByteArray::from(bytes.clone())
            }),
            Written::Int64(values) => write!(Int64Type, values, |number| *number),
            Written::Double(values) => write!(DoubleType, values, |number| *number),
        }
        column.close().expect("the column ends");
    }
    group.close().expect("the row group ends");
    writer.close().expect("the file ends");
    file
}
