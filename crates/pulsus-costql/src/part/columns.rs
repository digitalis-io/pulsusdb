//! Where a column of the file goes.

use parquet::basic::{ConvertedType, LogicalType, Repetition, Type as PhysicalType};
use parquet::schema::types::{SchemaDescriptor, Type};

use super::check::{Check, Faults};
use crate::focus::{self, Dataset, Kind, Version};

/// The version whose columns the table of lines has.
pub const STORED_VERSION: Version = Version::V1_5;

/// The columns without which no line can be stored.
pub const NEEDED: [&str; 2] = ["BillingPeriodStart", "ChargePeriodStart"];

/// The most bytes a number of a file may have: those of 76 digits.
pub(super) const NUMBER_BYTES: usize = 32;

const SERVICE_PROVIDER: &str = "ServiceProviderName";
/// What a version without [`SERVICE_PROVIDER`] calls it.
const PROVIDER: &str = "ProviderName";

/// What is done with a column's values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Goes {
    /// Into the column at this place of the stored version's columns.
    Column(usize),
    /// Into `extensions`, under its own name.
    Extension,
    /// Into `extensions`, and into the column at this place too.
    Both(usize),
}

/// A column of the file that is read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    pub name: String,
    pub kind: Kind,
    pub goes: Goes,
    /// Its place among the file's columns.
    pub in_file: usize,
}

/// The file's columns in byte order of name, and what is wrong with those
/// that are not read.
pub fn targets(schema: &SchemaDescriptor, version: Version, faults: &mut Faults) -> Vec<Target> {
    let mut sent: Vec<(usize, &Type)> = schema
        .root_schema()
        .get_fields()
        .iter()
        .map(|field| field.as_ref())
        .enumerate()
        .collect();
    sent.sort_by(|(_, left), (_, right)| left.name().cmp(right.name()));
    let mut targets = Vec::with_capacity(sent.len());
    for same_name in sent.chunk_by(|(_, left), (_, right)| left.name() == right.name()) {
        let (in_file, column) = same_name[0];
        let name = column.name();
        let found = match (same_name.len(), place(name, version)) {
            (_, None) => Err(Check::UnknownColumn),
            (1, Some((kind, goes))) if takes(kind, column) => Ok((kind, goes)),
            (1, Some(_)) => Err(Check::ColumnType),
            (_, Some(_)) => Err(Check::RepeatedColumn),
        };
        match found {
            Ok((kind, goes)) => targets.push(Target {
                name: name.to_owned(),
                kind,
                goes,
                in_file,
            }),
            Err(check) => faults.of_file(name, check),
        }
    }
    for needed in NEEDED {
        if sent.iter().all(|(_, column)| column.name() != needed) {
            faults.of_file(needed, Check::MissingColumn);
        }
    }
    targets
}

/// What a column of this name holds and where it goes; `None` for a name the
/// version does not have.
fn place(name: &str, version: Version) -> Option<(Kind, Goes)> {
    if name.starts_with("x_") {
        return Some((Kind::String, Goes::Extension));
    }
    let column = focus::column(version, Dataset::CostAndUsage, name)?;
    let goes = match stored_at(name) {
        Some(at) => Goes::Column(at),
        None if name == PROVIDER && !has(version, SERVICE_PROVIDER) => {
            stored_at(SERVICE_PROVIDER).map_or(Goes::Extension, Goes::Both)
        }
        None => Goes::Extension,
    };
    Some((column.kind, goes))
}

fn has(version: Version, name: &str) -> bool {
    focus::column(version, Dataset::CostAndUsage, name).is_some()
}

/// The place of a column among those of a stored line.
pub fn stored_at(name: &str) -> Option<usize> {
    focus::columns(STORED_VERSION, Dataset::CostAndUsage)
        .iter()
        .position(|column| column.name == name)
}

/// Whether a column of the file can hold values of `kind`. Only the file's
/// own schema is asked, never what a writer noted beside it.
fn takes(kind: Kind, column: &Type) -> bool {
    if !column.is_primitive() || is_repeated(column) {
        return false;
    }
    let info = column.get_basic_info();
    let (logical, converted) = (info.logical_type_ref(), info.converted_type());
    match kind {
        Kind::String | Kind::Json => {
            column.get_physical_type() == PhysicalType::BYTE_ARRAY
                && match logical {
                    Some(logical) => matches!(
                        logical,
                        LogicalType::String | LogicalType::Json | LogicalType::Enum
                    ),
                    None => matches!(
                        converted,
                        ConvertedType::UTF8 | ConvertedType::JSON | ConvertedType::ENUM
                    ),
                }
        }
        Kind::Decimal => {
            let is_decimal = match logical {
                Some(logical) => matches!(logical, LogicalType::Decimal { .. }),
                None => converted == ConvertedType::DECIMAL,
            };
            is_decimal && !is_longer_than_a_number(column)
        }
        Kind::DateTime => match logical {
            Some(logical) => matches!(
                logical,
                LogicalType::Timestamp {
                    is_adjusted_to_u_t_c: true,
                    ..
                }
            ),
            None => matches!(
                converted,
                ConvertedType::TIMESTAMP_MILLIS | ConvertedType::TIMESTAMP_MICROS
            ),
        },
    }
}

fn is_longer_than_a_number(column: &Type) -> bool {
    matches!(
        column,
        Type::PrimitiveType { physical_type: PhysicalType::FIXED_LEN_BYTE_ARRAY, type_length, .. }
            if usize::try_from(*type_length).is_ok_and(|length| length > NUMBER_BYTES)
    )
}

fn is_repeated(column: &Type) -> bool {
    let info = column.get_basic_info();
    info.has_repetition() && info.repetition() == Repetition::REPEATED
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use parquet::arrow::{ArrowSchemaConverter, encode_arrow_schema};
    use parquet::file::metadata::KeyValue;
    use parquet::file::properties::WriterProperties;
    use parquet::schema::parser::parse_message_type;

    use super::super::testing::{CHARGED, Written, file_with, named, needed, plan, read, texts};
    use super::*;

    fn schema(declared: &str) -> SchemaDescriptor {
        let schema = parse_message_type(&format!("message part {{ {declared} }}"));
        SchemaDescriptor::new(Arc::new(schema.expect("a Parquet schema")))
    }

    /// Where the one column `declared` goes, or its fault.
    fn goes(declared: &str, version: Version) -> String {
        let mut faults = Faults::default();
        let found = targets(&schema(declared), version, &mut faults);
        let fault = faults
            .named
            .iter()
            .find(|fault| fault.check != Check::MissingColumn);
        match (found.first(), fault) {
            (Some(target), None) => {
                let column =
                    |at: usize| focus::columns(STORED_VERSION, Dataset::CostAndUsage)[at].name;
                match target.goes {
                    Goes::Column(at) => column(at).to_owned(),
                    Goes::Extension => "extensions".to_owned(),
                    Goes::Both(at) => format!("extensions and {}", column(at)),
                }
            }
            (None, Some(fault)) => fault.check.name().to_owned(),
            both => panic!("{declared}: {both:?}"),
        }
    }

    /// T6.
    #[test]
    fn where_a_column_goes() {
        let unknown = "unknown_column";
        let own = "ServiceProviderName";
        let both = "extensions and ServiceProviderName";
        for (version, service_provider, provider, publisher, principal) in [
            (Version::V1_0, unknown, both, "extensions", unknown),
            (Version::V1_1, unknown, both, "extensions", unknown),
            (Version::V1_2, unknown, both, "extensions", unknown),
            (Version::V1_3, own, "extensions", "extensions", unknown),
            (Version::V1_4, own, unknown, unknown, unknown),
            (Version::V1_5, own, unknown, unknown, "PrincipalId"),
        ] {
            let text = |name: &str| goes(&format!("optional binary {name} (STRING);"), version);
            assert_eq!(
                [
                    "ServiceProviderName",
                    "ProviderName",
                    "PublisherName",
                    "PrincipalId",
                    "x_AgentRule",
                    "AgentRule",
                ]
                .map(text),
                [
                    service_provider,
                    provider,
                    publisher,
                    principal,
                    "extensions",
                    unknown
                ],
                "{version:?}"
            );
        }

        let text = ["ServiceName", "Tags", "x_AgentRule"];
        let number = ["BilledCost"];
        let time = ["ChargePeriodEnd"];
        let types = [
            ("binary NAME (STRING)", &text[..]),
            ("binary NAME (UTF8)", &text),
            ("binary NAME (JSON)", &text),
            ("binary NAME (ENUM)", &text),
            ("int32 NAME (DECIMAL(9,2))", &number),
            ("int64 NAME (DECIMAL(18,12))", &number),
            ("fixed_len_byte_array(16) NAME (DECIMAL(38,12))", &number),
            ("fixed_len_byte_array(32) NAME (DECIMAL(76,20))", &number),
            ("binary NAME (DECIMAL(38,0))", &number),
            ("fixed_len_byte_array(33) NAME (DECIMAL(76,20))", &[]),
            ("int64 NAME (TIMESTAMP(MILLIS,true))", &time),
            ("int64 NAME (TIMESTAMP(MICROS,true))", &time),
            ("int64 NAME (TIMESTAMP(NANOS,true))", &time),
            ("int64 NAME (TIMESTAMP_MILLIS)", &time),
            ("double NAME", &[]),
            ("int64 NAME", &[]),
            ("int64 NAME (INTEGER(64,true))", &[]),
            ("int64 NAME (TIMESTAMP(MICROS,false))", &[]),
            ("int96 NAME", &[]),
            ("int32 NAME (DATE)", &[]),
            ("binary NAME", &[]),
            ("binary NAME (BSON)", &[]),
        ];
        for (declared, taken_by) in types {
            for name in [&text[..], &number, &time].concat() {
                let found = goes(
                    &format!("optional {};", declared.replace("NAME", name)),
                    Version::V1_5,
                );
                let expected = match (taken_by.contains(&name), name) {
                    (true, "x_AgentRule") => "extensions",
                    (true, name) => name,
                    (false, _) => "column_type",
                };
                assert_eq!(found, expected, "{name} as {declared}");
            }
        }
        for declared in [
            "repeated binary ServiceName (STRING);",
            "optional group ServiceName (LIST) { repeated group list { optional binary element (STRING); } }",
        ] {
            assert_eq!(goes(declared, Version::V1_5), "column_type", "{declared}");
        }

        // A writer's note beside the schema changes nothing: neither which
        // column is refused, nor how one is read.
        let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        for (name, declared, written, noted, check) in [
            (
                "ChargePeriodEnd",
                "int64 ChargePeriodEnd",
                Written::Int64(vec![Some(CHARGED * 1_000_000)]),
                utc.clone(),
                Some("column_type"),
            ),
            (
                "ServiceName",
                "binary ServiceName",
                texts(&[Some("a")]),
                DataType::Utf8,
                Some("column_type"),
            ),
            (
                "ServiceName",
                "binary ServiceName (STRING)",
                texts(&[Some("a")]),
                DataType::LargeUtf8,
                None,
            ),
            (
                "ChargePeriodEnd",
                "int64 ChargePeriodEnd (TIMESTAMP(MICROS,false))",
                Written::Int64(vec![Some(CHARGED * 1_000_000)]),
                utc.clone(),
                Some("column_type"),
            ),
        ] {
            let noted = Schema::new(vec![
                Field::new("BillingPeriodStart", utc.clone(), true),
                Field::new("ChargePeriodStart", utc.clone(), true),
                Field::new(name, noted, true),
            ]);
            assert!(ArrowSchemaConverter::new().convert(&noted).is_ok());
            let note = KeyValue::new("ARROW:schema".to_owned(), encode_arrow_schema(&noted));
            let properties = WriterProperties::builder()
                .set_key_value_metadata(Some(vec![note]))
                .build();
            let columns = [needed(1), vec![(declared, written)]].concat();
            let (summary, _) = read(file_with(&columns, properties), &plan(1));
            let faults: Vec<String> = check
                .iter()
                .map(|check| format!("0 {name} {check}"))
                .collect();
            assert_eq!(named(&summary.faults), faults, "{declared}");
        }
    }
}
