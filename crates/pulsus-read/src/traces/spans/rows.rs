//! The trace fetch's result-row shapes (issue #587).
//!
//! **Field names are the projection's aliases and field order is the
//! projection's order.** RowBinary is positional, and the bench's
//! stage-name reader compares a statement's projection aliases against the
//! row's `COLUMN_NAMES`, so neither the names nor the order are free.
//!
//! ## Three row types, one per statement
//!
//! The three statements project **four**, **two** and **two** columns
//! (`fetch::indexed_fetch_sql`, `fetch::wide_fetch_sql`,
//! `fetch::fallback_fetch_sql`), so there are three row types rather than
//! one with `Option`s. [`WideFetchRow`] is identical in shape to
//! [`FallbackFetchRow`] and is kept separate so each builder has exactly
//! one row type: a row type whose column count does not match its
//! statement's is accepted on the way out and answers
//! `Code: 32 … Attempt to read after eof` on the way back
//! (`vendor/clickhouse/PATCHES.md` section 4).
//!
//! ## The outer rows derive, the nested elements must not
//!
//! The outer types are **rows**, which take `deserialize_struct`'s path
//! legitimately. The nested element types cannot:
//!
//! ```text
//!    vendor/clickhouse/src/rowbinary/de.rs   deserialize_tuple
//!        -> self.inner(SerdeType::Tuple(len))? , then visit_seq
//!    vendor/clickhouse/src/rowbinary/de.rs   deserialize_struct
//!        -> visit_seq directly, no inner(Tuple) at all
//! ```
//!
//! So a derived struct used as the element of a non-empty
//! `Array(Tuple(…))` has its **first field** validated against the
//! **tuple** type, the driver refuses the row, and the fetch fails for
//! every trace that has an event or a link. Each nested element type
//! therefore keeps its named fields for readability and implements
//! `Deserialize` by hand through `deserialize_tuple`, mirroring the write
//! side's hand-written `Serialize` in
//! `crates/pulsus-write/src/writer/rows.rs`.
//!
//! ## The eight binary fields
//!
//! `attrs_other` on the span, the scope, each event, each link and the
//! resource; a link's `trace_id` and `span_id`; and the resource's
//! `entity_refs`. Each is a binary blob in a `String` column and each is
//! read as [`serde_bytes::ByteBuf`], which reaches `SerdeType::ByteBuf` —
//! the arm `vendor/clickhouse/src/rowbinary/validation.rs` admits against a
//! `String` column, its own comment being *"allows to work with BLOB
//! strings as well"*. A plain `Vec<u8>` would deserialise through serde's
//! **sequence** path and so demand `Array(UInt8)`, and the fetch would be
//! refused with a `SchemaMismatch` naming the column.
//!
//! The span row's own `span_id`/`parent_span_id` are **not** in that set —
//! they stay `FixedString(8)`, read as `[u8; 8]`. Nor are `name`,
//! `service`, `status_message`, `trace_state`, `scope_name`,
//! `scope_version`, `scope_schema_url` or `schema_url`, which are `String`
//! columns holding text.

use pulsus_clickhouse::Row;
use pulsus_clickhouse::json_column::JsonColumn;
use serde::de::{SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_bytes::ByteBuf;

/// Statement 1's row — the indexed fetch's four projected columns.
#[derive(Debug, Clone, PartialEq, Row, Serialize, Deserialize)]
pub struct IndexedFetchRow {
    /// `count()` over the per-trace table's rows for this trace, read only
    /// as `!= 0`.
    pub index_rows: u64,
    /// `toUInt32(length(bk))` — the size of the stored bucket set. The cast
    /// is in the statement, not a widened field: `length` over an array
    /// returns `UInt64`, and the value's domain is `0..=4096`.
    pub bucket_count: u32,
    pub spans: Vec<FetchedSpanTuple>,
    pub resources: Vec<FetchedResourceTuple>,
}

/// Statement 1w's row — the complete-predicate read's two projected
/// columns.
#[derive(Debug, Clone, PartialEq, Row, Serialize, Deserialize)]
pub struct WideFetchRow {
    pub spans: Vec<FetchedSpanTuple>,
    pub resources: Vec<FetchedResourceTuple>,
}

/// Statement 2's row — the window fallback's two projected columns.
#[derive(Debug, Clone, PartialEq, Row, Serialize, Deserialize)]
pub struct FallbackFetchRow {
    pub spans: Vec<FetchedSpanTuple>,
    pub resources: Vec<FetchedResourceTuple>,
}

/// Which of the three statements answered a fetch.
///
/// **Not a boolean**, because two routes give `statements == 2`: the
/// truncated-set read and the window fallback. The branch is in this crate
/// and the operational counter is on the server's metric surface, so the
/// route travels on the returned value rather than being inferred from the
/// count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FetchRoute {
    /// Statement 1 answered.
    Indexed,
    /// The stored bucket set may have truncated, so statement 1w answered.
    TruncatedSet,
    /// The trace is not in the per-trace table, so statement 2 answered
    /// over the request's window.
    Fallback,
}

/// The request window a fetch may supply, used only by the fallback.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FetchWindow {
    pub start_ns: i64,
    pub end_ns: i64,
}

/// One `events` element, in the column's declared order.
#[derive(Debug, Clone, PartialEq)]
pub struct FetchedEventTuple {
    /// `UInt64` since the write side stopped saturating it.
    pub time_ns: u64,
    pub name: String,
    pub attrs: JsonColumn,
    pub attrs_other: ByteBuf,
    pub dropped_attrs: u32,
}

/// One `links` element, in the column's declared order. `trace_id` and
/// `span_id` are `String` columns holding whatever bytes the sender sent,
/// so both are byte buffers rather than fixed-width arrays.
#[derive(Debug, Clone, PartialEq)]
pub struct FetchedLinkTuple {
    pub trace_id: ByteBuf,
    pub span_id: ByteBuf,
    pub trace_state: String,
    pub flags: u32,
    pub attrs: JsonColumn,
    pub attrs_other: ByteBuf,
    pub dropped_attrs: u32,
}

/// One span, as the statements' 25-element span tuple.
///
/// Twenty-five elements: the span table's declared columns minus
/// `trace_id` (the caller supplies it) and minus `duration_ns`, with
/// `end_ns` projected in `duration_ns`'s place rather than appended last.
#[derive(Debug, Clone, PartialEq)]
pub struct FetchedSpanTuple {
    pub span_id: [u8; 8],
    pub parent_span_id: [u8; 8],
    pub start_ns: i64,
    /// The sender's `end_time_unix_nano`, verbatim.
    pub end_ns: u64,
    pub service: String,
    pub resource_id: u128,
    pub name: String,
    /// The protocol's own signed value.
    pub kind: i32,
    /// The protocol's own signed value.
    pub status_code: i32,
    pub status_message: String,
    pub trace_state: String,
    pub flags: u32,
    pub scope_name: String,
    pub scope_version: String,
    pub scope_attrs: JsonColumn,
    pub attrs: JsonColumn,
    pub attrs_other: ByteBuf,
    pub dropped_attrs: u32,
    pub events: Vec<FetchedEventTuple>,
    pub dropped_events: u32,
    pub links: Vec<FetchedLinkTuple>,
    pub dropped_links: u32,
    pub scope_schema_url: String,
    pub scope_dropped_attrs: u32,
    pub scope_attrs_other: ByteBuf,
}

/// One grouped resource, as the statements' 6-element resource tuple.
#[derive(Debug, Clone, PartialEq)]
pub struct FetchedResourceTuple {
    pub resource_id: u128,
    pub attrs: JsonColumn,
    pub attrs_other: ByteBuf,
    pub dropped_attrs: u32,
    pub schema_url: String,
    pub entity_refs: ByteBuf,
}

/// One fetched span, as the public read surface hands it over.
///
/// **The same type as the row's element**, because nothing among the 25 is
/// read-alignment-only: the caller consumes every one of them. The alias
/// is the name the public surface uses; a narrower copy would be a second
/// place for the field list to drift.
pub type FetchedSpan = FetchedSpanTuple;

/// One fetched resource, for [`FetchedSpan`]'s reason.
pub type FetchedResource = FetchedResourceTuple;

/// What a trace fetch hands back.
#[derive(Debug, Clone, PartialEq)]
pub struct FetchedTrace {
    pub spans: Vec<FetchedSpan>,
    pub resources: Vec<FetchedResource>,
    /// `1` or `2` — the statement count the measurement record publishes,
    /// exposed so a caller need not read `system.query_log`.
    pub statements: u8,
    /// Which route answered.
    ///
    /// Beside `statements` and not instead of it: the count cannot
    /// distinguish the truncated-set read from the window fallback,
    /// because both give `2`. The branch is in this crate and the
    /// operational counter is on the server's metric surface, so the route
    /// travels on the value rather than being inferred.
    pub route: FetchRoute,
}

impl FetchedTrace {
    /// The answer for a trace no statement found: no spans, no resources,
    /// one statement, the indexed route.
    pub fn empty_at_one_statement() -> Self {
        FetchedTrace {
            spans: Vec::new(),
            resources: Vec::new(),
            statements: 1,
            route: FetchRoute::Indexed,
        }
    }
}

/// Reads the next element of a tuple, naming the element that is missing
/// rather than reporting a bare length error.
fn element<'de, A: SeqAccess<'de>, T: Deserialize<'de>>(
    seq: &mut A,
    tuple: &'static str,
    field: &'static str,
) -> Result<T, A::Error> {
    seq.next_element::<T>()?.ok_or_else(|| {
        serde::de::Error::custom(format!(
            "the {tuple} tuple ended before its `{field}` element"
        ))
    })
}

/// The element counts the four nested tuple types declare, named once so
/// the deserializers, the serializers and the cases read the same numbers.
pub const SPAN_TUPLE_ELEMENTS: usize = 25;
/// See [`SPAN_TUPLE_ELEMENTS`].
pub const RESOURCE_TUPLE_ELEMENTS: usize = 6;
/// See [`SPAN_TUPLE_ELEMENTS`].
pub const EVENT_TUPLE_ELEMENTS: usize = 5;
/// See [`SPAN_TUPLE_ELEMENTS`].
pub const LINK_TUPLE_ELEMENTS: usize = 7;

// --- the events element -------------------------------------------------

impl Serialize for FetchedEventTuple {
    /// A tuple, for the reason the module doc gives. Never used by a
    /// production path — the fetch only reads — and present because
    /// `pulsus_clickhouse::ChRow` requires `Serialize` on the row that
    /// holds this.
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeTuple;
        let mut tuple = serializer.serialize_tuple(EVENT_TUPLE_ELEMENTS)?;
        tuple.serialize_element(&self.time_ns)?;
        tuple.serialize_element(self.name.as_str())?;
        tuple.serialize_element(&self.attrs)?;
        tuple.serialize_element(serde_bytes::Bytes::new(&self.attrs_other))?;
        tuple.serialize_element(&self.dropped_attrs)?;
        tuple.end()
    }
}

struct EventVisitor;

impl<'de> Visitor<'de> for EventVisitor {
    type Value = FetchedEventTuple;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "a {EVENT_TUPLE_ELEMENTS}-element span-event tuple")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        const TUPLE: &str = "span-event";
        Ok(FetchedEventTuple {
            // `UInt64` since the write side stopped saturating it: a read
            // at the old signed width would turn a value above the signed
            // maximum into a negative one.
            time_ns: element(&mut seq, TUPLE, "time_ns")?,
            name: element(&mut seq, TUPLE, "name")?,
            attrs: element(&mut seq, TUPLE, "attrs")?,
            // The byte path: a plain byte vector would demand an array of
            // integers and the fetch would be refused.
            attrs_other: element::<_, ByteBuf>(&mut seq, TUPLE, "attrs_other")?,
            dropped_attrs: element(&mut seq, TUPLE, "dropped_attrs")?,
        })
    }
}

impl<'de> Deserialize<'de> for FetchedEventTuple {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_tuple(EVENT_TUPLE_ELEMENTS, EventVisitor)
    }
}

// --- the links element --------------------------------------------------

impl Serialize for FetchedLinkTuple {
    /// See [`FetchedEventTuple::serialize`].
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeTuple;
        let mut tuple = serializer.serialize_tuple(LINK_TUPLE_ELEMENTS)?;
        tuple.serialize_element(serde_bytes::Bytes::new(&self.trace_id))?;
        tuple.serialize_element(serde_bytes::Bytes::new(&self.span_id))?;
        tuple.serialize_element(self.trace_state.as_str())?;
        tuple.serialize_element(&self.flags)?;
        tuple.serialize_element(&self.attrs)?;
        tuple.serialize_element(serde_bytes::Bytes::new(&self.attrs_other))?;
        tuple.serialize_element(&self.dropped_attrs)?;
        tuple.end()
    }
}

struct LinkVisitor;

impl<'de> Visitor<'de> for LinkVisitor {
    type Value = FetchedLinkTuple;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "a {LINK_TUPLE_ELEMENTS}-element span-link tuple")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        const TUPLE: &str = "span-link";
        Ok(FetchedLinkTuple {
            // Both ids are `String` columns holding whatever bytes the
            // sender sent, so both take the byte path.
            trace_id: element::<_, ByteBuf>(&mut seq, TUPLE, "trace_id")?,
            span_id: element::<_, ByteBuf>(&mut seq, TUPLE, "span_id")?,
            trace_state: element(&mut seq, TUPLE, "trace_state")?,
            flags: element(&mut seq, TUPLE, "flags")?,
            attrs: element(&mut seq, TUPLE, "attrs")?,
            attrs_other: element::<_, ByteBuf>(&mut seq, TUPLE, "attrs_other")?,
            dropped_attrs: element(&mut seq, TUPLE, "dropped_attrs")?,
        })
    }
}

impl<'de> Deserialize<'de> for FetchedLinkTuple {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_tuple(LINK_TUPLE_ELEMENTS, LinkVisitor)
    }
}

// --- the span element ---------------------------------------------------

impl Serialize for FetchedSpanTuple {
    /// See [`FetchedEventTuple::serialize`].
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeTuple;
        let mut tuple = serializer.serialize_tuple(SPAN_TUPLE_ELEMENTS)?;
        tuple.serialize_element(&self.span_id)?;
        tuple.serialize_element(&self.parent_span_id)?;
        tuple.serialize_element(&self.start_ns)?;
        tuple.serialize_element(&self.end_ns)?;
        tuple.serialize_element(self.service.as_str())?;
        tuple.serialize_element(&self.resource_id)?;
        tuple.serialize_element(self.name.as_str())?;
        tuple.serialize_element(&self.kind)?;
        tuple.serialize_element(&self.status_code)?;
        tuple.serialize_element(self.status_message.as_str())?;
        tuple.serialize_element(self.trace_state.as_str())?;
        tuple.serialize_element(&self.flags)?;
        tuple.serialize_element(self.scope_name.as_str())?;
        tuple.serialize_element(self.scope_version.as_str())?;
        tuple.serialize_element(&self.scope_attrs)?;
        tuple.serialize_element(&self.attrs)?;
        tuple.serialize_element(serde_bytes::Bytes::new(&self.attrs_other))?;
        tuple.serialize_element(&self.dropped_attrs)?;
        tuple.serialize_element(&self.events)?;
        tuple.serialize_element(&self.dropped_events)?;
        tuple.serialize_element(&self.links)?;
        tuple.serialize_element(&self.dropped_links)?;
        tuple.serialize_element(self.scope_schema_url.as_str())?;
        tuple.serialize_element(&self.scope_dropped_attrs)?;
        tuple.serialize_element(serde_bytes::Bytes::new(&self.scope_attrs_other))?;
        tuple.end()
    }
}

struct SpanVisitor;

impl<'de> Visitor<'de> for SpanVisitor {
    type Value = FetchedSpanTuple;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "a {SPAN_TUPLE_ELEMENTS}-element span tuple")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        const TUPLE: &str = "span";
        Ok(FetchedSpanTuple {
            span_id: element(&mut seq, TUPLE, "span_id")?,
            parent_span_id: element(&mut seq, TUPLE, "parent_span_id")?,
            start_ns: element(&mut seq, TUPLE, "start_ns")?,
            end_ns: element(&mut seq, TUPLE, "end_ns")?,
            service: element(&mut seq, TUPLE, "service")?,
            resource_id: element(&mut seq, TUPLE, "resource_id")?,
            name: element(&mut seq, TUPLE, "name")?,
            // The protocol's own signed values. A read at the old
            // unsigned byte width would refuse the row, and a read at a
            // narrower signed one would truncate silently.
            kind: element(&mut seq, TUPLE, "kind")?,
            status_code: element(&mut seq, TUPLE, "status_code")?,
            status_message: element(&mut seq, TUPLE, "status_message")?,
            trace_state: element(&mut seq, TUPLE, "trace_state")?,
            flags: element(&mut seq, TUPLE, "flags")?,
            scope_name: element(&mut seq, TUPLE, "scope_name")?,
            scope_version: element(&mut seq, TUPLE, "scope_version")?,
            scope_attrs: element(&mut seq, TUPLE, "scope_attrs")?,
            attrs: element(&mut seq, TUPLE, "attrs")?,
            attrs_other: element::<_, ByteBuf>(&mut seq, TUPLE, "attrs_other")?,
            dropped_attrs: element(&mut seq, TUPLE, "dropped_attrs")?,
            events: element(&mut seq, TUPLE, "events")?,
            dropped_events: element(&mut seq, TUPLE, "dropped_events")?,
            links: element(&mut seq, TUPLE, "links")?,
            dropped_links: element(&mut seq, TUPLE, "dropped_links")?,
            scope_schema_url: element(&mut seq, TUPLE, "scope_schema_url")?,
            scope_dropped_attrs: element(&mut seq, TUPLE, "scope_dropped_attrs")?,
            scope_attrs_other: element::<_, ByteBuf>(&mut seq, TUPLE, "scope_attrs_other")?,
        })
    }
}

impl<'de> Deserialize<'de> for FetchedSpanTuple {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_tuple(SPAN_TUPLE_ELEMENTS, SpanVisitor)
    }
}

// --- the resources element ----------------------------------------------

impl Serialize for FetchedResourceTuple {
    /// See [`FetchedEventTuple::serialize`].
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeTuple;
        let mut tuple = serializer.serialize_tuple(RESOURCE_TUPLE_ELEMENTS)?;
        tuple.serialize_element(&self.resource_id)?;
        tuple.serialize_element(&self.attrs)?;
        tuple.serialize_element(serde_bytes::Bytes::new(&self.attrs_other))?;
        tuple.serialize_element(&self.dropped_attrs)?;
        tuple.serialize_element(self.schema_url.as_str())?;
        tuple.serialize_element(serde_bytes::Bytes::new(&self.entity_refs))?;
        tuple.end()
    }
}

struct ResourceVisitor;

impl<'de> Visitor<'de> for ResourceVisitor {
    type Value = FetchedResourceTuple;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "a {RESOURCE_TUPLE_ELEMENTS}-element resource tuple")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        const TUPLE: &str = "resource";
        Ok(FetchedResourceTuple {
            resource_id: element(&mut seq, TUPLE, "resource_id")?,
            attrs: element(&mut seq, TUPLE, "attrs")?,
            attrs_other: element::<_, ByteBuf>(&mut seq, TUPLE, "attrs_other")?,
            dropped_attrs: element(&mut seq, TUPLE, "dropped_attrs")?,
            schema_url: element(&mut seq, TUPLE, "schema_url")?,
            entity_refs: element::<_, ByteBuf>(&mut seq, TUPLE, "entity_refs")?,
        })
    }
}

impl<'de> Deserialize<'de> for FetchedResourceTuple {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_tuple(RESOURCE_TUPLE_ELEMENTS, ResourceVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clickhouse::_priv::{deserialize_row_unvalidated, serialize_row_unvalidated};
    use clickhouse::error::Error;
    use pulsus_clickhouse::json_column::{TraceJsonEntry, TraceJsonScalar, TraceJsonValue};

    /// The three row types' column names and counts are the three
    /// statements' projection aliases, which is what the bench's
    /// stage-name reader compares against.
    #[test]
    fn each_row_types_column_names_are_its_statements_aliases() {
        assert_eq!(
            <IndexedFetchRow as Row>::COLUMN_NAMES,
            ["index_rows", "bucket_count", "spans", "resources"]
        );
        assert_eq!(<WideFetchRow as Row>::COLUMN_NAMES, ["spans", "resources"]);
        assert_eq!(
            <FallbackFetchRow as Row>::COLUMN_NAMES,
            ["spans", "resources"]
        );
    }

    /// The four nested tuple arities, beside the projection they have to
    /// agree with.
    #[test]
    fn the_nested_tuple_arities_are_the_projections() {
        assert_eq!(SPAN_TUPLE_ELEMENTS, 25);
        assert_eq!(RESOURCE_TUPLE_ELEMENTS, 6);
        assert_eq!(EVENT_TUPLE_ELEMENTS, 5);
        assert_eq!(LINK_TUPLE_ELEMENTS, 7);
    }

    /// One JSON column with all ten kinds of value. The first string's
    /// length takes two bytes.
    fn every_kind_of_value() -> JsonColumn {
        let values = [
            TraceJsonValue::Scalar(TraceJsonScalar::Str("t".repeat(200))),
            TraceJsonValue::Scalar(TraceJsonScalar::Bool(true)),
            TraceJsonValue::Scalar(TraceJsonScalar::Int(-7)),
            TraceJsonValue::Scalar(TraceJsonScalar::Double(1.5)),
            TraceJsonValue::StrArray(vec!["a".into(), "b".into()]),
            TraceJsonValue::IntArray(vec![1, -2]),
            TraceJsonValue::DoubleArray(vec![1.5, 2.5]),
            TraceJsonValue::BoolArray(vec![true, false]),
            TraceJsonValue::MixedArray(vec![
                TraceJsonScalar::Str("a".into()),
                TraceJsonScalar::Int(1),
            ]),
            TraceJsonValue::EmptyArray,
        ];
        JsonColumn::from_entries(
            values
                .into_iter()
                .enumerate()
                .map(|(place, value)| TraceJsonEntry {
                    path: format!("key{place}"),
                    value,
                })
                .collect(),
        )
    }

    fn row_with_every_json_column_filled() -> IndexedFetchRow {
        let bytes = || ByteBuf::from(vec![9u8, 8, 7]);
        IndexedFetchRow {
            index_rows: 1,
            bucket_count: 1,
            spans: vec![FetchedSpanTuple {
                span_id: [1; 8],
                parent_span_id: [2; 8],
                start_ns: 1,
                end_ns: 2,
                service: "service".into(),
                resource_id: 3,
                name: "name".into(),
                kind: 1,
                status_code: 0,
                status_message: "message".into(),
                trace_state: "state".into(),
                flags: 0,
                scope_name: "scope".into(),
                scope_version: "1".into(),
                scope_attrs: every_kind_of_value(),
                attrs: every_kind_of_value(),
                attrs_other: bytes(),
                dropped_attrs: 0,
                events: vec![FetchedEventTuple {
                    time_ns: 1,
                    name: "event".into(),
                    attrs: every_kind_of_value(),
                    attrs_other: bytes(),
                    dropped_attrs: 0,
                }],
                dropped_events: 0,
                links: vec![FetchedLinkTuple {
                    trace_id: bytes(),
                    span_id: bytes(),
                    trace_state: "state".into(),
                    flags: 0,
                    attrs: every_kind_of_value(),
                    attrs_other: bytes(),
                    dropped_attrs: 0,
                }],
                dropped_links: 0,
                scope_schema_url: "url".into(),
                scope_dropped_attrs: 0,
                scope_attrs_other: bytes(),
            }],
            resources: vec![FetchedResourceTuple {
                resource_id: 3,
                attrs: every_kind_of_value(),
                attrs_other: bytes(),
                dropped_attrs: 0,
                schema_url: "url".into(),
                entity_refs: bytes(),
            }],
        }
    }

    /// Issue #1120: a trace comes as one row over many blocks, and a block
    /// may end inside any value. The client reads the next block only on its
    /// own `NotEnoughData`, so no cut may give another error.
    #[test]
    fn a_trace_answer_cut_at_any_byte_asks_for_the_next_block() {
        let row = row_with_every_json_column_filled();
        let whole = serialize_row_unvalidated(&row).expect("encode");
        let wrong: Vec<(usize, String)> = (0..whole.len())
            .filter_map(|cut| {
                match deserialize_row_unvalidated::<IndexedFetchRow>(&mut &whole[..cut]) {
                    Err(Error::NotEnoughData) => None,
                    Err(error) => Some((cut, error.to_string())),
                    Ok(_) => Some((cut, "a row".to_string())),
                }
            })
            .collect();
        assert!(
            wrong.is_empty(),
            "{} of {} cuts, the first {:?}",
            wrong.len(),
            whole.len(),
            wrong[0]
        );

        let mut rest = &whole[..];
        let back = deserialize_row_unvalidated::<IndexedFetchRow>(&mut rest).expect("decode");
        assert_eq!(back, row);
        assert!(rest.is_empty());
    }
}

// --- the search statement's row (issue #590) ----------------------------

/// One row of [`super::search::search_sql`]: one returned trace, in the
/// statement's projection order and under its aliases.
///
/// The server reports the projected types as `FixedString(16)`, `String`,
/// `String`, `SimpleAggregateFunction(min, Int64)`, `Int64`, `Int64`,
/// `UInt64` and `Array(Tuple(FixedString(8), Int64, Int64, String,
/// Array(Tuple(UInt8, String, String))))` (`toTypeName` on 26.3.29.7). The driver's row decoder reads a
/// `SimpleAggregateFunction` as its inner type, so `start_ns` is an `i64`.
/// For a trace the per-trace table has not indexed, the left join gives
/// `root_service` and `root_name` empty and `start_ns` and `duration_ns`
/// zero.
#[derive(Debug, Clone, PartialEq, Row, Serialize, Deserialize)]
pub struct SearchTraceRow {
    pub trace_id: [u8; 16],
    pub root_service: String,
    pub root_name: String,
    pub start_ns: i64,
    pub duration_ns: i64,
    /// The newest matching span's start: the order's key.
    pub last: i64,
    /// The matching spans of the trace in the window, before the `spss`
    /// cap.
    pub matched: u64,
    /// The first `spss` matching spans by `(start_ns, span_id)`.
    pub spans: Vec<SearchSpanTuple>,
}

/// One element of [`SearchTraceRow::spans`], in the tuple's order. Its
/// `Deserialize` goes through `deserialize_tuple` for the reason the
/// module doc gives.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchSpanTuple {
    pub span_id: [u8; 8],
    pub start_ns: i64,
    pub duration_ns: i64,
    pub service: String,
    /// The span's projected values, one per projection group whose
    /// condition held for it, in group order (issue #591).
    pub projected: Vec<SearchProjected>,
}

/// See [`SPAN_TUPLE_ELEMENTS`].
pub const SEARCH_SPAN_TUPLE_ELEMENTS: usize = 5;

/// One projected value of a matched span (issue #591): its projection
/// group (1-based), the value as text, and the kind it decodes as — a
/// stored type name, `String` or `Bool`.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchProjected {
    pub group: u8,
    pub value: String,
    pub kind: String,
}

/// See [`SPAN_TUPLE_ELEMENTS`].
pub const SEARCH_PROJECTED_TUPLE_ELEMENTS: usize = 3;

impl Serialize for SearchProjected {
    /// See [`FetchedEventTuple::serialize`].
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeTuple;
        let mut tuple = serializer.serialize_tuple(SEARCH_PROJECTED_TUPLE_ELEMENTS)?;
        tuple.serialize_element(&self.group)?;
        tuple.serialize_element(self.value.as_str())?;
        tuple.serialize_element(self.kind.as_str())?;
        tuple.end()
    }
}

struct SearchProjectedVisitor;

impl<'de> Visitor<'de> for SearchProjectedVisitor {
    type Value = SearchProjected;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "a {SEARCH_PROJECTED_TUPLE_ELEMENTS}-element projected value tuple"
        )
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        const TUPLE: &str = "projected value";
        Ok(SearchProjected {
            group: element(&mut seq, TUPLE, "group")?,
            value: element(&mut seq, TUPLE, "value")?,
            kind: element(&mut seq, TUPLE, "kind")?,
        })
    }
}

impl<'de> Deserialize<'de> for SearchProjected {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_tuple(SEARCH_PROJECTED_TUPLE_ELEMENTS, SearchProjectedVisitor)
    }
}

impl Serialize for SearchSpanTuple {
    /// See [`FetchedEventTuple::serialize`].
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeTuple;
        let mut tuple = serializer.serialize_tuple(SEARCH_SPAN_TUPLE_ELEMENTS)?;
        tuple.serialize_element(&self.span_id)?;
        tuple.serialize_element(&self.start_ns)?;
        tuple.serialize_element(&self.duration_ns)?;
        tuple.serialize_element(self.service.as_str())?;
        tuple.serialize_element(&self.projected)?;
        tuple.end()
    }
}

struct SearchSpanVisitor;

impl<'de> Visitor<'de> for SearchSpanVisitor {
    type Value = SearchSpanTuple;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "a {SEARCH_SPAN_TUPLE_ELEMENTS}-element search span tuple"
        )
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        const TUPLE: &str = "search span";
        Ok(SearchSpanTuple {
            span_id: element(&mut seq, TUPLE, "span_id")?,
            start_ns: element(&mut seq, TUPLE, "start_ns")?,
            duration_ns: element(&mut seq, TUPLE, "duration_ns")?,
            service: element(&mut seq, TUPLE, "service")?,
            projected: element(&mut seq, TUPLE, "projected")?,
        })
    }
}

impl<'de> Deserialize<'de> for SearchSpanTuple {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_tuple(SEARCH_SPAN_TUPLE_ELEMENTS, SearchSpanVisitor)
    }
}

/// One row of the grouped search statement (issue #592 part 2): the
/// trace's columns as [`SearchTraceRow`], and its `by()` groups, in the
/// order their first span appeared.
#[derive(Debug, Clone, PartialEq, Row, Serialize, Deserialize)]
pub struct SearchGroupedRow {
    pub trace_id: [u8; 16],
    pub root_service: String,
    pub root_name: String,
    pub start_ns: i64,
    pub duration_ns: i64,
    pub last: i64,
    pub matched: u64,
    pub spans: Vec<SearchSpanTuple>,
    pub groups: Vec<SearchGroupTuple>,
}

/// One element of [`SearchGroupedRow::groups`], in the tuple's order: the
/// spanset's response attributes as `(text, type)` in the pipeline's
/// written order (`""` the type of a column key), the spans of the group
/// that every stage kept, before the `spss` cap, and its first `spss`
/// spans.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchGroupTuple {
    pub attrs: Vec<(String, String)>,
    pub matched: u64,
    pub spans: Vec<SearchSpanTuple>,
}

/// See [`SPAN_TUPLE_ELEMENTS`].
pub const SEARCH_GROUP_TUPLE_ELEMENTS: usize = 3;

impl Serialize for SearchGroupTuple {
    /// See [`FetchedEventTuple::serialize`].
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeTuple;
        let mut tuple = serializer.serialize_tuple(SEARCH_GROUP_TUPLE_ELEMENTS)?;
        tuple.serialize_element(&self.attrs)?;
        tuple.serialize_element(&self.matched)?;
        tuple.serialize_element(&self.spans)?;
        tuple.end()
    }
}

struct SearchGroupVisitor;

impl<'de> Visitor<'de> for SearchGroupVisitor {
    type Value = SearchGroupTuple;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "a {SEARCH_GROUP_TUPLE_ELEMENTS}-element search group tuple"
        )
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        const TUPLE: &str = "search group";
        Ok(SearchGroupTuple {
            attrs: element(&mut seq, TUPLE, "attrs")?,
            matched: element(&mut seq, TUPLE, "matched")?,
            spans: element(&mut seq, TUPLE, "spans")?,
        })
    }
}

impl<'de> Deserialize<'de> for SearchGroupTuple {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_tuple(SEARCH_GROUP_TUPLE_ELEMENTS, SearchGroupVisitor)
    }
}
