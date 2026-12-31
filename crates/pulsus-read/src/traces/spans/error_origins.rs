//! The error-origins statement over the error-span table (issue #871).
//!
//! An error span is an **origin** when no error span of its trace names it as
//! its parent, and **propagated** otherwise. Both sides of that question are
//! error spans, so the statement reads `error_spans` and nothing else: the
//! set of parents the error spans name, and the error spans, each counted by
//! whether it is in that set. One link is followed, so no loop can hold it.
//!
//! A client half and a server half stored under one span id are one call, and
//! the client half is propagated when the server half is an error: the set
//! also holds each server half's own id, under a key of its own. The set is
//! written twice in the text and built once.
//!
//! The set holds 64-bit hashes of the trace and span id. Among ten million
//! error spans, the chance that one origin meets another span's hash is under
//! one in a hundred thousand.
//!
//! Spans of `[start, end)` are counted. Children are read up to
//! [`CHILD_READ_NS`] past `end`, so that a span near the end of the window is
//! told apart as it would be in a longer one.
//!
//! Pure SQL builder: no `ChClient`, no I/O. The window and step are integers,
//! the grouping is a closed set and the table is the configured name; none is
//! client text.

use pulsus_traceql::SpanKindValue;

use super::graph::{GraphStep, GraphWindow};
use crate::traces::sql_text::{KIND_NAME, kind_code, names_a_parent};
use crate::traces::tenant_scope::TenantTerm;
use crate::traces::window_sql::WindowSql;

/// How far past the window's end children are read: one bucket of the error
/// spans' sorting key.
pub const CHILD_READ_NS: i64 = crate::traces::window_sql::RECENT_BUCKET_NS;

/// What the counts are kept apart by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorGroup {
    Service,
    Operation,
    Kind,
}

/// Each group's name, in a request and in the answer, and its text over an
/// `error_spans` row.
const GROUPS: [(ErrorGroup, &str, &str); 3] = [
    (ErrorGroup::Service, "service", "service"),
    (ErrorGroup::Operation, "operation", "name"),
    (ErrorGroup::Kind, "kind", KIND_NAME),
];

impl ErrorGroup {
    pub fn from_name(name: &str) -> Option<Self> {
        GROUPS
            .iter()
            .find_map(|(group, known, _)| (*known == name).then_some(*group))
    }

    pub fn name(self) -> &'static str {
        GROUPS[self as usize].1
    }

    fn column(self) -> &'static str {
        GROUPS[self as usize].2
    }
}

/// One request: the window whose error spans are counted, the step, and the
/// groups in the order they were asked for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErrorOriginsRequest {
    pub window: GraphWindow,
    pub step: Option<GraphStep>,
    pub by: Vec<ErrorGroup>,
}

impl ErrorOriginsRequest {
    /// The most groups the answer carries, the service graph's cap.
    pub fn group_cap(&self) -> u64 {
        super::graph::answer_cap(self.window, self.step)
    }
}

/// The statement: one row per group, `(by, steps)`, the most origins first,
/// and one row more than `max_groups`. A step is `(start, origin,
/// propagated)`; without a step there is one, at `0`.
///
/// On a cluster `error_spans` is the routing table. A trace is on one shard,
/// so under `distributed_product_mode = 'local'` each shard builds the set of
/// its own spans' parents and only the counts are sent on.
pub fn error_origins_sql(
    tenant: &TenantTerm,
    request: &ErrorOriginsRequest,
    error_spans: &str,
    max_groups: u64,
) -> String {
    let GraphWindow { start_ns, end_ns } = request.window;
    let window = |end_ns: i64| {
        let read = WindowSql::start_closed_end_open(start_ns, end_ns);
        format!(
            "WHERE {tenant} AND {}\n\
            \x20 AND {}\n\
            \x20 AND {}",
            read.span_time_clause(),
            read.span_bucket_clause(),
            read.span_day_clause()
        )
    };
    // A window wholly past retention is empty, and so is its children's.
    let read_end_ns = if end_ns > start_ns {
        end_ns.saturating_add(CHILD_READ_NS)
    } else {
        end_ns
    };
    let (server, client) = (
        kind_code(SpanKindValue::Server),
        kind_code(SpanKindValue::Client),
    );
    let has_parent = names_a_parent("parent_span_id", "span_id");
    let named = format!(
        "SELECT arrayJoin(arrayConcat(if({has_parent}, [cityHash64(trace_id, parent_span_id)], []),\n\
        \x20      if(kind = {server}, [cityHash64(trace_id, span_id, 'server')], [])))\n\
        FROM {error_spans}\n\
        {}",
        window(read_end_ns)
    );
    let columns: Vec<&str> = request.by.iter().map(|group| group.column()).collect();
    let step = request.step.map_or_else(
        || "toInt64(0)".to_string(),
        |step| step.start_ms_sql("start_ns"),
    );
    format!(
        "SELECT by, arraySort(groupArray((step, origins, passed_on))) AS steps\n\
        FROM (\n\
        WITH cityHash64(trace_id, span_id) IN (\n{named}\n) OR (kind = {client} AND cityHash64(trace_id, span_id, 'server') IN (\n{named}\n)) AS passed\n\
        SELECT [{}] AS by, {step} AS step, countIf(NOT passed) AS origins, countIf(passed) AS passed_on\n\
        FROM {error_spans} FINAL\n\
        {}\n\
        GROUP BY by, step\n\
        )\n\
        GROUP BY by\n\
        ORDER BY sum(origins) DESC, sum(passed_on) DESC, by ASC\n\
        {}",
        columns.join(", "),
        window(end_ns),
        super::graph::capped_limit(max_groups)
    )
}
