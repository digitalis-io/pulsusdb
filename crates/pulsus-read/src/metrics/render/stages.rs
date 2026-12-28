//! Issue #989 step P8a: an aggregate's statement, written from its stages.
//! Each stage gives rows `(sn, gi, v)`: a number of the stage's
//! [`SeriesTable`](super::super::series_table::SeriesTable), a step's index
//! and a value. Number 0 is no series: its rows are facts of the statement,
//! told apart by their `gi`.

use super::super::grouped::{PushedRangeFn, RangeAggOp, ScalarSteps};
use super::grouped::{
    self, SideSeries, SideSql, agg_with_carrier, carries, grouped_value, level_steps, range_window,
    series_windows, value_text, values_in_order,
};
use super::names::{Col, SERIES_IDS, TableName, member};
use super::routed::{hist_n, hist_part};
use super::sample;
use super::tenancy::{TenantLit, sql_text, table_read};

/// The number of the series `fingerprint` is.
const NUMBER: &str =
    "transform(fingerprint, series_ids, arrayEnumerate(series_ids), toUInt32(0)) AS sn";

/// The `gi` past the grid's of the facts beside a level's built point
/// (`grid_n`): native histograms met by the node, and by any selector the
/// guard for levels covers.
pub const NODE_HISTOGRAMS: u32 = 1;
pub const SCOPE_HISTOGRAMS: u32 = 2;

/// One aggregate over one leaf.
pub struct FoldSql<'a> {
    /// The leaf's read, its series those of the table sent beside the
    /// statement ([`Self::lists`]).
    pub side: SideSql<'a>,
    pub op: RangeAggOp,
    pub steps: &'a ScalarSteps,
    pub hist_samples_table: &'a str,
    /// Read at a level: the histogram counts of its scope.
    pub hist_parts: Option<&'a str>,
}

impl FoldSql<'_> {
    /// The table sent beside the statement: the leaf's series, each with its
    /// number and group. The leaf's side holds its one name.
    ///
    /// # Panics
    ///
    /// When the side's series are not a table's.
    pub fn lists(&self) -> TableName {
        match self.side.series {
            SideSeries::Table { name, .. } => name,
            other => panic!("a fold's series are a table's, not {other:?}"),
        }
    }
}

/// The statement: leaf, numbers applied to its value, fold, send.
pub fn fold_statement(fold: &FoldSql<'_>) -> String {
    let side = &fold.side;
    let grid = side.grid;
    let carrier = carries(side);
    // Its histograms are counted where its samples are read.
    let own_window = match side.level {
        Some(_) => side.window,
        None => range_window(grid, side.range_ms),
    };
    let own = hist_part(side.series.set(), own_window);
    let parts = fold.hist_parts.unwrap_or(&own);
    let lit = TenantLit::of(side.tenant);
    let hist_read = table_read(fold.hist_samples_table, None, &lit);
    let leaf = match &side.level {
        Some(level) => level_steps(side, level, grid.ahead_of(side.grid), Some(NUMBER)),
        None => raw_leaf(side),
    };
    let rows = folded(&leaf, fold.op, fold.steps, carrier);
    // The node's own count, apart where the scope has another selector.
    let own_n = std::fmt::from_fn(|f| match parts == own {
        true => f.write_str("hist_n"),
        false => write!(
            f,
            "ifNull((SELECT count() FROM {} WHERE {} AND {own}), 0)",
            hist_read.from(),
            hist_read.org()
        ),
    });
    let facts = std::fmt::from_fn(|f| {
        write!(f, "(grid_n + {NODE_HISTOGRAMS}, {own_n})")?;
        match fold.hist_parts {
            Some(_) => write!(f, ", (grid_n + {SCOPE_HISTOGRAMS}, hist_n)"),
            None => Ok(()),
        }
    });
    sql_text(format_args!(
        "WITH {start} AS grid_start, {step} AS grid_step, {points} AS grid_n,
  (SELECT arraySort(groupArray((rank, fp, toUInt32(labels)))) FROM {lists}) AS series,
  series.2 AS {SERIES_IDS},
  series.3 AS grouped,
  {hist}
{rows}
UNION ALL
SELECT toUInt32(0) AS sn, CAST([{facts}], 'Array(Tuple(UInt32, Float64))') AS points
WHERE hist_n > 0",
        start = grid.start_ms,
        step = grid.step_ms,
        points = grid.points,
        lists = fold.lists().as_str(),
        hist = hist_n(table_read(fold.hist_samples_table, None, &lit), parts),
    ))
}

/// A raw leaf: each series' value at each step.
fn raw_leaf(side: &SideSql<'_>) -> String {
    let range = side.range_ms.to_string();
    let window = range_window(side.grid, side.range_ms);
    let lit = TenantLit::of(side.tenant);
    let reads = table_read(side.samples_table, None, &lit);
    let gather = sql_text(format_args!(
        "SELECT fingerprint, arraySort(arrayZip(groupArray(unix_milli), arrayMap(v -> reinterpretAsUInt64(v), groupArray(value)))) AS raw
FROM {}
WHERE {} AND {} AND {}
  AND reinterpretAsUInt64(value) != {} AND hist_n = 0
GROUP BY fingerprint",
        reads.from(),
        reads.org(),
        sample::window_predicate(window.0, window.1),
        member(Col::Fp, side.series.set()),
        grouped::STALE_NAN_DECIMAL,
    ));
    let keep = if matches!(side.func, PushedRangeFn::Irate) {
        format!("\nWHERE t_p > grid_start + gi * grid_step - {range} AND t_l != t_p")
    } else {
        String::new()
    };
    format!(
        "SELECT sn, toUInt32(st.4) AS gi,
  st.1.2 AS i_f, st.1.1 AS t_f, st.1.3 AS y_f, st.2.2 AS i_l, st.2.1 AS t_l, st.2.3 AS y_l, st.3 AS result,
{value}
FROM (
{windows}
){keep}",
        value = value_text(side.func, &range, side.scale),
        windows = series_windows(&gather, "", Some(NUMBER), &range, side.func),
    )
}

/// The fold, and what is sent: a group's row holds its points in step order,
/// each `op` over the group's values in number order. With a carrier, number
/// 0's least value is passed on.
fn folded(rows: &str, op: RangeAggOp, steps: &ScalarSteps, carrier: bool) -> String {
    let (value, kept) = grouped_value(steps, carrier);
    let agg = agg_with_carrier(op, carrier);
    let values = values_in_order(&value, "sn");
    format!(
        "SELECT g AS sn, arraySort(groupArray((gi, agg))) AS points
FROM (
SELECT g, gi,
{agg}
FROM (
  SELECT grouped[sn] AS g, gi, {values}
  FROM (
{rows}
  ){kept}
  GROUP BY g, gi
)
)
GROUP BY g"
    )
}
