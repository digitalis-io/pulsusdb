//! Issue #549: the grouped instant read's statement builders — pure,
//! `data -> String`, no `ChClient` and no I/O, the same contract
//! [`super::sample`] holds for the per-sample fetch.
//!
//! # What the statement returns
//!
//! One row per **run**: a maximal stretch of consecutive grid indices
//! over which one group's answer does not change.
//!
//! ```text
//! grid index   0    1    2    3    4    5    6    7
//! group 0      7    7    7    9    9    9    9    7
//!              \_________/    \____________/    \_/
//!               run 1          run 2            run 3
//!
//! rows returned:   (gid 0, 0..2, 7)  (gid 0, 3..6, 9)  (gid 0, 7..7, 7)
//! ```
//!
//! Three rows where the unpushed route fetches every sample of every
//! member series and reduces them in this process. The encoding is a run
//! rather than a value per grid point because the answer IS a step
//! function: a sample stays the series' most recent one until the next
//! arrives or the lookback expires, so a step finer than the scrape
//! repeats itself.
//!
//! # The layers, bottom to top
//!
//! ```text
//! the union        one row per stored sample, both channels, with a
//!       |          stale flag
//! leadInFrame      cover_end = the first millisecond this sample stops
//!       |          being its series' most recent one: the next sample's
//!       |          timestamp, or ts + lookback
//!       v
//! arrayJoin(range) the grid indices this sample covers. A stale sample
//!       |          still occupies its interval — it blocks the earlier
//!       |          sample — and is then dropped by `WHERE NOT stale`,
//!       v          which is the reference's rule: a stale marker makes
//!                  the series absent and does not fall back to an older
//!                  sample.
//! GROUP BY gi,gid  the reduction, one row per (grid index, group)
//!       v
//! two windows      consecutive rows carrying the same answer collapse
//!  + GROUP BY      into one run row
//! ```
//!
//! # Why the reference's extremum rule is written out
//!
//! Reaching for ClickHouse's own `max` returns a different answer from
//! ours. Measured on 26.3: `max` over `[NaN, 1, 3]` answers `nan` while
//! `[1, NaN, 3]` answers `3`, because a NaN accumulator is never
//! replaced and rows arrive in fingerprint order. The reference replaces
//! its accumulator when the comparison says to **or the accumulator is
//! NaN** (`promql/engine.go:3812-3828` @ `v3.13.0`/`40af9c2`; ours is
//! `crates/pulsus-promql/src/eval/aggregation.rs`'s `Min | Max, None`
//! arm), which as a set operation is: the extremum of the non-NaN
//! members, or NaN when there are none. Order-independent. The guarded
//! expression below answers `3` on every ordering and `nan` only when no
//! member is a number.
//!
//! NaN is reachable on this path — the write path preserves a stale
//! marker as a NaN payload — so this is not a hypothetical.
//!
//! **The NaN a group answers is the payload its members carried**, not a
//! manufactured one: the last NaN member in fold order, which is member
//! order, `(metric_name, fingerprint)` (issue #579 part 2).
//! `argMaxIf(v, <the member's position in fps>, NOT is_hist)` reproduces
//! that, and it is `argMax` under **both** `min` and `max` —
//! the rule selects the last member, not the extremum, so there is no
//! `argMinIf` variant.
//!
//! # The listed run statement's group key never enters SQL
//!
//! (A join's statement, [`join_aggregate_fetch`], computes its group key in
//! the statement instead: issue #579 part 4. So does a read whose
//! members statement R reads, the label index or a lookup,
//! [`grouped_fetch_by_mem`]: it computes its keys and group IDs inside the
//! statement, issue #989 step P4a2.)
//!
//! `gid` is assigned in our process by
//! [`pulsus_promql::group_key_of`] over the label sets the resolver
//! already returned, and reaches the statement as a parallel array
//! (`fps`/`gids`) consumed by `transform`. No label name, no label value
//! and no `by`/`without` list is rendered, so the three grouping forms
//! produce **byte-identical text** outside the `gids` array within one
//! [`RunForm`].

use std::borrow::Cow;

use pulsus_model::{FpLiteral, Tenant};

use pulsus_promql::{Grouping, KeptLabels};

use crate::logql::escape::ch_string;

use super::super::grouped::{
    FLOAT_FLAG, Grid, GridCall, GroupedOp, HIST_FLAG, JoinOp, Parameter, PushedRangeFn, RangeAggOp,
    RunForm, ScalarSteps,
};
use super::names::{Col, Set, TableName, member};
use super::routed::hist_n;
use super::sample;
use super::tenancy::{TenantLit, level_markers, level_rows, sql_text, table_read};

/// The `reinterpretAsUInt64` bit pattern of Prometheus's stale marker
/// (`pulsus_model::STALE_NAN_BITS`, `0x7FF0_0000_0000_0002`), as the
/// decimal literal ClickHouse compares against. Asserted equal to the
/// model constant in this module's tests rather than written twice and
/// hoped over.
pub(super) const STALE_NAN_DECIMAL: u64 = 9_218_868_437_227_405_314;

/// One statement over the whole member list (its caller passes the list
/// once; past the text cap the push declines).
///
/// `fps` and `gids` are parallel: `gids[i]` is the group id of `fps[i]`.
/// The caller has already established that the grid arithmetic cannot
/// overflow ([`super::super::stage::node_verdicts`] owns that guard and is the only
/// owner of it), and this function does not re-check it; it also does not
/// re-check the feature flag.
///
/// **Eight parameters, four of them interchangeable by type.** Transposing
/// `lower_excl_ms` and `upper_incl_ms`, or the two table names, compiles.
/// The signature is the one issue #549's plan specifies less its metric name (issue #623), so
/// what guards against a transposition is a test rather than the type
/// system — and **which test depends on where the transposition is**,
/// measured by making each one:
///
/// ```text
///   the two window arguments swapped      hermetic golden   live statement
///   INSIDE this builder                   2 red             red
///   at the call site in `exec.rs`         green             red
/// ```
///
/// The hermetic golden (`the_max_template_renders_this_statement` below)
/// calls this function with its own literals, so it cannot see a caller
/// passing the right function the wrong arguments. That is what
/// `crates/pulsus-read/tests/live_metrics_plan_parts.rs` is for: it reads
/// the statement back out of `system.query_log` and compares it against
/// text that test writes out itself.
#[allow(clippy::too_many_arguments)]
pub fn grouped_fetch(
    tenant: &Tenant,
    samples_table: &str,
    hist_samples_table: &str,
    fps: &[FpLiteral],
    gids: &[u32],
    grid: Grid,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
    op: GroupedOp,
    steps: &ScalarSteps,
    shape: RunShape,
) -> String {
    let fp_array = sample::render_fingerprint_array(fps);
    let gid_list = gids
        .iter()
        .map(u32::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let Grid {
        start_ms,
        step_ms,
        points,
        lookback_ms,
        ..
    } = grid;
    let (body, _) = run_body(
        tenant,
        samples_table,
        hist_samples_table,
        lower_excl_ms,
        upper_incl_ms,
        op,
        steps,
        None,
        shape,
    );
    format!(
        "WITH {start_ms} AS grid_start, {step_ms} AS grid_step, {points} AS grid_n, \
         {lookback_ms} AS lookback,\n\
         \x20    {fp_array} AS fps,\n\
         \x20    CAST([{gid_list}], 'Array(UInt32)') AS gids\n\
         {body}\n\
         ORDER BY gid, gi_start"
    )
}

/// Issue #989 step 9a: a run statement's body, decided by the caller once
/// and rendered as given: [`grouped_fetch`] makes no decision of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunShape {
    /// F3: a one-point grid whose window is exactly the lookback.
    Instant,
    /// A range grid: each reading copied onto every point it covers.
    PerPoint,
    /// P4r: a range grid of one member a group.
    PerSeries,
}

impl RunShape {
    /// A statement over a range grid in `form`.
    pub fn range(form: RunForm) -> RunShape {
        match form {
            RunForm::PerPoint => RunShape::PerPoint,
            RunForm::PerSeries => RunShape::PerSeries,
        }
    }

    /// A statement over `grid` and its window in `form`: F3 on a one-point
    /// grid whose window is exactly the lookback, else a range statement.
    pub fn of(grid: Grid, lower_excl_ms: i64, upper_incl_ms: i64, form: RunForm) -> RunShape {
        if is_instant(grid, lower_excl_ms, upper_incl_ms) {
            RunShape::Instant
        } else {
            RunShape::range(form)
        }
    }
}

/// Addendum 2 (F3): a one-point grid whose window is exactly the lookback.
pub(in crate::metrics) fn is_instant(grid: Grid, lower_excl_ms: i64, upper_incl_ms: i64) -> bool {
    grid.points == 1
        && lower_excl_ms == grid.start_ms - grid.lookback_ms
        && upper_incl_ms == grid.start_ms
}

/// Issue #989 step 6.1: a grouped run statement's float and histogram
/// samples in its window, each with its stale flag.
fn run_samples(
    tenant: &Tenant,
    samples_table: &str,
    hist_samples_table: &str,
    (lower_excl_ms, upper_incl_ms): (i64, i64),
    in_set: &str,
    in_order: &str,
) -> String {
    let window = sample::window_predicate(lower_excl_ms, upper_incl_ms);
    let lit = TenantLit::of(tenant);
    let samples = table_read(samples_table, None, &lit);
    let hist = table_read(hist_samples_table, None, &lit);
    sql_text(format_args!(
        "SELECT fingerprint, unix_milli AS ts, value AS v, CAST(0, 'UInt8') AS is_hist,\n\
         \x20                  reinterpretAsUInt64(value) = {STALE_NAN_DECIMAL} AS stale\n\
         \x20           FROM {samples_from}\n\
         \x20           WHERE {samples_org} AND {window} AND {set}{in_order}\n\
         \x20           UNION ALL\n\
         \x20           SELECT fingerprint, unix_milli AS ts, CAST(0, 'Float64') AS v, \
         CAST(1, 'UInt8') AS is_hist,\n\
         \x20                  reinterpretAsUInt64(sum) = {STALE_NAN_DECIMAL} AS stale\n\
         \x20           FROM {hist_from}\n\
         \x20           WHERE {hist_org} AND {window} AND {set}",
        set = member(Col::Fp, Set::List(in_set)),
        samples_from = samples.from(),
        samples_org = samples.org(),
        hist_from = hist.from(),
        hist_org = hist.org(),
    ))
}

/// P4r review: the one policy of how an op's runs compare and which flags
/// they carry, read by both run forms. `min`, `max` and every fold
/// compare a value by its bits (a NaN payload that does not change stays
/// one run, and `-0.` and `0.` differ) and carry the float and histogram
/// flags; `count` and `group` compare by value and carry none.
#[derive(Debug, Clone, Copy)]
struct RunPolicy {
    flags: bool,
    bitwise: bool,
}

impl RunPolicy {
    fn of(op: GroupedOp) -> Self {
        let bitwise = match op {
            GroupedOp::Min | GroupedOp::Max | GroupedOp::Fold(_) => true,
            GroupedOp::Count | GroupedOp::Group => false,
        };
        RunPolicy {
            flags: op.carries_flags(),
            bitwise,
        }
    }

    /// Whether values `left` and `right` differ.
    fn differs(self, left: &str, right: &str) -> String {
        if self.bitwise {
            format!("reinterpretAsUInt64({left}) != reinterpretAsUInt64({right})")
        } else {
            format!("{left} != {right}")
        }
    }

    /// Whether values `left` and `right` are the same.
    fn equals(self, left: &str, right: &str) -> String {
        if self.bitwise {
            format!("reinterpretAsUInt64({left}) = reinterpretAsUInt64({right})")
        } else {
            format!("{left} = {right}")
        }
    }

    /// A group's flags over its readings at one chart point.
    fn group_flags() -> String {
        format!(
            "toUInt8(if(countIf(NOT is_hist) > 0, {FLOAT_FLAG}, 0) + \
             if(countIf(is_hist) > 0, {HIST_FLAG}, 0))"
        )
    }

    /// One reading's flag: the float flag, or the histogram flag for a
    /// histogram reading.
    fn reading_flag() -> String {
        let step = HIST_FLAG - FLOAT_FLAG;
        let hist = if step == 1 {
            "is_hist".to_string()
        } else {
            format!("is_hist * {step}")
        };
        format!("toUInt8({FLOAT_FLAG} + {hist})")
    }
}

/// P4r review: the one definition of a reading's coverage, read by both
/// run forms. The chart-point index of `time`: the first point at or
/// after it, `grid_n` past the grid; `sep` is the layout between its two
/// parts, as each form writes it.
fn chart_index(time: &str, sep: &str) -> String {
    format!(
        "toUInt32(least(toInt64(grid_n),{sep}if({time} <= grid_start, 0, \
         intDiv({time} - grid_start + grid_step - 1, grid_step))))"
    )
}

/// A reading's coverage end: the next reading of its series (in the
/// window's order), or its lookback expiry, whichever is first; past the
/// window's end, the end plus the lookback.
fn cover_end(upper_incl_ms: i64) -> String {
    format!(
        "least(leadInFrame(ts, 1, toInt64({upper_incl_ms}) + lookback + 1) OVER (\n\
         \x20                   PARTITION BY fingerprint ORDER BY ts, is_hist, reinterpretAsUInt64(v)\n\
         \x20                   ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING),\n\
         \x20                 ts + lookback) AS cover_end"
    )
}

/// The run statement's body, `SELECT gid, min(gi) …` to `GROUP BY gid,
/// run`, over `fps` and `gids` defined by its caller's `WITH`: issue #549's
/// text, shared by [`grouped_fetch`] and, issue #904 part 6,
/// [`grouped_fetch_by_mem`], which passes `cap`: the series cap inside the
/// `IN` set (addendum 4).
/// Also returns the run's flags as the `arm` 5 row carries them.
///
/// Addendum 2 (F3): with `instant` — a one-point grid whose window is
/// exactly the lookback — the one sample covering the point is each series'
/// last in the window, so one `argMax` per series replaces the coverage
/// stage's window sort. Its key orders as the window's `ORDER BY ts,
/// is_hist, reinterpretAsUInt64(v)`: `ts` (non-negative, below 2⁶³) in bits
/// 65 to 127, `is_hist` in bit 64, the value's bits below.
#[allow(clippy::too_many_arguments)]
fn run_body(
    tenant: &Tenant,
    samples_table: &str,
    hist_samples_table: &str,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
    op: GroupedOp,
    steps: &ScalarSteps,
    guard: Option<&dyn std::fmt::Display>,
    shape: RunShape,
) -> (String, &'static str) {
    let instant = shape == RunShape::Instant;
    // Addendum 4 and P4a2, `grouped_fetch_by_mem` only: the cap guard and,
    // on a range grid, the run-form gate inside the `IN` set.
    let in_set = match guard {
        Some(guard) => format!("if({guard}, fps, CAST([], 'Array(UInt128)'))"),
        None => "fps".to_string(),
    };
    // The four templates differ in exactly these four fragments. Every
    // other character — the union, the coverage arithmetic, the run
    // windowing — is one text for all four.
    // The four templates differ in their value and in the run policy
    // (`RunPolicy`): whether the value compares by its bits, and whether
    // the runs carry flags.
    let policy = RunPolicy::of(op);
    let (outer_tail, carried, agg_tail) = if policy.flags {
        (
            ", any(flags) AS flags",
            ", flags",
            format!(",\n        {} AS flags", RunPolicy::group_flags()),
        )
    } else {
        ("", "", String::new())
    };
    let is_new = run_start(&policy, "", "\n              ");

    let (rank_made, rank_passed) = rank_columns(op);
    // F3 reads its window in the table's order (addendum 4).
    let in_order = if instant {
        "\n\x20           ORDER BY fingerprint, ts"
    } else {
        ""
    };

    let flags = if outer_tail.is_empty() {
        "toUInt8(0)"
    } else {
        "flags"
    };

    // The float and histogram samples of the window, each with its stale
    // flag.
    let samples = run_samples(
        tenant,
        samples_table,
        hist_samples_table,
        (lower_excl_ms, upper_incl_ms),
        &in_set,
        in_order,
    );
    // P4r: a range statement of one member a group answers each group from
    // its readings.
    if shape == RunShape::PerSeries {
        return (per_series_body(&samples, op, steps, upper_incl_ms), flags);
    }
    let coverage = if instant {
        let last = stepped(steps, "last.1");
        format!(
            "\x20     FROM (\n\
             \x20       SELECT transform(fingerprint, fps, gids, CAST(0, 'UInt32')) AS gid, \
             {rank_made}fingerprint,\n\
             \x20         {value} AS v, last.2 AS is_hist, toUInt32(0) AS gi\n\
             \x20       FROM (\n\
             \x20         SELECT fingerprint,\n\
             \x20           argMax((v, is_hist, stale), bitShiftLeft(toUInt128(ts), 65) + \
             bitShiftLeft(toUInt128(is_hist), 64)\n\
             \x20                  + toUInt128(reinterpretAsUInt64(v))) AS last\n\
             \x20         FROM (\n\
             \x20           {samples}\n\
             \x20         )\n\
             \x20         GROUP BY fingerprint\n\
             \x20       )\n\
             \x20       WHERE NOT {stale}\n\
             \x20     )",
            value = last.value,
            stale = stale_or_dropped("last.3", "last.2", last.kept.as_deref()),
        )
    } else {
        let sep = "\n\x20             ";
        let reading = Reading::of(steps, "is_hist");
        let range = format!(
            "range(\n\
             \x20           {},\n\
             \x20           {}\n\
             \x20         )",
            chart_index("ts", sep),
            chart_index("cover_end", sep)
        );
        format!(
            "\x20     FROM (\n\
             \x20       SELECT gid, {rank_passed}fingerprint, {value}, is_hist,\n\
             \x20         arrayJoin({range}) AS gi\n\
             \x20       FROM (\n\
             \x20         SELECT transform(fingerprint, fps, gids, CAST(0, 'UInt32')) AS gid, \
             {rank_made}fingerprint,\n\
             \x20           ts, v, is_hist, {stale},\n\
             \x20           {cover_end}\n\
             \x20         FROM (\n\
             \x20           {samples}\n\
             \x20         )\n\
             \x20       )\n\
             \x20       WHERE NOT stale\n\
             \x20     )",
            value = reading.value,
            stale = reading.stale,
            cover_end = cover_end(upper_incl_ms),
        )
    };

    let projection = std::fmt::from_fn(|formatter| {
        let agg = point_agg(op, ",\n           ", true);
        write!(formatter, "SELECT gid, gi,\n        {agg} AS agg{agg_tail}")
    });
    let points = PointRows {
        op,
        built: None,
        coverage: &coverage,
        projection: &projection,
        indent: "      ",
    };
    let body = run_assembly((outer_tail, carried), &is_new, &points, "");
    (body, flags)
}

/// P4r: the run body of a statement whose every group has one member
/// (plan-P4r §1): one row a reading that reaches a chart point, its stretch
/// the two chart-point indexes of today's coverage arithmetic, equal
/// neighbours merged per group by today's `is_new` test; the same columns
/// as [`run_body`]'s other forms. `samples` is [`run_samples`]' text.
fn per_series_body(
    samples: &str,
    op: GroupedOp,
    steps: &ScalarSteps,
    upper_incl_ms: i64,
) -> String {
    let reading = Reading::of(steps, "is_hist");
    let runs = per_series_runs(op);
    let out = runs.out;
    let zip = runs.zip;
    let head = std::fmt::from_fn(|formatter| {
        write!(
            formatter,
            "SELECT gid, run.1 AS gi_start, run.2 AS gi_end, run.3 AS agg{out}"
        )
    });
    let run = std::fmt::from_fn(|f| write!(f, "arrayJoin({zip})"));
    let source = std::fmt::from_fn(|f| write!(f, "            {samples}"));
    per_series_assembly(
        &runs,
        PerSeriesShape {
            head: &head,
            key: "",
            run: &run,
            cols: format_args!("gid, is_hist, {}", reading.value),
            extra: format_args!("ts, v, is_hist, {}", reading.stale),
            source: &source,
            keep: "",
        },
        &cover_end(upper_incl_ms),
    )
}

/// P4b: the slots of a per-series statement its callers fill: the outer
/// projection, the extra grouping key, the run expression, the stretch and
/// reading columns, the readings' source (indented) and a filter prefix.
struct PerSeriesShape<'a> {
    head: &'a dyn std::fmt::Display,
    key: &'a str,
    run: &'a dyn std::fmt::Display,
    cols: std::fmt::Arguments<'a>,
    extra: std::fmt::Arguments<'a>,
    source: &'a dyn std::fmt::Display,
    keep: &'a str,
}

/// P4b: a per-series statement's one shape, the raw and the level forms:
/// each reading's stretch over the chart points it covers (`cover_end`,
/// `chart_index`), the stale readings dropped, the stretches merged into
/// runs by [`per_series_runs`] one group at a time.
fn per_series_assembly(runs: &PerSeriesRuns, shape: PerSeriesShape<'_>, cover_end: &str) -> String {
    let PerSeriesRuns { val, kind, .. } = runs;
    let merge = runs.merge();
    let PerSeriesShape {
        head,
        key,
        run,
        cols,
        extra,
        source,
        keep,
    } = shape;
    let (lo, hi) = (chart_index("ts", " "), chart_index("cover_end", " "));
    format!(
        "{head}\n\
         FROM (\n\
         \x20 SELECT gid{key}, arraySort(groupArray((lo, toUInt32(hi - 1), {val}, {kind}))) AS s,\n\
         {merge}\
         \x20   {run} AS run\n\
         \x20 FROM (\n\
         \x20   SELECT {cols}, {lo} AS lo, {hi} AS hi\n\
         \x20   FROM (\n\
         \x20     SELECT transform(fingerprint, fps, gids, CAST(0, 'UInt32')) AS gid, {extra},\n\
         \x20       {cover_end}\n\
         \x20     FROM (\n\
         {source}\n\
         \x20     )\n\
         \x20   )\n\
         \x20   WHERE NOT stale\n\
         \x20 )\n\
         \x20 WHERE {keep}lo < hi\n\
         \x20 GROUP BY gid{key}\n\
         )"
    )
}

/// P4b: the per-series form's one merge, read by the raw and the level
/// statements: each reading's stretch `(lo, hi - 1, value, flag)` in `s`,
/// sorted; a stretch continues its run when it starts one point after the
/// run's end with the same value and flag (the op's [`RunPolicy`]).
struct PerSeriesRuns {
    val: &'static str,
    kind: String,
    out: &'static str,
    /// The value test of [`PerSeriesRuns::merge`] (`RunPolicy::equals`).
    same: String,
    zip: &'static str,
}

impl PerSeriesRuns {
    /// The stretches' columns and each stretch's `new` flag, written into
    /// the caller's statement.
    fn merge(&self) -> impl std::fmt::Display + '_ {
        let same = &self.same;
        std::fmt::from_fn(move |formatter| {
            write!(
                formatter,
                "\x20   arrayMap(x -> x.1, s) AS starts, arrayMap(x -> x.2, s) AS ends, \
                 arrayMap(x -> x.3, s) AS vals, arrayMap(x -> x.4, s) AS kinds,\n\
                 \x20   arrayMap((k, pe, a, pa, f, pf) -> toUInt8(k != pe + 1 OR NOT ({same}) OR f != pf),\n\
                 \x20     starts, arrayPushFront(arrayPopBack(ends), toUInt32(4294967295)), vals, \
                 arrayPushFront(arrayPopBack(vals), vals[1]),\n\
                 \x20     kinds, arrayPushFront(arrayPopBack(kinds), toUInt8(255))) AS new,\n"
            )
        })
    }
}

/// What [`range_agg_expression`] answers for a group of one member of value
/// `v`, by the same arithmetic: not `v` itself where the value is `-0.`, an
/// infinity or NaN. A histogram reading is 0: its node is discarded.
fn one_member_value(fold: RangeAggOp) -> &'static str {
    match fold {
        RangeAggOp::Sum | RangeAggOp::Avg => "if(is_hist, 0., v + 0.)",
        RangeAggOp::Stdvar => "if(is_hist, 0., 0. + v * (v - v))",
        RangeAggOp::Stddev => "if(is_hist, 0., sqrt(0. + v * (v - v)))",
        RangeAggOp::Quantile(_) => "if(is_hist, 0., v * 1. + v * 0.)",
        // Reached by a node with numbers inside it (step P5c).
        RangeAggOp::Min | RangeAggOp::Max => "if(is_hist, 0., v)",
        RangeAggOp::Count | RangeAggOp::Group => "1.",
    }
}

fn per_series_runs(op: GroupedOp) -> PerSeriesRuns {
    // One member a group: the group's value at a point is its reading.
    let val = match op {
        GroupedOp::Min | GroupedOp::Max => "if(is_hist, 0., v)",
        GroupedOp::Count | GroupedOp::Group => "toUInt32(1)",
        GroupedOp::Fold(fold) => one_member_value(fold),
    };
    let policy = RunPolicy::of(op);
    let (kind, out) = if policy.flags {
        (RunPolicy::reading_flag(), ", run.4 AS flags")
    } else {
        ("toUInt8(0)".to_string(), "")
    };
    let same = policy.equals("a", "pa");
    let zip = "arrayZip(arrayFilter((x, n) -> n = 1, starts, new), \
         arrayFilter((x, n) -> n = 1, ends, arrayPushBack(arrayPopFront(new), toUInt8(1))),\n\
         \x20     arrayFilter((x, n) -> n = 1, vals, new), arrayFilter((x, n) -> n = 1, kinds, new))";
    PerSeriesRuns {
        val,
        kind,
        out,
        same,
        zip,
    }
}

/// P4b: the frame a per-point statement numbers its runs over: a group's
/// points in grid order, up to the current one.
const RUN_FRAME: &str =
    "PARTITION BY gid ORDER BY gi ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW";

/// P4b: where a run starts, the one rule for the raw and the level
/// per-point statements: at a point that does not follow its group's
/// previous point, whose value differs from it (`RunPolicy::differs`), or,
/// when the runs carry flags, whose flags differ. `lead` names points that
/// always start one (the level node's carrier); `sep` is the caller's
/// layout.
fn run_start(policy: &RunPolicy, lead: &str, sep: &str) -> String {
    let with_flags = policy.flags;
    let flags = std::fmt::from_fn(|formatter| {
        if with_flags {
            write!(formatter, "{sep}OR flags != lagInFrame(flags) OVER w")
        } else {
            Ok(())
        }
    });
    format!(
        "toUInt8({lead}gi != lagInFrame(gi) OVER w + 1{sep}OR {}{flags}) AS is_new",
        policy.differs("agg", "lagInFrame(agg) OVER w")
    )
}

/// P4b: a per-point statement's runs, the one shape for the raw and the
/// level statements: `point_rows` (the caller's points, one row a group
/// and grid index, already indented) numbered into runs where
/// [`run_start`]'s `is_new` holds, each run one row `gid, gi_start,
/// gi_end, agg` and the carried columns (`outer`, `carried`). `indent`
/// prefixes each line this function writes.
fn run_assembly(
    (outer, carried): (&str, &str),
    is_new: &str,
    point_rows: &dyn std::fmt::Display,
    indent: &str,
) -> String {
    let margin = indent;
    format!(
        "{margin}SELECT gid, min(gi) AS gi_start, max(gi) AS gi_end, any(agg) AS agg{outer}\n\
         {margin}FROM (\n\
         {margin}  SELECT gid, gi, agg{carried},\n\
         {margin}    sum(is_new) OVER ({RUN_FRAME}) AS run\n\
         {margin}  FROM (\n\
         {margin}    SELECT gid, gi, agg{carried},\n\
         {margin}      {is_new}\n\
         {margin}    FROM (\n\
         {point_rows}\n\
         {margin}    )\n\
         {margin}    WINDOW w AS ({RUN_FRAME})\n\
         {margin}  )\n\
         {margin})\n\
         {margin}GROUP BY gid, run"
    )
}

/// The place in the member list of the series `fingerprint` names, the
/// evaluator's fold order.
fn member_rank(fingerprint: &str) -> String {
    format!("transform({fingerprint}, fps, arrayEnumerate(fps), toUInt32(0))")
}

/// The members' values at one point in member order, the input of
/// [`range_agg_expression`], for every statement that folds: a
/// floating-point sum or mean depends on the order it is taken in, so the
/// order is part of the answer. `value`
/// is a member's, over the rows' columns, and `rank` its place.
pub(super) fn values_in_order(value: &str, rank: &str) -> impl std::fmt::Display {
    std::fmt::from_fn(move |formatter| {
        write!(
            formatter,
            "arraySort((x, r) -> r, groupArray({value}), groupArray({rank})) AS vs"
        )
    })
}

/// Step P5c: the group stage's two parts over a range node's rows `gid,
/// rank, gi, v`: a member's value after the aggregate's numbers, for
/// [`values_in_order`], and the `WHERE` line that keeps the rows a filter
/// passes. With a carrier its row passes as it is.
pub(super) fn grouped_value(steps: &ScalarSteps, carrier: bool) -> (Cow<'static, str>, String) {
    let Stepped { value, kept } = stepped(steps, "v");
    let (value, spared) = if carrier && !steps.is_empty() {
        (
            Cow::Owned(format!("if({CARRIER_GI}, v, {value})")),
            format!("{CARRIER_GI} OR "),
        )
    } else {
        (value, String::new())
    };
    let kept = kept.map_or_else(String::new, |kept| format!("\n  WHERE {spared}{kept}"));
    (value, kept)
}

/// Step P5c: a value after an aggregate's numbers, and the test a filter
/// among them keeps it by.
struct Stepped {
    value: Cow<'static, str>,
    kept: Option<String>,
}

/// Step P5c: the one writer of the numbers inside an aggregate, over the SQL
/// text `value`. Each step is written over the last one's result, in the
/// order they are applied: `x / 1024 / 1024` divides twice, for one division
/// by the product can differ in the last bit.
fn stepped(steps: &ScalarSteps, value: &'static str) -> Stepped {
    let mut value = Cow::Borrowed(value);
    let mut kept: Option<String> = None;
    for step in steps.iter() {
        let number = number_text(step.number).to_string();
        let (left, right) = if step.number_on_left {
            (number.as_str(), &*value)
        } else {
            (&*value, number.as_str())
        };
        let (result, test) = binary_value(step.op, step.bool_modifier, left, right, &value);
        value = Cow::Owned(if step.op.is_cmp() {
            result
        } else {
            format!("({result})")
        });
        if let Some(test) = test {
            // Not `AND`: the server makes three `!=` of one value a `NOT IN`,
            // which compares bits, and so keeps `-0.` through `!= 0`.
            kept = Some(match kept {
                None => format!("({test})"),
                Some(kept) => format!("bitAnd({kept}, {test})"),
            });
        }
    }
    Stepped { value, kept }
}

/// A number as the statement writes it: the shortest digits that read back
/// to the same `Float64`.
fn number_text(number: f64) -> impl std::fmt::Display {
    std::fmt::from_fn(move |formatter| {
        if number.is_sign_negative() {
            write!(formatter, "({number:?})")
        } else {
            write!(formatter, "{number:?}")
        }
    })
}

/// `left op right` for a join's pair and for a number inside an aggregate:
/// the value, and for a comparison without `bool`, which passes `passed` on,
/// the test it is kept by.
pub(super) fn binary_value(
    op: JoinOp,
    bool_modifier: bool,
    left: &str,
    right: &str,
    passed: &str,
) -> (String, Option<String>) {
    let result = format_args!("{left} {} {right}", op.sql());
    match (op.is_cmp(), bool_modifier) {
        (false, _) => (result.to_string(), None),
        (true, true) => (format!("toFloat64({result})"), None),
        (true, false) => (passed.to_string(), Some(result.to_string())),
    }
}

/// Step P5c: whether a run statement drops a reading: a stale marker, or one
/// a filter does not keep. Such a reading still ends the one before it, so
/// it is dropped where a stale marker is: after its coverage is known.
/// `spared` names the rows no number is applied to.
fn stale_or_dropped(stale: &'static str, spared: &str, kept: Option<&str>) -> Cow<'static, str> {
    match kept {
        None => Cow::Borrowed(stale),
        Some(kept) => Cow::Owned(format!("({stale} OR NOT ({spared} OR {kept}))")),
    }
}

/// Step P5c: the two columns the numbers change in a range run statement:
/// `stale`, made where a reading's coverage is, and `value`, passed on from
/// there. The coverage orders readings of one time by the value as stored.
struct Reading {
    value: Cow<'static, str>,
    stale: Cow<'static, str>,
}

impl Reading {
    fn of(steps: &ScalarSteps, spared: &str) -> Self {
        let Stepped { value, kept } = stepped(steps, "v");
        let column = |text: Cow<'static, str>, name: &str| match text {
            Cow::Borrowed(own) => Cow::Borrowed(own),
            Cow::Owned(text) => Cow::Owned(format!("{text} AS {name}")),
        };
        Reading {
            value: column(value, "v"),
            stale: column(stale_or_dropped("stale", spared, kept.as_deref()), "stale"),
        }
    }
}

/// Issue #989 step P5a: the points of a run statement, one row a group and
/// grid index, for the raw and the level routes: the one place that chooses
/// between a fold and an aggregate function. A route gives what is its own.
struct PointRows<'a> {
    op: GroupedOp,
    /// The level node's carrier point, its value at `gi = grid_n`.
    built: Option<&'a str>,
    /// The `FROM` the points are read from, indented.
    coverage: &'a dyn std::fmt::Display,
    /// The route's `SELECT` for an op an aggregate function answers. It is
    /// not written for a fold.
    projection: &'a dyn std::fmt::Display,
    /// The projection's own indent.
    indent: &'a str,
}

impl std::fmt::Display for PointRows<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let PointRows {
            coverage,
            projection,
            indent,
            ..
        } = self;
        match self.op.fold() {
            Some(fold) => write_folded_points(f, fold, self.built, coverage),
            None => write!(
                f,
                "{indent}{projection}\n{coverage}\n{indent}GROUP BY gi, gid"
            ),
        }
    }
}

/// Issue #989 step P5a: the points of an op whose value is a fold
/// ([`GroupedOp::fold`]), one row a group and grid index, for the raw and
/// the level run statements: the values gathered in member order, the
/// evaluator's fold over them, and the flags. A histogram reading is
/// gathered as 0: a node that holds one is discarded by its flags.
/// `coverage` gives `gid, rank, gi, v, is_hist`. `built` is the level
/// node's carrier point, its value at `gi = grid_n`.
fn write_folded_points(
    formatter: &mut std::fmt::Formatter<'_>,
    fold: RangeAggOp,
    built: Option<&str>,
    coverage: &dyn std::fmt::Display,
) -> std::fmt::Result {
    let stage = range_agg_expression(fold);
    let flags = RunPolicy::group_flags();
    let (agg, carried) = match built {
        Some(_) => ("if(gi = grid_n, built, agg) AS agg", "built, "),
        None => ("agg", ""),
    };
    write!(
        formatter,
        "\x20       SELECT gid, gi, {agg}, flags\n\
         \x20       FROM (\n\
         \x20         SELECT gid, gi, {carried}flags,\n\
         {stage}\n\
         \x20         FROM (\n\
         \x20           SELECT gid, gi, "
    )?;
    if let Some(built) = built {
        write!(formatter, "toFloat64({built}) AS built, ")?;
    }
    write!(
        formatter,
        "{flags} AS flags,\n\
         \x20             {values}\n\
         {coverage}\n\
         \x20           GROUP BY gi, gid\n\
         \x20         )\n\
         \x20       )",
        values = values_in_order("v", "rank"),
    )
}

/// Issue #989 step P5a: the column a fold's coverage carries beside each
/// reading, where it is made and where it is passed on; neither for an op
/// an aggregate function answers.
fn rank_columns(op: GroupedOp) -> (String, &'static str) {
    match op.fold() {
        Some(_) => (
            format!("{} AS rank, ", member_rank("fingerprint")),
            "rank, ",
        ),
        None => (String::new(), ""),
    }
}

/// P4b: a group's value at one point, for every op an aggregate function
/// answers, read by the raw run statements and the level node: `min`/`max` the extremum of
/// the float members that are not NaN, or, when every float member is NaN,
/// the NaN of the last float member in fold order (the highest list
/// position, `argMaxIf` over `arrayEnumerate(fps)`); `count` every member, a
/// histogram one included; `group` 1. `sep` is the text between the
/// all-NaN result and the extremum (the caller's layout); `typed` writes
/// `count` and `group` as `UInt32`, as the raw rows decode them.
fn point_agg(op: GroupedOp, sep: &str, typed: bool) -> String {
    match op {
        GroupedOp::Min | GroupedOp::Max => {
            let extremum = if matches!(op, GroupedOp::Min) {
                "minIf"
            } else {
                "maxIf"
            };
            let rank = member_rank("fingerprint");
            format!(
                "if(countIf(NOT is_hist AND NOT isNaN(v)) = 0, \
                 argMaxIf(v, {rank}, NOT is_hist){sep}\
                 {extremum}(v, NOT is_hist AND NOT isNaN(v)))"
            )
        }
        GroupedOp::Count if typed => "toUInt32(count())".to_string(),
        GroupedOp::Count => "count()".to_string(),
        GroupedOp::Group if typed => "toUInt32(1)".to_string(),
        GroupedOp::Group => "1".to_string(),
        GroupedOp::Fold(_) => {
            unreachable!("PointRows writes an op with a fold by write_folded_points")
        }
    }
}

/// P4b: a grouped instant node over a level-routed selector on a range
/// grid, one statement: the level's `Last` events ([`super::super::rollup::
/// last_events_sql`]) in place of the raw samples, the coverage and runs of
/// the raw run statement in the form `form` names, the built point the
/// scan's run rows observe at grid index `grid_n` (arm 0), its runs (arm
/// 5), and `hist_n` (arm 4). Nothing is read past a positive `hist_n`.
#[allow(clippy::too_many_arguments)]
pub fn level_runs_fetch(
    tenant: &Tenant,
    level_table: &str,
    hist_samples_table: &str,
    shard: &str,
    shards: u32,
    hist_parts: &str,
    fps: &[FpLiteral],
    gids: &[u32],
    grid: Grid,
    (lo, hi): (i64, i64),
    op: GroupedOp,
    steps: &ScalarSteps,
    form: RunForm,
) -> String {
    let fp_array = sample::render_fingerprint_array(fps);
    let gid_list = gids
        .iter()
        .map(u32::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let Grid {
        start_ms,
        step_ms,
        points,
        lookback_ms,
        ..
    } = grid;
    let lit = TenantLit::of(tenant);
    let level = table_read(level_table, None, &lit);
    let hist = table_read(hist_samples_table, None, &lit);
    let events = super::routed::last_events();
    // `IN (fps)`: a literal set, so the statement keeps the replica-lag
    // settings (`one_table_per_access`), as the routed read does.
    let set = member(Col::Fp, Set::List("fps"));
    let source = sql_text(format_args!(
        "SELECT fingerprint, p.1 AS ts, p.2 AS v, CAST(0, 'UInt8') AS is_hist, p.3 = 1 AS stale, p.4 AS shard\n\
         \x20     FROM (\n\
         \x20       SELECT kind, fingerprint, t_end, t_last, last, flags, toUInt32({shard}) AS row_shard\n\
         \x20       FROM {level_from}\n\
         \x20       WHERE {rows}\n\
         \x20          OR {markers}\n\
         \x20     )\n\
         \x20     ARRAY JOIN if(kind = 0, {events}, [(t_end, 0., toUInt8(0), row_shard)]) AS p",
        level_from = level.from(),
        rows = level_rows(level.org(), (lo, hi), set),
        markers = level_markers(lo, hi),
    ));
    let built = built_point_sql("shard", "ts", shards, lo);
    let policy = RunPolicy::of(op);
    let cover_end = cover_end(hi);
    let gid = "transform(fingerprint, fps, gids, CAST(0, 'UInt32')) AS gid";
    // The run rows, fingerprint 0, carry the built point, never a reading.
    let Reading { value, stale } = Reading::of(steps, "is_hist OR fingerprint = 0");
    let body = if form == RunForm::PerSeries {
        let runs = per_series_runs(op);
        let flags = if policy.flags { "run.4" } else { "toUInt8(0)" };
        let carrier_flag = if policy.flags {
            "toUInt8(1)"
        } else {
            "toUInt8(0)"
        };
        let zip = runs.zip;
        let head = std::fmt::from_fn(|formatter| {
            write!(
                formatter,
                "SELECT toUInt8(if(c, 0, 5)) AS arm, gid, toUInt32(run.1) AS gi_start, toUInt32(run.2) AS gi_end, \
                 toFloat64(run.3) AS agg, toUInt8({flags}) AS flags, toInt64(0) AS t"
            )
        });
        let run = std::fmt::from_fn(|formatter| {
            write!(
                formatter,
                "arrayJoin(if(c, [(toUInt32(grid_n), toUInt32(grid_n), toFloat64({built}), {carrier_flag})], {zip}))"
            )
        });
        let source = std::fmt::from_fn(|f| write!(f, "      {source}"));
        per_series_assembly(
            &runs,
            PerSeriesShape {
                head: &head,
                key: ", c",
                run: &run,
                cols: format_args!(
                    "gid, fingerprint, fingerprint = 0 AS c, is_hist, {value}, shard, ts"
                ),
                extra: format_args!("fingerprint, ts, v, is_hist, {stale}, shard"),
                source: &source,
                keep: "c OR ",
            },
            &cover_end,
        )
    } else {
        let (rank_made, rank_passed) = rank_columns(op);
        let (flags_col, carried, outer_flags, flags) = if policy.flags {
            (
                format!(", {} AS flags", RunPolicy::group_flags()),
                ", flags",
                ", any(flags) AS flags",
                "flags",
            )
        } else {
            (String::new(), "", "", "toUInt8(0)")
        };
        let is_new = run_start(&policy, "gi = grid_n OR ", " ");
        let sep = " ";
        let range = format!(
            "range({}, {})",
            chart_index("ts", sep),
            chart_index("cover_end", sep)
        );
        let coverage = std::fmt::from_fn(|formatter| {
            write!(
                formatter,
                "\x20       FROM (\n\
                 \x20         SELECT gid, {rank_passed}fingerprint, {value}, is_hist, shard, ts,\n\
                 \x20           arrayJoin(if(fingerprint = 0, [toUInt32(grid_n)], {range})) AS gi\n\
                 \x20         FROM (\n\
                 \x20           SELECT {gid}, {rank_made}fingerprint, ts, v, is_hist, {stale}, shard,\n\
                 \x20             {cover_end}\n\
                 \x20           FROM (\n\
                 \x20     {source}\n\
                 \x20           )\n\
                 \x20         )\n\
                 \x20         WHERE NOT stale\n\
                 \x20       )"
            )
        });
        let projection = std::fmt::from_fn(|formatter| {
            let agg = point_agg(op, ", ", false);
            write!(
                formatter,
                "SELECT gid, gi, if(gi = grid_n, toFloat64({built}), toFloat64({agg})) AS agg{flags_col}"
            )
        });
        let points = PointRows {
            op,
            built: Some(&built),
            coverage: &coverage,
            projection: &projection,
            indent: "        ",
        };
        format!(
            "SELECT toUInt8(if(gi_start = grid_n, 0, 5)) AS arm, gid, toUInt32(gi_start) AS gi_start, \
             toUInt32(gi_end) AS gi_end, toFloat64(agg) AS agg, toUInt8({flags}) AS flags, toInt64(0) AS t\n\
             FROM (\n\
             {runs}\n\
             )",
            runs = run_assembly((outer_flags, carried), &is_new, &points, "  "),
        )
    };
    sql_text(format_args!(
        "WITH {start_ms} AS grid_start, {step_ms} AS grid_step, {points} AS grid_n, {lookback_ms} AS lookback,\n\
         \x20    {fp_array} AS fps,\n\
         \x20    CAST([{gid_list}], 'Array(UInt32)') AS gids,\n\
         \x20    {hist_n}\n\
         SELECT arm, gid, gi_start, gi_end, agg, flags, t FROM (\n\
         {body}\n\
         UNION ALL\n\
         SELECT toUInt8(4), toUInt32(0), toUInt32(0), toUInt32(0), 0., toUInt8(0), toInt64(hist_n)\n\
         )\n\
         ORDER BY arm, gid, gi_start",
        hist_n = hist_n(hist, hist_parts),
    ))
}

/// Issue #904 part 6: a shape-B node over a selector with no metric name as
/// one statement: statement R (`r_sql`) as a scalar subquery supplies the
/// members and their group keys, and the runs are read under the series
/// cap. Ungrouped `count` and `group` read only the IDs (`ids_sql`).
///
/// Addendum 1: always the runs route. The ID scalar is a tuple element, so
/// `IN (fps)` reads through a set and the primary key, never a row-by-row
/// `has()`.
#[allow(clippy::too_many_arguments)]
pub fn grouped_fetch_by_mem(
    tenant: &Tenant,
    samples_table: &str,
    hist_samples_table: &str,
    ids_sql: &str,
    r_sql: &str,
    grouping: Option<&Grouping>,
    name_in_key: bool,
    grid: Grid,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
    op: GroupedOp,
    steps: &ScalarSteps,
    cap: Option<u64>,
    instant: bool,
) -> String {
    use super::routed::HIST_TUPLE_L;
    let id_only = grouping.is_none() && matches!(op, GroupedOp::Count | GroupedOp::Group);
    let members = if id_only {
        let limit = LimitLine(cap);
        format!(
            "  (SELECT tuple(groupArray(fingerprint)) FROM (\n\
             \x20   SELECT DISTINCT fingerprint FROM (\n\
             {ids_sql}\n\
             \x20   )\n\
             {limit}\
             \x20 )) AS ids,\n\
             \x20 ids.1 AS fps,\n\
             \x20 arrayMap(x -> toUInt32(0), fps) AS gids,\n\
             \x20 [CAST([], 'Array(Tuple(String, String))')] AS keys,\n\
             \x20 length(fps) AS series_n,\n\
             \x20 if(series_n > 0, 1, 0) AS groups_n"
        )
    } else {
        let key = match grouping {
            None => group_key_expression(None),
            Some(g) if name_in_key => format!(
                "arrayConcat([('__name__', name)], {})",
                group_key_expression(Some(g))
            ),
            Some(g) => group_key_expression(Some(g)),
        };
        format!(
            "  (SELECT tuple(groupArray(fingerprint), groupArray(gkey)) FROM (\n\
             \x20   SELECT fingerprint, metric_name AS name, labels AS l, {key} AS gkey\n\
             \x20   FROM (\n\
             {r_sql}\n\
             \x20   )\n\
             \x20 )) AS mem,\n\
             \x20 mem.1 AS fps,\n\
             \x20 arrayDistinct(mem.2) AS keys,\n\
             \x20 arrayMap(x -> toUInt32(x - 1), arrayEnumerateDense(mem.2)) AS gids,\n\
             \x20 length(fps) AS series_n,\n\
             \x20 length(keys) AS groups_n"
        )
    };
    // P4a2: on a range grid nothing is read when every group has one
    // member; the sentinel then also returns the members' IDs, in gid order.
    let guard = MemGuard {
        cap,
        gated: !instant,
    };
    let guard_text = (cap.is_some() || guard.gated).then_some(&guard as &dyn std::fmt::Display);
    let (body, flags) = run_body(
        tenant,
        samples_table,
        hist_samples_table,
        lower_excl_ms,
        upper_incl_ms,
        op,
        steps,
        guard_text,
        if instant {
            RunShape::Instant
        } else {
            RunShape::PerPoint
        },
    );
    let Grid {
        start_ms,
        step_ms,
        points,
        lookback_ms,
        ..
    } = grid;
    format!(
        "WITH {start_ms} AS grid_start, {step_ms} AS grid_step, {points} AS grid_n, {lookback_ms} AS lookback,\n\
         {members}\n\
         SELECT toUInt8(5) AS arm, toUInt128(gid) AS fingerprint, \
         toInt64(gi_start) * 4294967296 + toInt64(gi_end) AS t, toFloat64(agg) AS v,\n\
         \x20 [CAST((0, 0., 0, 0, 0., [], [], [], [], [], [], [], {flags}, ''), \
         '{HIST_TUPLE_L}')] AS h\n\
         FROM (\n\
         {body}\n\
         )\n\
         UNION ALL\n\
         (SELECT toUInt8(6), toUInt128(0), toInt64(series_n), toFloat64(groups_n), \
         {open}[CAST((0, 0., 0, 0, 0., [], [], [], [], [], [], [], 0, toJSONString(keys)), \
         '{HIST_TUPLE_L}')]{ids})",
        open = if guard.gated { "arrayConcat(" } else { "" },
        ids = MemberIds { on: guard.gated },
    )
}

/// The `LIMIT` line of an ID-only member list: the cap plus one, none
/// without a cap.
struct LimitLine(Option<u64>);

impl std::fmt::Display for LimitLine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            Some(cap) => writeln!(f, "\x20   LIMIT {}", super::series::one_past(cap)),
            None => Ok(()),
        }
    }
}

/// Addendum 4 and P4a2: the guard inside a by-mem statement's `IN` set:
/// on a range grid the run-form gate, and the cap when there is one.
struct MemGuard {
    cap: Option<u64>,
    gated: bool,
}

impl std::fmt::Display for MemGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut and = "";
        if self.gated {
            f.write_str(&sql_condition(RunForm::PerPoint))?;
            and = " AND ";
        }
        match self.cap {
            Some(cap) => write!(f, "{and}series_n <= {cap}"),
            None => Ok(()),
        }
    }
}

/// P4a2: on a range grid, the sentinel's second `h` element: the members'
/// IDs in gid order, under the one-member-a-group condition; nothing on an
/// instant grid.
struct MemberIds {
    on: bool,
}

impl std::fmt::Display for MemberIds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use super::routed::HIST_TUPLE_L;
        if !self.on {
            return Ok(());
        }
        write!(
            f,
            ", if({}, \
             [CAST((0, 0., 0, 0, 0., [], [], [], [], [], [], [], 0, \
             toJSONString(arrayMap(x -> toString(x), fps))), '{HIST_TUPLE_L}')], \
             CAST([], 'Array({HIST_TUPLE_L})')))",
            sql_condition(RunForm::PerSeries)
        )
    }
}

/// P4a2: a statement column a run form is judged over.
struct SqlCount(&'static str);

impl super::super::grouped::MemberCounts for SqlCount {
    type Comparison = String;
    fn positive(&self) -> String {
        format!("{} > 0", self.0)
    }
    fn equals(&self, other: &Self) -> String {
        format!("{} = {}", self.0, other.0)
    }
    fn and(left: String, right: String) -> String {
        format!("({left} AND {right})")
    }
}

/// P4a2: the statement text of "the node's run form is `form`", over the
/// sentinel's `series_n` and `groups_n`: [`RunForm::of`]'s rule, written
/// by its one definition.
pub fn sql_condition(form: RunForm) -> String {
    let one =
        super::super::grouped::every_group_one_member(SqlCount("series_n"), SqlCount("groups_n"));
    match form {
        RunForm::PerSeries => one,
        RunForm::PerPoint => format!("NOT {one}"),
    }
}

/// Issue #989 step P7a: how a range function is written over raw samples.
pub(super) struct RangeWindows {
    /// The stage that gives each series, numbered, its steps, each step `st`
    /// a row.
    pub(super) stage: String,
    /// One step `st` read into its columns: `gi` first, the value `v` last.
    pub(super) columns: String,
    /// What a step is kept by beside being there.
    pub(super) keep: Option<String>,
}

/// A series' samples as [`series_windows`] reads them.
pub const RAW_POINTS: &str = "arraySort(arrayZip(groupArray(unix_milli), arrayMap(v -> reinterpretAsUInt64(v), groupArray(value)))) AS raw";

/// Issue #989 step P7a: `func`'s [`RangeWindows`]: the one place a raw
/// statement asks which kind of function it computes. `gather` writes the
/// read of a series' samples around what is made of them; `number`, `range`
/// and `scale` are [`series_windows`]' and [`value_text`]'s.
pub(super) fn range_windows(
    func: PushedRangeFn,
    gather: impl Fn(&str) -> String,
    number: &str,
    range: &str,
    scale: Option<f64>,
) -> RangeWindows {
    let value = value_text(func, range, scale);
    match func {
        PushedRangeFn::Rate | PushedRangeFn::Increase | PushedRangeFn::Irate => {
            RangeWindows {
                stage: series_windows(&gather(RAW_POINTS), number, range, func),
                columns: format!(
                    "toUInt32(st.4) AS gi,
  st.1.2 AS i_f, st.1.1 AS t_f, st.1.3 AS y_f, st.2.2 AS i_l, st.2.1 AS t_l, st.2.3 AS y_l, st.3 AS result,
{value}"
                ),
                keep: matches!(func, PushedRangeFn::Irate).then(|| {
                    format!("t_p > grid_start + gi * grid_step - {range} AND t_l != t_p")
                }),
            }
        }
        PushedRangeFn::Grid(call) => {
            let steps = grid_steps(call, range, "unix_milli", "value", None);
            let series = gather(&format!("{steps} AS sts"));
            RangeWindows {
                stage: format!("SELECT {number}, arrayJoin(sts) AS st FROM (\n{series}\n)"),
                columns: format!("toUInt32(st.1) AS gi,\n{value}"),
                keep: None,
            }
        }
    }
}

/// Issue #989 step P7a: one series' steps under a function ClickHouse
/// computes: `(step, value)` for each step it has a value at, from the
/// samples `time` (milliseconds) and `value`, those that hold `when`.
fn grid_steps(call: GridCall, range: &str, time: &str, value: &str, when: Option<&str>) -> String {
    let GridCall { func, parameter } = call;
    let number = std::fmt::from_fn(|f| match parameter {
        Some(number) => write!(f, ", {}", number_text(number)),
        None => Ok(()),
    });
    let (parameter, argument) = match func.parameter {
        Parameter::Quantile => (String::new(), number.to_string()),
        Parameter::Seconds | Parameter::None => (number.to_string(), String::new()),
    };
    // `-0. + 0.` is `0.`, and every other number is itself.
    let plus_zero = if func.compares_bits { " + 0." } else { "" };
    let (only, when) = match when {
        Some(when) => ("If", format!(", {when}")),
        None => ("", String::new()),
    };
    format!(
        "arrayFilter(x -> isNotNull(x.2), arrayZip(range(toUInt32(grid_n)), timeSeries{name}ToGrid{only}(\
         fromUnixTimestamp64Milli(toInt64(grid_start)), fromUnixTimestamp64Milli(toInt64(grid_start + (grid_n - 1) * grid_step)), \
         toDecimal64(grid_step, 3) / 1000, toDecimal64({range}, 3) / 1000{parameter})(\
         fromUnixTimestamp64Milli({time}), {value}{plus_zero}{argument}{when})))",
        name = func.name,
    )
}

/// Issue #579: the stage that turns each series' gathered points into its
/// steps, each a row `st`: one `(first, last, result, step)` per grid index
/// with two or more points in its window. `gather` returns `fingerprint, raw`;
/// `number` gives the series' number `sn`; `range` is the window width as SQL.
///
/// Issue #913 part 5: each step's first and last sample by where the
/// sample falls on the regular grid, with no sort.
///
/// A step's `result` is its last value less its first, and the value before
/// each reset in its window. The sample `j` that resets counts in the steps
/// `[c[j], d[j - 1])`: those whose window holds it and the sample before it.
/// `ks` holds each step's base at the key `step * 2^32` and each reset, for
/// each such step, at `step * 2^32 + j`; sorted and cut at the bases, each
/// step adds its own in the samples' order. With no reset in any window `ks`
/// is the bases alone, and nothing is sorted.
pub(super) fn series_windows(
    gather: &str,
    number: &str,
    range: &str,
    func: PushedRangeFn,
) -> String {
    // `irate` reads the last sample and the one before it, so each sample
    // carries its predecessor's time and value (`0`, `0.` for the first);
    // `rate` and `increase` need neither.
    let (pts, marker_tail) = if matches!(func, PushedRangeFn::Irate) {
        (
            "arrayMap((t, j, y, tp, yp) -> (t, toUInt32(j), y, tp, yp), ts, arrayEnumerate(ts), ys, \
             arrayPushFront(arrayPopBack(ts), toInt64(0)), arrayPushFront(arrayPopBack(ys), 0.))",
            ", toUInt32(0), 0., toInt64(0), 0.)",
        )
    } else {
        (
            "arrayMap((t, j, y) -> (t, toUInt32(j), y), ts, arrayEnumerate(ts), ys)",
            ", toUInt32(0), 0.)",
        )
    };
    // Each series is numbered once, as its steps are spread into rows.
    format!(
        "        SELECT {number},
          arrayJoin(arrayFilter(x -> x.1.2 > 0 AND x.2.2 > x.1.2, arrayZip(firsts, lasts,
            if(length(ks) = grid_n, ks.2,
               arrayMap(x -> arrayCumSum(x)[-1], arraySplit((x, k) -> k % 4294967296 = 0, arraySort((x, k) -> k, ks.2, ks.1), arraySort(ks.1)))),
            range(grid_n)))) AS st
        FROM (
          SELECT fingerprint,
            arrayConcat(arrayMap(g -> (grid_start + toInt64(g) * grid_step{marker_tail}, range(c[1])),
                        arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), pts, c, arrayPushBack(arrayPopFront(c), toUInt32(grid_n))))) AS lasts,
            arrayConcat(arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), pts, arrayPushFront(arrayPopBack(d), toUInt32(0)), d)),
                        arrayMap(g -> (grid_start + toInt64(g) * grid_step - {range}{marker_tail}, range(d[-1], grid_n))) AS firsts,
            arrayConcat(arrayMap((f, l, g) -> (g * 4294967296, if(f.3 < 0., (l.3 - f.3) + 0., l.3 - f.3)), firsts, lasts, range(grid_n)),
                        arrayFlatten(arrayMap((x, p, a, z) -> arrayMap(g -> (g * 4294967296 + x.2, p.3), range(a, if(x.3 < p.3, z, a))),
                                              pts, arrayPushFront(arrayPopBack(pts), pts[1]), c, arrayPushFront(arrayPopBack(d), d[1])))) AS ks
          FROM (
            SELECT fingerprint, pts,
              arrayMap(x -> toUInt32(if(x.1 <= grid_start, 0, least(intDiv(x.1 - grid_start + grid_step - 1, grid_step), grid_n))), pts) AS c,
              arrayMap(x -> toUInt32(if(x.1 <= grid_start - {range}, 0, least(intDiv(x.1 - (grid_start - {range}) + grid_step - 1, grid_step), grid_n))), pts) AS d
            FROM (
              SELECT fingerprint,
                {pts} AS pts
              FROM (
                SELECT fingerprint,
                  arrayFilter((t, k) -> k, arrayMap(x -> x.1, raw), keep) AS ts,
                  arrayMap(b -> reinterpretAsFloat64(b), arrayFilter((b, k) -> k, arrayMap(x -> x.2, raw), keep)) AS ys
                FROM (
                  SELECT fingerprint, raw,
                    arrayMap((x, p) -> x.1 != p.1 OR x.2 != p.2, raw, arrayPushFront(arrayPopBack(raw), (toInt64(-9223372036854775808), toUInt64(0)))) AS keep
                  FROM (
{gather}
                  )
                )
              )
            )
          )
        )"
    )
}

/// Issue #579: part 1's arithmetic over a step's first and last point and
/// its result, ending in `v`. `range` is the window width as SQL; `scale`
/// a rounded `increase`'s factor (part 4).
pub(super) fn value_text(func: PushedRangeFn, range: &str, scale: Option<f64>) -> String {
    match func {
        PushedRangeFn::Rate | PushedRangeFn::Increase | PushedRangeFn::Grid(_) => {
            value_parts(func, range, scale)
                .concat()
                .iter()
                .map(|line| format!("        {line}"))
                .collect::<Vec<_>>()
                .join(",\n")
        }
        PushedRangeFn::Irate => "        st.2.4 AS t_p, st.2.5 AS y_p,\n\
             \x20       if(y_l < y_p, y_l, y_l - y_p) / (toFloat64(t_l - t_p) / 1000.) AS v"
            .to_string(),
    }
}

/// Issue #967: [`value_text`]'s lines, unindented, cut after `avg_dur`: the
/// rate or increase arithmetic's two parts, each caller indenting and
/// joining them. `irate` has no first part; its second is its own lines. A
/// function ClickHouse computes has one line, a step `st`'s value.
fn value_parts(func: PushedRangeFn, range: &str, scale: Option<f64>) -> [Vec<String>; 2] {
    // Rust's shortest round-trip text of the factor, which the
    // statement reads back as the same `Float64`.
    let scaled = |value: &str| match scale {
        Some(scale) => format!("{value} * {} AS v", number_text(scale)),
        None => format!("{value} AS v"),
    };
    let factor = match func {
        PushedRangeFn::Rate => format!(
            "((sampled + d_start + d_end) / sampled) / (toFloat64({range}) / 1000.) AS factor"
        ),
        PushedRangeFn::Increase => "(sampled + d_start + d_end) / sampled AS factor".to_string(),
        PushedRangeFn::Irate => {
            return [
                Vec::new(),
                vec![
                    "st.2.4 AS t_p, st.2.5 AS y_p".to_string(),
                    "if(y_l < y_p, y_l, y_l - y_p) / (toFloat64(t_l - t_p) / 1000.) AS v"
                        .to_string(),
                ],
            ];
        }
        PushedRangeFn::Grid(_) => {
            let value = scaled("toFloat64(assumeNotNull(st.2))");
            return [Vec::new(), vec![value]];
        }
    };
    [
        vec![
            "i_l - i_f + 1 AS n".to_string(),
            format!(
                "toFloat64(t_f - (grid_start + gi * grid_step - {range})) / 1000. AS d_start_raw"
            ),
            "toFloat64((grid_start + gi * grid_step) - t_l) / 1000. AS d_end_raw".to_string(),
            "toFloat64(t_l - t_f) / 1000. AS sampled".to_string(),
            "sampled / toFloat64(n - 1) AS avg_dur".to_string(),
        ],
        vec![
            "avg_dur * 1.1 AS threshold".to_string(),
            "if(d_start_raw >= threshold, avg_dur / 2., d_start_raw) AS d_start_1".to_string(),
            "if(result > 0. AND y_f >= 0., sampled * (y_f / result), d_start_1) AS d_zero"
                .to_string(),
            "if(d_zero < d_start_1, d_zero, d_start_1) AS d_start".to_string(),
            "if(d_end_raw >= threshold, avg_dur / 2., d_end_raw) AS d_end".to_string(),
            factor,
            scaled("result * factor"),
        ],
    ]
}

/// Issue #579 part 3: the group key of one series, computed in the
/// statement from its stored label JSON `l` — [`pulsus_promql::group_key_of`]'s
/// rule over the stored label set: no grouping is the one empty key,
/// `by` keeps the named labels a series has, `without` drops them. The
/// stored JSON's keys are sorted, so the key's pairs are in label order.
/// `by (__name__)` over a range function is never pushed (F4), so the
/// metric name never enters the key.
pub fn group_key_expression(grouping: Option<&Grouping>) -> String {
    group_key_over(grouping, "JSONExtractKeysAndValues(l, 'String')")
}

/// Issue #579: a shape-A statement's window, `(grid start - range, grid
/// end]` — the oldest sample any of its windows holds, and the last grid
/// point.
pub fn range_window(grid: Grid, range_ms: i64) -> (i64, i64) {
    (grid.start_ms - range_ms, grid.end_ms())
}

/// `kahan_inc(inc, s, c)` (`pulsus_promql::math::kahan_inc`) inline: the
/// new sum and the new compensation.
fn kahan_inc(inc: &str, sum: &str, compensation: &str) -> (String, String) {
    let total = format!("({sum} + {inc})");
    (
        total.clone(),
        format!(
            "if(isInfinite({total}), 0., if(abs({sum}) >= abs({inc}), {compensation} + (({sum} - {total}) + {inc}), \
             {compensation} + (({inc} - {total}) + {sum})))"
        ),
    )
}

/// The group stage of a shape-A statement: the projection over `vs` — the
/// members' values in member order, `(metric_name, fingerprint)`, the
/// evaluator's own accumulation order — that ends in `agg`. Each is the
/// value part 1's per-element fold answered, computed element-wise over
/// running sums instead (issue #579 part 3); `live_metrics_grouped.rs`'s
/// `group_stages_equal_their_folds` holds each to its fold, bit for bit.
pub fn range_agg_expression(op: RangeAggOp) -> String {
    match op {
        // `KahanSum::add`, read out as `sum + c`. `t` is the running sum
        // `0, v1, v1+v2, …` — the fold's first accumulator — and each
        // member's compensation term is the fold's own, zeroed up to the
        // last member whose running sum is infinite, where the fold resets
        // it.
        RangeAggOp::Sum => "  arrayCumSum(arrayPushFront(vs, 0.)) AS t,\n\
             \x20 arrayLastIndex(x -> isInfinite(x), t) AS inf_at,\n\
             \x20 arrayMap((p, x, s, j) -> if(j <= inf_at, 0., if(abs(p) >= abs(x), (p - s) + x, (x - s) + p)),\n\
             \x20          arrayPopBack(t), vs, arrayPopFront(t), arrayEnumerate(vs)) AS terms,\n\
             \x20 t[-1] + arrayCumSum(arrayPushFront(terms, 0.))[-1] AS agg"
            .to_string(),
        // `aggregate_reduce`'s float `avg`: the first member raw, then
        // Kahan while the running sum stays finite, read out as
        // `sum / n + c / n`: the running sum `t` and the running sum of the
        // compensation terms after the first member. From the member whose
        // running sum turns infinite, `inf_at`, the evaluator's incremental
        // mean takes over ([`mean_fold`]), over that member and every later
        // one; on every other row the fold runs over an empty array.
        RangeAggOp::Avg => format!(
            "  arrayCumSum(vs) AS t,\n\
             \x20 arrayFirstIndex((x, j) -> j > 1 AND isInfinite(x), t, arrayEnumerate(t)) AS inf_at,\n\
             \x20 arrayMap((p, x, s) -> if(abs(p) >= abs(x), (p - s) + x, (x - s) + p),\n\
             \x20          arrayPopBack(t), arrayPopFront(vs), arrayPopFront(t)) AS terms,\n\
             \x20 toFloat64(length(vs)) AS n,\n\
             \x20 {} AS m,\n\
             \x20 [t[-1] / n + arrayCumSum(arrayPushFront(terms, 0.))[-1] / n, m.1 + m.2][(inf_at != 0) + 1] AS agg",
            mean_fold()
        ),
        RangeAggOp::Count => "  toFloat64(length(vs)) AS agg".to_string(),
        RangeAggOp::Stdvar => deviation("m.3 / m.1"),
        RangeAggOp::Stddev => deviation("sqrt(m.3 / m.1)"),
        // `quantile_of`: the members sorted, NaN first, and the two beside
        // the place `phi` names, each by its weight. Members that compare
        // equal keep their order, which shows only between `0.` and `-0.`:
        // the zeros are taken as they stand between the two sorted parts, a
        // seventh of the time of a sort that also compares places.
        RangeAggOp::Quantile(phi) => format!(
            "  arrayConcat(arrayFilter(x -> isNaN(x), vs), arraySort(arrayFilter(x -> x < 0., vs)),\n\
             \x20             arrayFilter(x -> x = 0., vs), arraySort(arrayFilter(x -> x > 0., vs))) AS sorted,\n\
             \x20 {} * (toFloat64(length(vs)) - 1.) AS place,\n\
             \x20 toUInt32(floor(place)) AS below,\n\
             \x20 place - floor(place) AS weight,\n\
             \x20 sorted[below + 1] * (1. - weight) + sorted[least(below + 2, length(vs))] * weight AS agg",
            number_text(phi.number())
        ),
        // A group is here only with a member at the step.
        RangeAggOp::Group => "  toFloat64(1) AS agg".to_string(),
        // The reference's replacement rule: replace when the comparison
        // says to or the accumulator is NaN, so the answer is the first
        // member holding the extremum of the non-NaN members, or the last
        // member when every member is NaN.
        RangeAggOp::Min | RangeAggOp::Max => {
            let extremum = if matches!(op, RangeAggOp::Min) {
                "arrayMin"
            } else {
                "arrayMax"
            };
            format!(
                "  arrayFilter(x -> NOT isNaN(x), vs) AS nn,\n\
                 \x20 {extremum}(nn) AS extremum,\n\
                 \x20 if(empty(nn), vs[-1], arrayFirst(x -> x = extremum, nn)) AS agg"
            )
        }
    }
}

/// The evaluator's Welford fold: `m` is the count, the mean and the sum of
/// the squared differences; `value` reads `agg` from it.
fn deviation(value: &str) -> String {
    format!(
        "  arrayFold((acc, x) -> (acc.1 + 1., acc.2 + (x - acc.2) / (acc.1 + 1.),\n\
         \x20                        acc.3 + (x - acc.2) * (x - (acc.2 + (x - acc.2) / (acc.1 + 1.)))), vs, (0., 0., 0.)) AS m,\n\
         \x20 {value} AS agg"
    )
}

/// The evaluator's incremental mean from member `inf_at` on: the state is
/// the mean and its compensation, begun from the sum and the compensation
/// of the members before it, each over their count. A member `j` scales the
/// state by `(j - 1) / j` and adds `value / j` by [`kahan_inc`]. Both
/// factors are worked out once for each member, before the fold: written
/// inside it they are repeated in the text as often as the state is read,
/// and the statement took ClickHouse 115 ms to analyse, not 30.
fn mean_fold() -> String {
    let (mean, compensation) = kahan_inc("x.1", "acc.1 * x.2", "acc.2 * x.2");
    let late = |values: &str| format!("if(inf_at = 0, [], arraySlice({values}, inf_at))");
    format!(
        "arrayFold((acc, x) -> ({mean}, {compensation}),\n\
         \x20          arrayMap((x, j) -> (x / j, (j - 1) / j), {values}, {places}),\n\
         \x20          (t[inf_at - 1] / (inf_at - 1), arrayCumSum(arrayPushFront(terms, 0.))[inf_at - 1] / (inf_at - 1)))",
        values = late("vs"),
        places = late("arrayEnumerate(vs)"),
    )
}

/// Issue #579 part 4: a `Level` side's read. Issue #810 (D1): the route's
/// level alone, over the fetch window cut to the grid's end.
#[derive(Debug, Clone, Copy)]
pub struct LevelRead<'a> {
    pub table: &'a str,
    pub res_ms: i64,
    /// `(lo, min(chunk end, hi)]`, `hi` the fetch window's end (D3).
    pub served: (i64, i64),
    /// Issue #836: on a range grid, the side's built point is read with its
    /// rows and no step after it is answered; `None` reads as before.
    pub built: Option<BuiltCut<'a>>,
    /// P3-cut: the end of the window the run rows are read over, the
    /// fetch window's, as the routed read's.
    pub markers_hi: i64,
    /// Issue #989 step P7a: what the selector reads of the level.
    pub use_: pulsus_promql::RollupUse,
}

/// P3-cut: [`super::super::rollup::built_point`]'s rule over one scan's run
/// rows: each `shard`'s newest `time`, the least over `shards` shards, `lo`
/// when a shard has none. The only built-point text. Its aggregate takes the
/// run rows' group alone (`-If`, fingerprint 0), so the data rows feed it
/// nothing (over every row, `maxMap` cost a level node about 5 % of its
/// query CPU on dev), and a data group's value is `lo`, which the scan's
/// `max(b0) OVER ()` never prefers to the run rows' point.
pub fn built_point_sql(shard: &str, time: &str, shards: u32, lo: i64) -> String {
    format!(
        "if(length(maxMapIf([{shard}], [{time}], fingerprint = 0).1) < {shards}, toInt64({lo}), arrayMin(maxMapIf([{shard}], [{time}], fingerprint = 0).2))"
    )
}

/// P3-cut: `[first, second][(condition) + 1]`: `second` on the carrier row
/// (`condition`), `first` on every other. Both are computed on every row, as the `avg` readout's pick.
fn pick<'a>(
    first: impl std::fmt::Display + 'a,
    second: impl std::fmt::Display + 'a,
    condition: &'a str,
) -> impl std::fmt::Display + 'a {
    std::fmt::from_fn(move |f| write!(f, "[{first}, {second}][({condition}) + 1]"))
}

/// P3-cut: the carrier row's test, its grid index past the last step.
const CARRIER_GI: &str = "gi = grid_n";

/// Issue #836: how a level side's built point is read: the expression
/// naming a row's shard (`_shard_num` over a distributed table, else `1`)
/// and the shards it is the minimum over.
#[derive(Debug, Clone, Copy)]
pub struct BuiltCut<'a> {
    pub shard: &'a str,
    pub shards: u32,
}

/// Issue #579 part 4: one side of a pushed node, as its statements read it.
#[derive(Debug, Clone, Copy)]
pub struct SideSql<'a> {
    pub tenant: &'a Tenant,
    pub samples_table: &'a str,
    /// The table sent beside the statement that holds the side's series.
    pub table: TableName,
    pub func: PushedRangeFn,
    pub range_ms: i64,
    /// A rounded range's factor, `asked / read`.
    pub scale: Option<f64>,
    /// The side's own grid: its selector's window ends.
    pub grid: Grid,
    /// The selector's fetch window `(lo, hi]`, which the histogram count
    /// reads.
    pub window: (i64, i64),
    /// `None` for a `Raw` arm.
    pub level: Option<LevelRead<'a>>,
}

/// Issue #989 step P7a: what [`level_scan`] makes of a series' level rows:
/// the array `of_series`, over `columns` beside the row's end.
struct LevelSeries {
    columns: &'static str,
    of_series: String,
}

/// The rows of the counter, sorted by `t_end`: each `(t_end, t_last, last,
/// inc, steps, starts)`, `steps` the grid's step ends before it and `starts`
/// its window starts before it. A row with only stale markers
/// (`t_last = 0`) is left out by the aggregate: in `WHERE` it changed the
/// scan's PREWHERE and read more bytes.
fn counter_rows(range: &str) -> LevelSeries {
    LevelSeries {
        columns: "t_last, last, inc",
        of_series: format!(
            "arraySort(groupArrayIf((t_end, t_last, last, inc,
    toUInt32(if(t_end <= grid_start, 0, least(intDiv(t_end - grid_start + grid_step - 1, grid_step), grid_n))),
    toUInt32(if(t_end <= grid_start - {range}, 0, least(intDiv(t_end - (grid_start - {range}) + grid_step - 1, grid_step), grid_n)))), t_last > 0))"
        ),
    }
}

/// Issue #989 step P7a: the steps of a function ClickHouse computes, each
/// row's sample the one the routed read's decoder takes from it
/// ([`super::super::rollup::LevelSample`]).
fn grid_rows(
    call: GridCall,
    range: &str,
    sample: super::super::rollup::LevelSample,
) -> LevelSeries {
    use super::routed::{level_time, level_value, level_when};
    let mut value = String::new();
    let mut when = Vec::new();
    for (holds, worth) in sample.values {
        let holds = level_when(*holds);
        value += &format!("{holds}, {}, ", level_value(*worth));
        when.push(holds);
    }
    LevelSeries {
        columns: "t_last, last, min, max, sum, count, flags",
        of_series: grid_steps(
            call,
            range,
            level_time(sample.time),
            &format!("multiIf({value}0.)"),
            Some(&when.join(" OR ")),
        ),
    }
}

/// Issue #967: `LEVEL_SCAN` — one row per series of the level's data rows
/// in `(lo, hi]`: `e`, what `of_series` makes of them. A series with no row
/// left is dropped. Issue #810: read only while the query has no
/// native-histogram sample (`hist_n = 0`, D9).
fn level_scan(
    tenant: &Tenant,
    table: TableName,
    level: &LevelRead<'_>,
    rows: LevelSeries,
) -> String {
    let LevelSeries { columns, of_series } = rows;
    let (lo, hi) = level.served;
    let lit = TenantLit::of(tenant);
    let reads = table_read(level.table, None, &lit);
    let filter = member(Col::Fp, Set::Table(table));
    // Issue #836: the scan also returns the level's run rows overlapping the
    // fetch window, so the replica answering a shard's rows answers its
    // built point: each shard's newest run-row end, the minimum over the
    // shards, `lo` when a shard has none; every row carries it. P3-cut: the
    // run rows' group (fingerprint 0) is kept, the carrier of the point.
    match level.built {
        Some(BuiltCut { shard, shards }) => {
            let point = built_point_sql("shard", "t_end", shards, lo);
            let markers_hi = level.markers_hi;
            sql_text(format_args!(
                "SELECT fingerprint, e, built FROM (
SELECT fingerprint, e, ifNull(max(b0) OVER (), toInt64({lo})) AS built FROM (
SELECT fingerprint, {of_series} AS e,
  {point} AS b0
FROM (
  SELECT fingerprint, t_end, {columns}, toUInt32({shard}) AS shard
  FROM {from}
  WHERE {rows}
     OR {markers}
)
GROUP BY fingerprint
)
)
WHERE fingerprint = 0 OR notEmpty(e)",
                from = reads.from(),
                rows = level_rows(reads.org(), (lo, hi), filter),
                markers = level_markers(lo, markers_hi),
            ))
        }
        None => sql_text(format_args!(
            "SELECT fingerprint, {of_series} AS e
FROM {from}
WHERE {rows}
GROUP BY fingerprint
HAVING notEmpty(e)",
            from = reads.from(),
            rows = level_rows(reads.org(), (lo, hi), filter),
        )),
    }
}

/// Issue #967: `LEVEL_STEPS` — a level side's `sn, gi, v`, from
/// the level rows directly. The counter `c` is one running sum of the
/// stored `inc` from the first row with a number (`s`); `cv` is a row's
/// value (its NaN kept). Each row gives its points as tuples `(index, time,
/// value)`: under 720 s its last point (`lt`, also its first, `ft`); from
/// 720 s also a start point `(t_end − res + 1, P)`, counted unless it
/// repeats the point before it. A step's first and last tuple are placed
/// by the rows' step indexes `e.5`/`e.6` (issue #913 part 5's scatter), its
/// resets summed after the `arrayJoin`, and the rate or increase
/// arithmetic split over two SELECTs. With a built point, no step after
/// it. `ahead_ms` and `number` are [`level_steps`]'.
fn counter_steps(side: &SideSql<'_>, level: &LevelRead<'_>, ahead_ms: i64, number: &str) -> String {
    let range = side.range_ms.to_string();
    let res = level.res_ms;
    let scan = level_scan(side.tenant, side.table, level, counter_rows(&range));
    let carry = level.built.is_some();
    let (body, cut) = level_cut(carry);
    let (rows, points) = if res < super::super::rollup::START_POINT_FROM_MS {
        (
            "      arrayZip(arrayEnumerate(cv), e.2, cv) AS lt, lt AS ft,
      arrayFilter(x -> x.1 > 0, arrayMap((y, yp, j) -> if(j > 1 AND y < yp, (toUInt32(j), yp), (toUInt32(0), 0.)),
                                          cv, arrayPushFront(arrayPopBack(cv), 0.), arrayEnumerate(cv))) AS rs,"
                .to_string(),
            "",
        )
    } else {
        (
            format!(
                "      arrayMap((y, l, t, p, x) -> toUInt32(if(isNaN(y) OR l = t - {res} + 1 AND reinterpretAsUInt64(p) = reinterpretAsUInt64(x), 1, 2)),
               e.3, e.2, e.1, P, c) AS np,
      arrayCumSum(np) AS N,
      arrayZip(N, e.2, cv) AS lt,
      arrayZip(arrayCumSum(arrayPushFront(arrayPopBack(np), toUInt32(1))), arrayMap((y, l, t) -> if(isNaN(y), l, t - {res} + 1), e.3, e.2, e.1), P) AS ft,
      arrayFilter(x -> x.1 > 0, arrayMap((p, x, k) -> if(x < p, (k, p), (toUInt32(0), 0.)), P, cv, N)) AS rs,"
            ),
            ",\n      arrayMap((y, x, i, p, inc) -> if(isNaN(y), x, if(i = s, y - inc, p)), e.3, cv, arrayEnumerate(cv), arrayPushFront(arrayPopBack(c), 0.), e.4) AS P",
        )
    };
    let [first, second] = value_parts(side.func, &range, side.scale);
    let indent = |lines: Vec<String>| {
        lines
            .iter()
            .map(|line| format!("  {line}"))
            .collect::<Vec<_>>()
            .join(",\n")
    };
    let second = with_built(second, carry.then_some(ahead_ms));
    let (first, second) = (indent(first), indent(second));
    let zip = "arrayFilter(x -> x.1.1 > 0 AND x.2.1 > x.1.1, arrayZip(
        arrayConcat(arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), ft, arrayPushFront(arrayPopBack(e.6), toUInt32(0)), e.6)),
                    arrayWithConstant(grid_n - e.6[-1], (toUInt32(0), toInt64(0), 0.))),
        arrayConcat(arrayWithConstant(e.5[1], (toUInt32(0), toInt64(0), 0.)),
                    arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), lt, e.5, arrayPushBack(arrayPopFront(e.5), toUInt32(grid_n))))),
        range(grid_n)))";
    let st = std::fmt::from_fn(|formatter| {
        if carry {
            write!(
                formatter,
                "if(fingerprint = 0, [((toUInt32(0), toInt64(0), 0.), (toUInt32(0), toInt64(0), 0.), grid_n)], {zip})"
            )
        } else {
            formatter.write_str(zip)
        }
    });
    format!(
        "SELECT sn, gi,
{second}
FROM (
  SELECT sn,{body} gi, i_f, t_f, y_f, i_l, t_l, y_l,
    if(y_f < 0., (y_l - y_f) + 0., y_l - y_f) AS base,
    if(empty(rs), base, arrayCumSum(arrayPushFront(arrayMap(x -> x.2, arrayFilter(x -> x.1 > i_f AND x.1 <= i_l, rs)), base))[-1]) AS result,
{first}
  FROM (
    SELECT sn,{body} rs, toUInt32(st.3) AS gi,
      st.1.1 AS i_f, st.1.2 AS t_f, st.1.3 AS y_f, st.2.1 AS i_l, st.2.2 AS t_l, st.2.3 AS y_l
    FROM (
      SELECT {number},{body}
{rows}
      arrayJoin({st}) AS st
      FROM (
      SELECT fingerprint,{body} e,
      arrayFirstIndex(y -> NOT isNaN(y), e.3) AS s,
      arrayCumSum(arrayMap((y, x, i) -> if(i < s, 0., if(i = s, y, x)), e.3, e.4, arrayEnumerate(e.3))) AS c,
      arrayMap((y, x) -> if(isNaN(y), y, x), e.3, c) AS cv{points}
      FROM (
{scan}
      )
      )
    )
  ){cut}
)"
    )
}

/// P3-cut: with a built point, a level side's steps carry it, ` built,`, and
/// are cut at it. The run rows' group gives one row at `gi = grid_n`, never a
/// step, whose value is the point ([`with_built`]).
fn level_cut(carry: bool) -> (&'static str, &'static str) {
    if carry {
        (
            " built,",
            "\n  WHERE gi = grid_n OR grid_start + gi * grid_step <= built",
        )
    } else {
        ("", "")
    }
}

/// A level side's value lines, the last of which names `v`: on the row that
/// carries the built point, the point, `ahead_ms` later.
fn with_built(mut lines: Vec<String>, ahead_ms: Option<i64>) -> Vec<String> {
    if let Some(ahead_ms) = ahead_ms {
        let last = lines.pop().expect("a value line");
        let value = last.strip_suffix(" AS v").expect("the value line names v");
        let point = match ahead_ms {
            0 => "toFloat64(built)".to_string(),
            _ => format!("toFloat64(built + {ahead_ms})"),
        };
        lines.push(format!("{} AS v", pick(value, point, CARRIER_GI)));
    }
    lines
}

/// Issue #989 step P7a: a level side under a function ClickHouse computes,
/// its value at each step over the rows' samples, cut at the built point as
/// [`counter_steps`] is.
fn sample_steps(
    side: &SideSql<'_>,
    level: &LevelRead<'_>,
    ahead_ms: i64,
    number: &str,
    call: GridCall,
    sample: super::super::rollup::LevelSample,
) -> String {
    let rows = grid_rows(call, &side.range_ms.to_string(), sample);
    let scan = level_scan(side.tenant, side.table, level, rows);
    let carry = level.built.is_some();
    let (body, cut) = level_cut(carry);
    let value = value_parts(side.func, "", side.scale).concat();
    let value = with_built(value, carry.then_some(ahead_ms)).join(",\n  ");
    let steps = if carry {
        "if(fingerprint = 0, [(toUInt32(grid_n), CAST(0, 'Nullable(Float64)'))], e)"
    } else {
        "e"
    };
    format!(
        "SELECT sn, gi,
  {value}
FROM (
  SELECT sn,{body} st, toUInt32(st.1) AS gi
  FROM (
    SELECT {number},{body} arrayJoin({steps}) AS st
    FROM (
{scan}
    )
  ){cut}
)"
    )
}

/// A level side's `sn, gi, v`, `number` giving its series' numbers: the counter's from its running sum, any other use's from the
/// sample each row gives it. `ahead_ms` takes the built point to the node's
/// data time ([`Grid::ahead_of`]).
pub(super) fn level_steps(
    side: &SideSql<'_>,
    level: &LevelRead<'_>,
    ahead_ms: i64,
    number: &str,
) -> String {
    match (side.func, super::super::rollup::LevelSample::of(level.use_)) {
        (PushedRangeFn::Grid(call), Some(sample)) => {
            sample_steps(side, level, ahead_ms, number, call, sample)
        }
        _ => counter_steps(side, level, ahead_ms, number),
    }
}

/// The labels of the pairs `kv` that a series' group keeps, by
/// [`KeptLabels`], which the evaluator's key is made by.
pub fn group_key_over(grouping: Option<&Grouping>, kv: &str) -> String {
    let (not, names) = match KeptLabels::of(grouping) {
        KeptLabels::Nothing => return "CAST([], 'Array(Tuple(String, String))')".to_string(),
        KeptLabels::Only(names) => ("", names),
        KeptLabels::AllBut(names) => ("NOT ", names),
    };
    let names: Vec<String> = names.iter().map(|name| ch_string(name)).collect();
    format!(
        "arrayFilter(kv -> kv.1 {not}IN ({}), {kv})",
        names.join(", ")
    )
}

/// P3-cut: the fold's readout, and with a carrier, on the carrier's group
/// (`gi = grid_n`) the least point its rows carry, never the op's fold.
pub(super) fn agg_with_carrier(op: RangeAggOp, carrier: bool) -> String {
    if !carrier {
        return range_agg_expression(op);
    }
    agg_with_fact(op, pick("agg0", "arrayMin(vs)", CARRIER_GI))
}

/// Issue #989 step P8b: the fold's readout named `agg0`, and `told`, which
/// chooses between it and what a row of no group holds.
pub(super) fn agg_with_fact(op: RangeAggOp, told: impl std::fmt::Display) -> String {
    let agg = range_agg_expression(op);
    let agg0 = agg.strip_suffix(" AS agg").expect("the readout names agg");
    format!("{agg0} AS agg0,\n  {told} AS agg")
}

#[cfg(test)]
mod tests {
    use super::super::super::grouped::BuiltLeaves;
    use super::super::super::grouped::ScalarStep;
    use super::super::stages::{FoldSql, PairSql, fold_statement};
    use super::*;
    use pulsus_model::Fingerprint;
    use pulsus_promql::BinOp;

    // -- issue #989 step 7: a listed side's list and members -------------

    /// The single-tenant deployment's tenant: no `X-Scope-OrgID`.
    fn no_tenant() -> Tenant {
        Tenant::from_header(None, false).expect("no header is the empty tenant")
    }

    fn grid() -> Grid {
        Grid {
            start_ms: 1_782_907_200_000,
            step_ms: 15_000,
            points: 241,
            lookback_ms: 300_000,
            later_ms: Some(0),
        }
    }

    fn sql(op: GroupedOp) -> String {
        grouped_fetch(
            &no_tenant(),
            "metric_samples",
            "metric_hist_samples",
            &[
                Fingerprint::from_raw(101).sql_literal(),
                Fingerprint::from_raw(205).sql_literal(),
                Fingerprint::from_raw(990).sql_literal(),
            ],
            &[0, 1, 0],
            grid(),
            1_782_906_900_000,
            1_782_910_800_000,
            op,
            &ScalarSteps::NONE,
            RunShape::of(
                grid(),
                1_782_906_900_000,
                1_782_910_800_000,
                RunForm::PerPoint,
            ),
        )
    }

    /// The decimal the statement compares against IS the model's stale
    /// marker — written as a literal in SQL, so the two cannot be kept in
    /// step by the compiler.
    #[test]
    fn the_stale_literal_is_the_models_stale_marker() {
        assert_eq!(STALE_NAN_DECIMAL, pulsus_model::STALE_NAN_BITS);
        assert!(sql(GroupedOp::Max).contains("= 9218868437227405314 AS stale"));
    }

    /// The base's figures (881f2e7d; 313b5279's are the same): allocations,
    /// peak bytes, length.
    const BASE_P4B_13: [(&str, u64, i64, usize); 4] = [
        ("max per-point", 40, 10225, 2733),
        ("count per-point", 35, 8661, 2342),
        ("max per-series", 36, 9331, 2545),
        ("count per-series", 30, 9181, 2470),
    ];

    /// **T-P4b-13**: the raw grouped statements allocate as the base's:
    /// the allocation count and the peak bytes `grouped_fetch` holds while
    /// it writes each form (P4b's shared shapes write into the statement,
    /// copying no fragment).
    #[test]
    fn t_p4b_13_raw_grouped_statements_allocate_as_the_base() {
        use crate::metrics::promql_recent::tests::alloc_meter;
        let cases = [
            ("max per-point", GroupedOp::Max, RunForm::PerPoint),
            ("count per-point", GroupedOp::Count, RunForm::PerPoint),
            ("max per-series", GroupedOp::Max, RunForm::PerSeries),
            ("count per-series", GroupedOp::Count, RunForm::PerSeries),
        ];
        let mut got = Vec::new();
        for (name, op, form) in cases {
            let fps = [
                Fingerprint::from_raw(101).sql_literal(),
                Fingerprint::from_raw(205).sql_literal(),
                Fingerprint::from_raw(990).sql_literal(),
            ];
            let tenant = no_tenant();
            alloc_meter::watch();
            let sql = grouped_fetch(
                &tenant,
                "metric_samples",
                "metric_hist_samples",
                &fps,
                &[0, 1, 0],
                grid(),
                1_782_906_900_000,
                1_782_910_800_000,
                op,
                &ScalarSteps::NONE,
                RunShape::of(grid(), 1_782_906_900_000, 1_782_910_800_000, form),
            );
            let count = alloc_meter::count();
            let peak = alloc_meter::stop();
            got.push((name, count, peak, sql.len()));
        }
        eprintln!("T-P4b-13 {got:?}");
        let over: Vec<_> = got
            .iter()
            .zip(BASE_P4B_13.iter())
            .filter(|(g, b)| g.0 != b.0 || g.1 > b.1 || g.2 > b.2 || g.3 != b.3)
            .collect();
        assert!(over.is_empty(), "T-P4b-13: above the base: {over:?}");
    }

    /// A level node's statement for four members over a 60 s level: `b1`'s
    /// layout (`gids` one a member, per series) or `b13`'s (one group, per
    /// point).
    fn p4b_level(op: GroupedOp, gids: &[u32], form: RunForm) -> String {
        let fps: Vec<FpLiteral> = [11u128, 12, 13, 14]
            .iter()
            .map(|n| Fingerprint::from_raw(*n).sql_literal())
            .collect();
        level_runs_fetch(
            &no_tenant(),
            "metric_samples_60s_dist",
            "metric_hist_samples_dist",
            "_shard_num",
            2,
            "fingerprint IN ('11') AND unix_milli > 5 AND unix_milli <= 9",
            &fps,
            gids,
            Grid {
                start_ms: 1_782_907_260_000,
                step_ms: 60_000,
                points: 240,
                lookback_ms: 300_000,
                later_ms: Some(0),
            },
            (1_782_906_900_000, 1_782_921_600_000),
            op,
            &ScalarSteps::NONE,
            form,
        )
    }

    /// **T-P4b-11 (b)**: the level node's value, run-start and row-bound
    /// texts are the raw statements': `max`'s value and run start as the
    /// raw per-point statement writes them (its layout aside), the level
    /// rows and markers as the routed read bounds them.
    #[test]
    fn t_p4b_11_the_level_node_writes_the_shared_texts() {
        let value = "if(countIf(NOT is_hist AND NOT isNaN(v)) = 0, argMaxIf(v, transform(fingerprint, \
                     fps, arrayEnumerate(fps), toUInt32(0)), NOT is_hist)SEP\
                     maxIf(v, NOT is_hist AND NOT isNaN(v)))";
        let start = "toUInt8(LEADgi != lagInFrame(gi) OVER w + 1SEPOR reinterpretAsUInt64(agg) != \
                     reinterpretAsUInt64(lagInFrame(agg) OVER w)SEPOR flags != lagInFrame(flags) \
                     OVER w) AS is_new";
        let rows = "WHERE kind = 0 AND org_id = '' AND t_end > 1782906900000 AND \
                    t_end <= 1782921600000 AND fingerprint IN (fps) AND hist_n = 0";
        let markers = "OR kind = 1 AND org_id = '' AND fingerprint = 0 AND \
                       t_end > 1782906900000 AND t_last < 1782921600000 AND hist_n = 0";
        let raw = sql(GroupedOp::Max);
        let level = p4b_level(GroupedOp::Max, &[0, 0, 0, 0], RunForm::PerPoint);
        let series = p4b_level(GroupedOp::Max, &[0, 1, 2, 3], RunForm::PerSeries);
        let mut failures = Vec::new();
        let raw_layout = ",\n           ";
        let raw_start = "\n              ";
        for (what, text, needle) in [
            ("raw value", &raw, value.replace("SEP", raw_layout)),
            ("level value", &level, value.replace("SEP", ", ")),
            (
                "raw run start",
                &raw,
                start.replace("LEAD", "").replace("SEP", raw_start),
            ),
            (
                "level run start",
                &level,
                start.replace("LEAD", "gi = grid_n OR ").replace("SEP", " "),
            ),
            ("per-point rows", &level, rows.to_string()),
            ("per-point markers", &level, markers.to_string()),
            ("per-series rows", &series, rows.to_string()),
            ("per-series markers", &series, markers.to_string()),
        ] {
            if !text.contains(&needle) {
                failures.push(format!("{what}: no {needle:?}"));
            }
        }
        assert!(failures.is_empty(), "T-P4b-11:\n{}", failures.join("\n"));
    }

    /// **T-P4b-10 (text)**: one member a group reads per series: no
    /// per-point `range(`, one `GROUP BY gid, c`; several, per point.
    #[test]
    fn t_p4b_10_one_member_a_group_reads_per_series() {
        let series = p4b_level(GroupedOp::Max, &[0, 1, 2, 3], RunForm::PerSeries);
        let point = p4b_level(GroupedOp::Max, &[0, 0, 0, 0], RunForm::PerPoint);
        assert!(!series.contains("range("), "per series: {series}");
        assert_eq!(series.matches("GROUP BY gid, c").count(), 1, "{series}");
        assert!(point.contains("range("), "per point: {point}");
        assert!(!point.contains("GROUP BY gid, c"), "{point}");
    }

    /// The whole statement, byte for byte, once — so a change to any
    /// layer is visible as a text diff rather than as a property that
    /// still holds.
    #[test]
    fn the_max_template_renders_this_statement() {
        assert_eq!(
            sql(GroupedOp::Max),
            "WITH 1782907200000 AS grid_start, 15000 AS grid_step, 241 AS grid_n, \
             300000 AS lookback,\n\
             \x20    CAST(['101', '205', '990'], 'Array(UInt128)') AS fps,\n\
             \x20    CAST([0, 1, 0], 'Array(UInt32)') AS gids\n\
             SELECT gid, min(gi) AS gi_start, max(gi) AS gi_end, any(agg) AS agg, \
             any(flags) AS flags\n\
             FROM (\n\
             \x20 SELECT gid, gi, agg, flags,\n\
             \x20   sum(is_new) OVER (PARTITION BY gid ORDER BY gi \
             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS run\n\
             \x20 FROM (\n\
             \x20   SELECT gid, gi, agg, flags,\n\
             \x20     toUInt8(gi != lagInFrame(gi) OVER w + 1\n\
             \x20             OR reinterpretAsUInt64(agg) != \
             reinterpretAsUInt64(lagInFrame(agg) OVER w)\n\
             \x20             OR flags != lagInFrame(flags) OVER w) AS is_new\n\
             \x20   FROM (\n\
             \x20     SELECT gid, gi,\n\
             \x20       if(countIf(NOT is_hist AND NOT isNaN(v)) = 0, \
             argMaxIf(v, transform(fingerprint, fps, arrayEnumerate(fps), toUInt32(0)), NOT is_hist),\n\
             \x20          maxIf(v, NOT is_hist AND NOT isNaN(v))) AS agg,\n\
             \x20       toUInt8(if(countIf(NOT is_hist) > 0, 1, 0) + \
             if(countIf(is_hist) > 0, 2, 0)) AS flags\n\
             \x20     FROM (\n\
             \x20       SELECT gid, fingerprint, v, is_hist,\n\
             \x20         arrayJoin(range(\n\
             \x20           toUInt32(least(toInt64(grid_n),\n\
             \x20             if(ts <= grid_start, 0, \
             intDiv(ts - grid_start + grid_step - 1, grid_step)))),\n\
             \x20           toUInt32(least(toInt64(grid_n),\n\
             \x20             if(cover_end <= grid_start, 0, \
             intDiv(cover_end - grid_start + grid_step - 1, grid_step))))\n\
             \x20         )) AS gi\n\
             \x20       FROM (\n\
             \x20         SELECT transform(fingerprint, fps, gids, CAST(0, 'UInt32')) AS gid, \
             fingerprint,\n\
             \x20           ts, v, is_hist, stale,\n\
             \x20           least(leadInFrame(ts, 1, toInt64(1782910800000) + lookback + 1) OVER (\n\
             \x20                   PARTITION BY fingerprint ORDER BY ts, is_hist, reinterpretAsUInt64(v)\n\
             \x20                   ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING),\n\
             \x20                 ts + lookback) AS cover_end\n\
             \x20         FROM (\n\
             \x20           SELECT fingerprint, unix_milli AS ts, value AS v, \
             CAST(0, 'UInt8') AS is_hist,\n\
             \x20                  reinterpretAsUInt64(value) = 9218868437227405314 AS stale\n\
             \x20           FROM metric_samples\n\
             \x20           WHERE org_id = '' AND unix_milli > 1782906900000 AND unix_milli <= 1782910800000 \
             AND fingerprint IN (fps)\n\
             \x20           UNION ALL\n\
             \x20           SELECT fingerprint, unix_milli AS ts, CAST(0, 'Float64') AS v, \
             CAST(1, 'UInt8') AS is_hist,\n\
             \x20                  reinterpretAsUInt64(sum) = 9218868437227405314 AS stale\n\
             \x20           FROM metric_hist_samples\n\
             \x20           WHERE org_id = '' AND unix_milli > 1782906900000 AND unix_milli <= 1782910800000 \
             AND fingerprint IN (fps)\n\
             \x20         )\n\
             \x20       )\n\
             \x20       WHERE NOT stale\n\
             \x20     )\n\
             \x20     GROUP BY gi, gid\n\
             \x20   )\n\
             \x20   WINDOW w AS (PARTITION BY gid ORDER BY gi \
             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)\n\
             \x20 )\n\
             )\n\
             GROUP BY gid, run\n\
             ORDER BY gid, gi_start"
        );
    }

    /// `min` differs from `max` in ONE token, and `argMaxIf` is not one
    /// of them: the NaN payload rule selects the last member in fold
    /// order for both operations, never the extremum.
    #[test]
    fn min_differs_from_max_only_in_the_extremum_token() {
        let max = sql(GroupedOp::Max);
        let min = sql(GroupedOp::Min);
        assert_eq!(max.replace("maxIf(v, NOT", "minIf(v, NOT"), min);
        assert!(min.contains(
            "argMaxIf(v, transform(fingerprint, fps, arrayEnumerate(fps), toUInt32(0)), NOT is_hist)"
        ));
        assert!(!min.contains("argMinIf"));
    }

    /// `count`/`group` carry no `flags` column at any level, and compare
    /// their integer answer directly rather than through its bits.
    #[test]
    fn the_counting_templates_carry_no_flags_column() {
        for op in [GroupedOp::Count, GroupedOp::Group] {
            let sql = sql(op);
            assert!(!sql.contains("flags"), "{op:?} still carries flags");
            assert!(!sql.contains("reinterpretAsUInt64(agg)"), "{op:?}");
            assert!(sql.contains("OR agg != lagInFrame(agg) OVER w"), "{op:?}");
        }
        assert!(sql(GroupedOp::Count).contains("toUInt32(count()) AS agg"));
        assert!(sql(GroupedOp::Group).contains("toUInt32(1) AS agg"));
    }

    /// The grouping form reaches the statement ONLY through the `gids`
    /// array: `by`, `without` and bare render the same text for the same
    /// gid assignment, and two different assignments differ in that one
    /// line and nowhere else, within one `RunForm` (here the per-point one).
    #[test]
    fn only_the_gids_array_carries_the_grouping() {
        let first = grouped_fetch(
            &no_tenant(),
            "metric_samples",
            "metric_hist_samples",
            &[
                Fingerprint::from_raw(1).sql_literal(),
                Fingerprint::from_raw(2).sql_literal(),
            ],
            &[0, 1],
            grid(),
            0,
            100,
            GroupedOp::Max,
            &ScalarSteps::NONE,
            RunShape::of(grid(), 0, 100, RunForm::PerPoint),
        );
        let second = grouped_fetch(
            &no_tenant(),
            "metric_samples",
            "metric_hist_samples",
            &[
                Fingerprint::from_raw(1).sql_literal(),
                Fingerprint::from_raw(2).sql_literal(),
            ],
            &[0, 0],
            grid(),
            0,
            100,
            GroupedOp::Max,
            &ScalarSteps::NONE,
            RunShape::of(grid(), 0, 100, RunForm::PerPoint),
        );
        assert_ne!(first, second);
        assert_eq!(
            first.replace("[0, 1], 'Array(UInt32)'", "[0, 0], 'Array(UInt32)'"),
            second
        );
    }

    /// The window predicate comes from [`super::super::sample`]'s own
    /// producer, so the grouped statement and the per-sample statement
    /// cannot disagree about what they read.
    #[test]
    fn the_read_predicates_are_the_sample_fetchs_own_fragments() {
        let sql = sql(GroupedOp::Max);
        assert!(sql.contains(&sample::window_predicate(
            1_782_906_900_000,
            1_782_910_800_000
        )));
        // Left-open right-closed, the same as every other metrics read.
        assert!(!sql.contains("unix_milli >= 1782906900000"));
    }

    /// The sample tables carry no metric name: the series ID holds it, so
    /// the statement reads by ID alone and names no metric anywhere.
    #[test]
    fn the_statement_names_no_metric() {
        for op in [
            GroupedOp::Min,
            GroupedOp::Max,
            GroupedOp::Count,
            GroupedOp::Group,
        ] {
            let sql = sql(op);
            assert!(!sql.contains("metric_name"), "{op:?}");
            assert!(!sql.contains("PREWHERE"), "{op:?}");
            assert!(sql.contains("AND fingerprint IN (fps)"), "{op:?}");
        }
    }

    /// ADR 0008 D2, as amended by issue #549: the statement binds no
    /// relational subquery through a common table expression. The
    /// `WITH … AS <alias>` forms here are a scalar and two arrays, which
    /// the rule permits — and which ClickHouse's own parser gives no
    /// binding node, the property `tests/live_sql_corpus_ast.rs` checks
    /// against the server rather than against a regex.
    #[test]
    fn the_with_clause_binds_no_relational_subquery() {
        for op in [
            GroupedOp::Min,
            GroupedOp::Max,
            GroupedOp::Count,
            GroupedOp::Group,
        ] {
            assert!(!sql(op).contains("AS (SELECT"), "{op:?}");
        }
    }

    // ------------------------- issue #989 step P8a, an aggregate's stages

    const FOLDS: &str = include_str!("../../../tests/golden/promql_compiler/p8a_folds.txt");
    const PAIRS: &str = include_str!("../../../tests/golden/promql_compiler/p8b_pairs.txt");

    /// The design's example grid: 52 steps of 60 s from 03:48 UTC.
    fn plan_grid() -> Grid {
        Grid {
            start_ms: 1_791_431_280_000,
            step_ms: 60_000,
            points: 52,
            lookback_ms: 300_000,
            later_ms: Some(0),
        }
    }

    fn grouping_of(text: &str) -> Option<Grouping> {
        let list = |names: &str| -> Vec<String> {
            names
                .trim_start_matches('(')
                .trim_end_matches(')')
                .split(", ")
                .map(str::to_string)
                .collect()
        };
        if text == "none" {
            None
        } else if let Some(rest) = text.strip_prefix("by ") {
            Some(Grouping {
                without: false,
                labels: list(rest),
            })
        } else if let Some(rest) = text.strip_prefix("without ") {
            Some(Grouping {
                without: true,
                labels: list(rest),
            })
        } else {
            panic!("unknown grouping {text}")
        }
    }

    /// `op` over a leaf of `m`, on `grid`: `func` over five minutes, read raw
    /// or at `level`.
    fn fold_sql(
        tenant: &Tenant,
        grid: Grid,
        level: Option<LevelRead<'_>>,
        (op, func): (RangeAggOp, PushedRangeFn),
        steps: &ScalarSteps,
    ) -> String {
        let window = range_window(grid, 300_000);
        let side = SideSql {
            tenant,
            samples_table: "metric_samples",
            table: TableName::Lhs,
            func,
            range_ms: 300_000,
            scale: None,
            grid,
            window,
            level,
        };
        fold_statement(&FoldSql {
            grid,
            side,
            built: BuiltLeaves::of_sides(grid, &[Some(side)]),
            pair: None,
            op,
            steps,
            hist_samples_table: "metric_hist_samples",
            hist_parts: level.map(|_| "P"),
        })
    }

    /// The level read of [`fold_sql`]'s leaf, its built point told or not.
    fn fold_level(grid: Grid, built: bool) -> LevelRead<'static> {
        let window = range_window(grid, 300_000);
        LevelRead {
            use_: pulsus_promql::RollupUse::Counter,
            table: "metric_samples_60s",
            res_ms: 60_000,
            served: window,
            built: built.then_some(BuiltCut {
                shard: "_shard_num",
                shards: 2,
            }),
            markers_hi: window.1,
        }
    }

    fn raw_fold(op: RangeAggOp, func: PushedRangeFn) -> String {
        fold_sql(
            &no_tenant(),
            plan_grid(),
            None,
            (op, func),
            &ScalarSteps::NONE,
        )
    }

    fn op_of(text: &str) -> RangeAggOp {
        match text {
            "sum" => RangeAggOp::Sum,
            "avg" => RangeAggOp::Avg,
            "count" => RangeAggOp::Count,
            "min" => RangeAggOp::Min,
            "max" => RangeAggOp::Max,
            "group" => RangeAggOp::Group,
            other => panic!("unknown op {other}"),
        }
    }

    fn func_of(text: &str) -> PushedRangeFn {
        match text {
            "rate" => PushedRangeFn::Rate,
            "irate" => PushedRangeFn::Irate,
            "increase" => PushedRangeFn::Increase,
            other => panic!("unknown function {other}"),
        }
    }

    /// The recorded statements: each function and each aggregation read raw,
    /// and `sum` over `rate` at a level.
    const FOLD_SECTIONS: [&str; 10] = [
        "sum rate raw",
        "sum irate raw",
        "sum increase raw",
        "avg rate raw",
        "count rate raw",
        "min rate raw",
        "max rate raw",
        "group rate raw",
        "sum rate level",
        "sum rate level, built point told",
    ];

    fn render_section(key: &str) -> String {
        let mut parts = key.splitn(3, ' ');
        let op = op_of(parts.next().expect("op"));
        let func = func_of(parts.next().expect("func"));
        let level = match parts.next().expect("what is read") {
            "raw" => None,
            read => Some(fold_level(plan_grid(), read.ends_with("told"))),
        };
        fold_sql(
            &no_tenant(),
            plan_grid(),
            level,
            (op, func),
            &ScalarSteps::NONE,
        )
    }

    /// An aggregate's statement is the recorded one, byte for byte.
    #[test]
    fn every_fold_section_renders_its_golden() {
        let mut got = String::new();
        for key in FOLD_SECTIONS {
            got.push_str(&format!("-- golden[{key}]\n{}\n", render_section(key)));
        }
        if let Ok(path) = std::env::var("P8A_WRITE") {
            std::fs::write(path, &got).expect("write the statements");
        }
        assert_eq!(got, FOLDS);
    }

    /// The two sides of a recorded pair: `rate` over five minutes on the
    /// left, and on the right the same, or over another range (`two`), read
    /// raw beside a level or not (`mixed`).
    fn pair_sql(key: &str) -> String {
        let has = |word: &str| key.split(' ').any(|part| part == word);
        let grid = plan_grid();
        let level = || has("level").then(|| fold_level(grid, true));
        let tenant = no_tenant();
        let side = |table, range_ms| SideSql {
            tenant: &tenant,
            samples_table: "metric_samples",
            table,
            func: PushedRangeFn::Rate,
            range_ms,
            scale: None,
            grid,
            window: range_window(grid, range_ms),
            level: level(),
        };
        let second = SideSql {
            level: if has("mixed") { None } else { level() },
            ..side(TableName::Rhs, 600_000)
        };
        let first = side(TableName::Lhs, 300_000);
        let second = has("two").then_some(second);
        let pair = PairSql {
            second,
            op: if has("above") {
                JoinOp::Gt
            } else {
                JoinOp::Div
            },
            bool_modifier: false,
            one_is_left: match (has("group_left"), has("group_right")) {
                (true, _) => Some(false),
                (_, true) => Some(true),
                _ => None,
            },
            checked: has("checked"),
            adds: has("added"),
        };
        fold_statement(&FoldSql {
            grid,
            side: first,
            built: BuiltLeaves::of_sides(grid, &[Some(first), second]),
            pair: Some(pair),
            op: RangeAggOp::Sum,
            steps: &ScalarSteps::NONE,
            hist_samples_table: "metric_hist_samples",
            hist_parts: has("level").then_some("P"),
        })
    }

    /// Each way to pair, one read and two, raw and at a level.
    const PAIR_SECTIONS: [&str; 15] = [
        "one raw",
        "one raw above",
        "one raw checked",
        "one raw checked above",
        "one raw group_left",
        "one raw group_right",
        "one raw group_left checked",
        "one raw group_left checked added",
        "two raw",
        "two raw group_left checked added",
        "one level",
        "one level checked",
        "two level",
        "two level group_right checked added",
        "two level mixed",
    ];

    /// **T-P8b-7** (issue #989 step P8b): a pair's statement is the recorded
    /// one, byte for byte.
    #[test]
    fn t_p8b_7_every_pair_section_renders_its_golden() {
        let mut got = String::new();
        for key in PAIR_SECTIONS {
            got.push_str(&format!("-- golden[{key}]\n{}\n", pair_sql(key)));
        }
        if let Ok(path) = std::env::var("P8B_WRITE") {
            std::fs::write(path, &got).expect("write the statements");
        }
        assert_eq!(got, PAIRS);
    }

    /// The window is `(grid start - range, grid end]` on both tables, and
    /// the stale literal is the model's stale marker.
    #[test]
    fn the_raw_fold_reads_its_window_and_drops_stale_markers() {
        let sql = raw_fold(RangeAggOp::Sum, PushedRangeFn::Rate);
        let window = sample::window_predicate(1_791_430_980_000, 1_791_434_340_000);
        assert_eq!(sql.matches(&window).count(), 2, "both tables, one window");
        assert!(sql.contains(&format!(
            "reinterpretAsUInt64(value) != {}",
            pulsus_model::STALE_NAN_BITS
        )));
    }

    /// Issue #913 part 5 (U1): the windows stage places each sample over
    /// the steps it is the last and the first of by where it falls on the
    /// grid — two bucket arrays and two flattens — with no sort and no
    /// fill, for every carry and every range function.
    #[test]
    fn the_windows_stage_places_steps_without_sorting() {
        for func in [
            PushedRangeFn::Rate,
            PushedRangeFn::Irate,
            PushedRangeFn::Increase,
        ] {
            let sql = series_windows("  SELECT 1", "1 AS sn", "range_ms", func);
            let at = format!("{func:?}");
            for unwanted in ["arrayFill(", "arrayReverseFill(", "* 2"] {
                assert!(!sql.contains(unwanted), "{at}: `{unwanted}` in {sql}");
            }
            // The steps and the falls in them, only where one falls.
            let falls = "if(length(ks) = grid_n, ks.2,\n";
            let after = sql.split_once(falls).expect("the falls").1;
            let sorts = |text: &str| text.matches("arraySort(").count();
            assert_eq!((sorts(&sql), sorts(after)), (2, 2), "{at}: {sql}");
            assert_eq!(
                sql.matches("arrayWithConstant(z - a, x)").count(),
                2,
                "{at}: {sql}"
            );
            assert_eq!(sql.matches(") AS c,").count(), 1, "{at}: {sql}");
            assert_eq!(sql.matches(") AS d").count(), 1, "{at}: {sql}");
        }
    }

    /// T7: the three grouping forms of the group key, as text.
    #[test]
    fn the_group_key_expression_renders_each_grouping_form() {
        assert_eq!(
            group_key_expression(None),
            "CAST([], 'Array(Tuple(String, String))')"
        );
        assert_eq!(
            group_key_expression(grouping_of("by (a, b)").as_ref()),
            "arrayFilter(kv -> kv.1 IN ('a', 'b'), JSONExtractKeysAndValues(l, 'String'))"
        );
        assert_eq!(
            group_key_expression(grouping_of("without (a)").as_ref()),
            "arrayFilter(kv -> kv.1 NOT IN ('a'), JSONExtractKeysAndValues(l, 'String'))"
        );
        // A label name reaches the statement through the string escaper.
        assert_eq!(
            group_key_expression(grouping_of("by (it's)").as_ref()),
            "arrayFilter(kv -> kv.1 IN ('it\\'s'), JSONExtractKeysAndValues(l, 'String'))"
        );
    }

    /// T7: for every op and function the statement takes its series' numbers
    /// from the table sent beside it, once, and the samples and the histogram
    /// count read their set from that table; it carries no ID and no label.
    #[test]
    fn every_by_id_statement_reads_through_the_id_statement() {
        for op in [
            RangeAggOp::Sum,
            RangeAggOp::Avg,
            RangeAggOp::Count,
            RangeAggOp::Min,
            RangeAggOp::Max,
            RangeAggOp::Group,
            RangeAggOp::Stddev,
            RangeAggOp::Stdvar,
            RangeAggOp::Quantile(crate::metrics::grouped::Phi::of(0.9).expect("a quantile")),
        ] {
            for func in [
                PushedRangeFn::Rate,
                PushedRangeFn::Irate,
                PushedRangeFn::Increase,
            ] {
                let sql = raw_fold(op, func);
                let what = format!("{op:?} {func:?}");
                for (text, times) in [
                    (" FROM ids_lhs) AS series,", 1),
                    ("ids_lhs", 3),
                    ("fingerprint IN (SELECT fp FROM ids_lhs)", 2),
                    ("arrayJoin(series_ids)", 0),
                    (" IN (", 2),
                    ("org_id = ''", 2),
                    ("metric_labels", 0),
                    ("JOIN", 0),
                    ("JSONExtract", 0),
                    ("WINDOW ", 0),
                    (&range_agg_expression(op), 1),
                ] {
                    assert_eq!(sql.matches(text).count(), times, "{what}, {text}: {sql}");
                }
                assert!(
                    sql.ends_with(
                        "UNION ALL\nSELECT toUInt32(0) AS sn, CAST([(grid_n + 1, hist_n)], \
                         'Array(Tuple(UInt32, Float64))') AS points\nWHERE hist_n > 0"
                    ),
                    "{what}: {sql}"
                );
            }
        }
    }

    // ------------------------------------------ issue #579 part 4, T11

    const T11_START: i64 = 1_793_300_400_000;
    const T11_END: i64 = T11_START + 720 * 120_000;
    const T11_WINDOW: (i64, i64) = (T11_START - 600_000, T11_END);
    fn t11_level() -> LevelRead<'static> {
        LevelRead {
            use_: pulsus_promql::RollupUse::Counter,
            table: "metric_samples_60s",
            res_ms: 60_000,
            served: T11_WINDOW,
            built: None,
            markers_hi: T11_WINDOW.1,
        }
    }

    /// **T6-3** (issue #989 step 6.1), render/grouped.rs's helpers: the member
    /// condition, one side's window, and the two sides'
    /// condition in the order given.
    #[test]
    fn t6_3_the_window_member_and_side_helpers_write_exactly() {
        let mut failures = Vec::new();
        fn eq(failures: &mut Vec<String>, what: &str, got: String, want: &str) {
            if got != want {
                failures.push(format!("{what}: {got:?}, want {want:?}"));
            }
        }
        // Review note 1: the name is passed already quoted.
        eq(
            &mut failures,
            "scope name",
            crate::metrics::render::names::scope(
                Some("'m'"),
                crate::metrics::render::names::Set::Lookup("IDS"),
                Some("            "),
            )
            .to_string(),
            "metric_name = 'm'\n            AND fingerprint IN (\nIDS\n            )",
        );
        eq(
            &mut failures,
            "scope",
            crate::metrics::render::names::scope(
                None,
                crate::metrics::render::names::Set::Lookup("IDS"),
                Some("            "),
            )
            .to_string(),
            "fingerprint IN (\nIDS\n            )",
        );
        // The histograms of one read's series, and of two reads'.
        let tenant = no_tenant();
        let side = |table, range_ms| SideSql {
            tenant: &tenant,
            samples_table: "metric_samples",
            table,
            func: PushedRangeFn::Rate,
            range_ms,
            scale: None,
            grid: grid(),
            window: (1, 2),
            level: None,
        };
        let fold = |second| FoldSql {
            grid: grid(),
            side: side(TableName::Lhs, 300_000),
            pair: Some(PairSql {
                second,
                op: JoinOp::of(BinOp::Add).expect("a pushed operator"),
                bool_modifier: false,
                one_is_left: None,
                checked: false,
                adds: false,
            }),
            op: RangeAggOp::Sum,
            steps: &ScalarSteps::NONE,
            hist_samples_table: "metric_hist_samples",
            hist_parts: None,
            built: None,
        };
        let one = "(fingerprint IN (SELECT fp FROM ids_lhs) AND unix_milli > 1782906900000 AND unix_milli <= 1782910800000)";
        eq(
            &mut failures,
            "one read's",
            fold(None).own_histograms(),
            one,
        );
        eq(
            &mut failures,
            "two reads'",
            fold(Some(side(TableName::Rhs, 600_000))).own_histograms(),
            &format!(
                "{one} OR (fingerprint IN (SELECT fp FROM ids_rhs) AND unix_milli > 1782906600000 AND unix_milli <= 1782910800000)"
            ),
        );
        assert!(failures.is_empty(), "T6-3:\n{}", failures.join("\n"));
    }

    /// **T6-4** (issue #989 step 6.1), render/grouped.rs's sites S19–S26 for
    /// tenant `t2`: each text equals the base's, at its exact length.
    #[test]
    fn t6_4_grouped_sql_rs_sites_are_exact() {
        use crate::metrics::t6_4::{check, t2};
        let t2 = t2();
        let side = |table, level| SideSql {
            tenant: &t2,
            samples_table: "metric_samples",
            table,
            func: PushedRangeFn::Rate,
            range_ms: 300_000,
            scale: None,
            grid: grid(),
            window: T11_WINDOW,
            level,
        };
        let fold = |level, pair, hist_parts| {
            fold_statement(&FoldSql {
                grid: grid(),
                side: side(TableName::Lhs, level),
                pair,
                op: RangeAggOp::Sum,
                steps: &ScalarSteps::NONE,
                hist_samples_table: "metric_hist_samples",
                hist_parts,
                built: None,
            })
        };
        check(
            &[
                (
                    "S19",
                    run_samples(
                        &t2,
                        "metric_samples",
                        "metric_hist_samples",
                        (1, 2),
                        "fps",
                        "",
                    ),
                ),
                ("S20", fold(None, None, None)),
                (
                    "S22",
                    level_scan(&t2, TableName::Lhs, &t11_level(), counter_rows("RANGE")),
                ),
                (
                    "S25",
                    fold(
                        None,
                        Some(PairSql {
                            second: Some(side(TableName::Rhs, Some(t11_level()))),
                            op: JoinOp::of(BinOp::Add).expect("a pushed operator"),
                            bool_modifier: false,
                            one_is_left: None,
                            checked: false,
                            adds: false,
                        }),
                        Some("P"),
                    ),
                ),
                ("S26", fold(Some(t11_level()), None, Some("P"))),
            ],
            T6_4_GROUPED_SQL,
        );
    }

    /// T6-4: grouped_sql.rs's texts on the base (ddc06311); S20 and S26 are
    /// the aggregate's statement, read raw and at a level (step P8a), and S25 is
    /// a pair's, raw beside a level (step P8b).
    const T6_4_GROUPED_SQL: &[(&str, &str)] = &[
        (
            "S19",
            "SELECT fingerprint, unix_milli AS ts, value AS v, CAST(0, 'UInt8') AS is_hist,\n                   reinterpretAsUInt64(value) = 9218868437227405314 AS stale\n            FROM metric_samples\n            WHERE org_id = 't2' AND unix_milli > 1 AND unix_milli <= 2 AND fingerprint IN (fps)\n            UNION ALL\n            SELECT fingerprint, unix_milli AS ts, CAST(0, 'Float64') AS v, CAST(1, 'UInt8') AS is_hist,\n                   reinterpretAsUInt64(sum) = 9218868437227405314 AS stale\n            FROM metric_hist_samples\n            WHERE org_id = 't2' AND unix_milli > 1 AND unix_milli <= 2 AND fingerprint IN (fps)",
        ),
        (
            "S22",
            "SELECT fingerprint, arraySort(groupArrayIf((t_end, t_last, last, inc,\n    toUInt32(if(t_end <= grid_start, 0, least(intDiv(t_end - grid_start + grid_step - 1, grid_step), grid_n))),\n    toUInt32(if(t_end <= grid_start - RANGE, 0, least(intDiv(t_end - (grid_start - RANGE) + grid_step - 1, grid_step), grid_n)))), t_last > 0)) AS e\nFROM metric_samples_60s\nWHERE kind = 0 AND org_id = 't2' AND t_end > 1793299800000 AND t_end <= 1793386800000 AND fingerprint IN (SELECT fp FROM ids_lhs) AND hist_n = 0\nGROUP BY fingerprint\nHAVING notEmpty(e)",
        ),
        (
            "S25",
            "WITH 1782907200000 AS grid_start, 15000 AS grid_step, 241 AS grid_n,\n  (SELECT arraySort(groupArray((rank, fp, matched, side, grouped))) FROM ids_lhs) AS series,\n  series.2 AS series_ids,\n  (SELECT arraySort(groupArray((rank, fp, matched, side, grouped))) FROM ids_rhs) AS second,\n  second.2 AS second_ids,\n  arrayConcat(series.3, second.3) AS matched,\n  arrayConcat(series.4, second.4) AS side,\n  arrayConcat(series.5, second.5) AS grouped,\n  ifNull((SELECT count() FROM metric_hist_samples WHERE org_id = 't2' AND ((fingerprint IN (SELECT fp FROM ids_lhs) AND unix_milli > 1782906900000 AND unix_milli <= 1782910800000) OR (fingerprint IN (SELECT fp FROM ids_rhs) AND unix_milli > 1793299800000 AND unix_milli <= 1793386800000))), 0) AS own_n,\n  ifNull((SELECT count() FROM metric_hist_samples WHERE org_id = 't2' AND (P)), 0) AS hist_n\nSELECT g AS sn, arraySort(groupArray((gi, agg))) AS points\nFROM (\nSELECT g, gi,\n  arrayCumSum(arrayPushFront(vs, 0.)) AS t,\n  arrayLastIndex(x -> isInfinite(x), t) AS inf_at,\n  arrayMap((p, x, s, j) -> if(j <= inf_at, 0., if(abs(p) >= abs(x), (p - s) + x, (x - s) + p)),\n           arrayPopBack(t), vs, arrayPopFront(t), arrayEnumerate(vs)) AS terms,\n  t[-1] + arrayCumSum(arrayPushFront(terms, 0.))[-1] AS agg\nFROM (\n  SELECT grouped[sn] AS g, gi, arraySort((x, r) -> r, groupArray(v), groupArray(sn)) AS vs\n  FROM (\nSELECT k AS sn, gi, mv + ov AS v\nFROM (\nSELECT matched[sn] AS k, gi, anyIf(v, bitTest(side[sn], 0)) AS mv, anyIf(v, bitTest(side[sn], 1)) AS ov, groupBitOr(side[sn]) AS sides\nFROM (\nSELECT sn, gi, v FROM (\nSELECT sn, toUInt32(st.4) AS gi,\n  st.1.2 AS i_f, st.1.1 AS t_f, st.1.3 AS y_f, st.2.2 AS i_l, st.2.1 AS t_l, st.2.3 AS y_l, st.3 AS result,\n        i_l - i_f + 1 AS n,\n        toFloat64(t_f - (grid_start + gi * grid_step - 300000)) / 1000. AS d_start_raw,\n        toFloat64((grid_start + gi * grid_step) - t_l) / 1000. AS d_end_raw,\n        toFloat64(t_l - t_f) / 1000. AS sampled,\n        sampled / toFloat64(n - 1) AS avg_dur,\n        avg_dur * 1.1 AS threshold,\n        if(d_start_raw >= threshold, avg_dur / 2., d_start_raw) AS d_start_1,\n        if(result > 0. AND y_f >= 0., sampled * (y_f / result), d_start_1) AS d_zero,\n        if(d_zero < d_start_1, d_zero, d_start_1) AS d_start,\n        if(d_end_raw >= threshold, avg_dur / 2., d_end_raw) AS d_end,\n        ((sampled + d_start + d_end) / sampled) / (toFloat64(300000) / 1000.) AS factor,\n        result * factor AS v\nFROM (\n        SELECT transform(fingerprint, series_ids, arrayEnumerate(series_ids), toUInt32(0)) AS sn,\n          arrayJoin(arrayFilter(x -> x.1.2 > 0 AND x.2.2 > x.1.2, arrayZip(firsts, lasts,\n            if(length(ks) = grid_n, ks.2,\n               arrayMap(x -> arrayCumSum(x)[-1], arraySplit((x, k) -> k % 4294967296 = 0, arraySort((x, k) -> k, ks.2, ks.1), arraySort(ks.1)))),\n            range(grid_n)))) AS st\n        FROM (\n          SELECT fingerprint,\n            arrayConcat(arrayMap(g -> (grid_start + toInt64(g) * grid_step, toUInt32(0), 0.), range(c[1])),\n                        arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), pts, c, arrayPushBack(arrayPopFront(c), toUInt32(grid_n))))) AS lasts,\n            arrayConcat(arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), pts, arrayPushFront(arrayPopBack(d), toUInt32(0)), d)),\n                        arrayMap(g -> (grid_start + toInt64(g) * grid_step - 300000, toUInt32(0), 0.), range(d[-1], grid_n))) AS firsts,\n            arrayConcat(arrayMap((f, l, g) -> (g * 4294967296, if(f.3 < 0., (l.3 - f.3) + 0., l.3 - f.3)), firsts, lasts, range(grid_n)),\n                        arrayFlatten(arrayMap((x, p, a, z) -> arrayMap(g -> (g * 4294967296 + x.2, p.3), range(a, if(x.3 < p.3, z, a))),\n                                              pts, arrayPushFront(arrayPopBack(pts), pts[1]), c, arrayPushFront(arrayPopBack(d), d[1])))) AS ks\n          FROM (\n            SELECT fingerprint, pts,\n              arrayMap(x -> toUInt32(if(x.1 <= grid_start, 0, least(intDiv(x.1 - grid_start + grid_step - 1, grid_step), grid_n))), pts) AS c,\n              arrayMap(x -> toUInt32(if(x.1 <= grid_start - 300000, 0, least(intDiv(x.1 - (grid_start - 300000) + grid_step - 1, grid_step), grid_n))), pts) AS d\n            FROM (\n              SELECT fingerprint,\n                arrayMap((t, j, y) -> (t, toUInt32(j), y), ts, arrayEnumerate(ts), ys) AS pts\n              FROM (\n                SELECT fingerprint,\n                  arrayFilter((t, k) -> k, arrayMap(x -> x.1, raw), keep) AS ts,\n                  arrayMap(b -> reinterpretAsFloat64(b), arrayFilter((b, k) -> k, arrayMap(x -> x.2, raw), keep)) AS ys\n                FROM (\n                  SELECT fingerprint, raw,\n                    arrayMap((x, p) -> x.1 != p.1 OR x.2 != p.2, raw, arrayPushFront(arrayPopBack(raw), (toInt64(-9223372036854775808), toUInt64(0)))) AS keep\n                  FROM (\nSELECT fingerprint, arraySort(arrayZip(groupArray(unix_milli), arrayMap(v -> reinterpretAsUInt64(v), groupArray(value)))) AS raw\nFROM metric_samples\nWHERE org_id = 't2' AND unix_milli > 1782906900000 AND unix_milli <= 1782910800000 AND fingerprint IN (SELECT fp FROM ids_lhs)\n  AND reinterpretAsUInt64(value) != 9218868437227405314 AND hist_n = 0 AND own_n = 0\nGROUP BY fingerprint\n                  )\n                )\n              )\n            )\n          )\n        )\n)\n)\nUNION ALL\nSELECT if(sn = 0, 0, sn + length(series_ids)) AS sn, gi, v FROM (\nSELECT sn, gi,\n  avg_dur * 1.1 AS threshold,\n  if(d_start_raw >= threshold, avg_dur / 2., d_start_raw) AS d_start_1,\n  if(result > 0. AND y_f >= 0., sampled * (y_f / result), d_start_1) AS d_zero,\n  if(d_zero < d_start_1, d_zero, d_start_1) AS d_start,\n  if(d_end_raw >= threshold, avg_dur / 2., d_end_raw) AS d_end,\n  ((sampled + d_start + d_end) / sampled) / (toFloat64(300000) / 1000.) AS factor,\n  result * factor AS v\nFROM (\n  SELECT sn, gi, i_f, t_f, y_f, i_l, t_l, y_l,\n    if(y_f < 0., (y_l - y_f) + 0., y_l - y_f) AS base,\n    if(empty(rs), base, arrayCumSum(arrayPushFront(arrayMap(x -> x.2, arrayFilter(x -> x.1 > i_f AND x.1 <= i_l, rs)), base))[-1]) AS result,\n  i_l - i_f + 1 AS n,\n  toFloat64(t_f - (grid_start + gi * grid_step - 300000)) / 1000. AS d_start_raw,\n  toFloat64((grid_start + gi * grid_step) - t_l) / 1000. AS d_end_raw,\n  toFloat64(t_l - t_f) / 1000. AS sampled,\n  sampled / toFloat64(n - 1) AS avg_dur\n  FROM (\n    SELECT sn, rs, toUInt32(st.3) AS gi,\n      st.1.1 AS i_f, st.1.2 AS t_f, st.1.3 AS y_f, st.2.1 AS i_l, st.2.2 AS t_l, st.2.3 AS y_l\n    FROM (\n      SELECT transform(fingerprint, second_ids, arrayEnumerate(second_ids), toUInt32(0)) AS sn,\n      arrayZip(arrayEnumerate(cv), e.2, cv) AS lt, lt AS ft,\n      arrayFilter(x -> x.1 > 0, arrayMap((y, yp, j) -> if(j > 1 AND y < yp, (toUInt32(j), yp), (toUInt32(0), 0.)),\n                                          cv, arrayPushFront(arrayPopBack(cv), 0.), arrayEnumerate(cv))) AS rs,\n      arrayJoin(arrayFilter(x -> x.1.1 > 0 AND x.2.1 > x.1.1, arrayZip(\n        arrayConcat(arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), ft, arrayPushFront(arrayPopBack(e.6), toUInt32(0)), e.6)),\n                    arrayWithConstant(grid_n - e.6[-1], (toUInt32(0), toInt64(0), 0.))),\n        arrayConcat(arrayWithConstant(e.5[1], (toUInt32(0), toInt64(0), 0.)),\n                    arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), lt, e.5, arrayPushBack(arrayPopFront(e.5), toUInt32(grid_n))))),\n        range(grid_n)))) AS st\n      FROM (\n      SELECT fingerprint, e,\n      arrayFirstIndex(y -> NOT isNaN(y), e.3) AS s,\n      arrayCumSum(arrayMap((y, x, i) -> if(i < s, 0., if(i = s, y, x)), e.3, e.4, arrayEnumerate(e.3))) AS c,\n      arrayMap((y, x) -> if(isNaN(y), y, x), e.3, c) AS cv\n      FROM (\nSELECT fingerprint, arraySort(groupArrayIf((t_end, t_last, last, inc,\n    toUInt32(if(t_end <= grid_start, 0, least(intDiv(t_end - grid_start + grid_step - 1, grid_step), grid_n))),\n    toUInt32(if(t_end <= grid_start - 300000, 0, least(intDiv(t_end - (grid_start - 300000) + grid_step - 1, grid_step), grid_n)))), t_last > 0)) AS e\nFROM metric_samples_60s\nWHERE kind = 0 AND org_id = 't2' AND t_end > 1793299800000 AND t_end <= 1793386800000 AND fingerprint IN (SELECT fp FROM ids_rhs) AND hist_n = 0\nGROUP BY fingerprint\nHAVING notEmpty(e)\n      )\n      )\n    )\n  )\n)\n)\n)\nGROUP BY k, gi\nHAVING sides = 3\n)\n  )\n  GROUP BY g, gi\n)\n)\nGROUP BY g\nUNION ALL\nSELECT toUInt32(0) AS sn, CAST([(grid_n + 1, own_n), (grid_n + 2, hist_n)], 'Array(Tuple(UInt32, Float64))') AS points\nWHERE hist_n > 0 OR own_n > 0",
        ),
        (
            "S20",
            "WITH 1782907200000 AS grid_start, 15000 AS grid_step, 241 AS grid_n,\n  (SELECT arraySort(groupArray((rank, fp, toUInt32(labels)))) FROM ids_lhs) AS series,\n  series.2 AS series_ids,\n  series.3 AS grouped,\n  ifNull((SELECT count() FROM metric_hist_samples WHERE org_id = 't2' AND ((fingerprint IN (SELECT fp FROM ids_lhs) AND unix_milli > 1782906900000 AND unix_milli <= 1782910800000))), 0) AS hist_n\nSELECT g AS sn, arraySort(groupArray((gi, agg))) AS points\nFROM (\nSELECT g, gi,\n  arrayCumSum(arrayPushFront(vs, 0.)) AS t,\n  arrayLastIndex(x -> isInfinite(x), t) AS inf_at,\n  arrayMap((p, x, s, j) -> if(j <= inf_at, 0., if(abs(p) >= abs(x), (p - s) + x, (x - s) + p)),\n           arrayPopBack(t), vs, arrayPopFront(t), arrayEnumerate(vs)) AS terms,\n  t[-1] + arrayCumSum(arrayPushFront(terms, 0.))[-1] AS agg\nFROM (\n  SELECT grouped[sn] AS g, gi, arraySort((x, r) -> r, groupArray(v), groupArray(sn)) AS vs\n  FROM (\nSELECT sn, toUInt32(st.4) AS gi,\n  st.1.2 AS i_f, st.1.1 AS t_f, st.1.3 AS y_f, st.2.2 AS i_l, st.2.1 AS t_l, st.2.3 AS y_l, st.3 AS result,\n        i_l - i_f + 1 AS n,\n        toFloat64(t_f - (grid_start + gi * grid_step - 300000)) / 1000. AS d_start_raw,\n        toFloat64((grid_start + gi * grid_step) - t_l) / 1000. AS d_end_raw,\n        toFloat64(t_l - t_f) / 1000. AS sampled,\n        sampled / toFloat64(n - 1) AS avg_dur,\n        avg_dur * 1.1 AS threshold,\n        if(d_start_raw >= threshold, avg_dur / 2., d_start_raw) AS d_start_1,\n        if(result > 0. AND y_f >= 0., sampled * (y_f / result), d_start_1) AS d_zero,\n        if(d_zero < d_start_1, d_zero, d_start_1) AS d_start,\n        if(d_end_raw >= threshold, avg_dur / 2., d_end_raw) AS d_end,\n        ((sampled + d_start + d_end) / sampled) / (toFloat64(300000) / 1000.) AS factor,\n        result * factor AS v\nFROM (\n        SELECT transform(fingerprint, series_ids, arrayEnumerate(series_ids), toUInt32(0)) AS sn,\n          arrayJoin(arrayFilter(x -> x.1.2 > 0 AND x.2.2 > x.1.2, arrayZip(firsts, lasts,\n            if(length(ks) = grid_n, ks.2,\n               arrayMap(x -> arrayCumSum(x)[-1], arraySplit((x, k) -> k % 4294967296 = 0, arraySort((x, k) -> k, ks.2, ks.1), arraySort(ks.1)))),\n            range(grid_n)))) AS st\n        FROM (\n          SELECT fingerprint,\n            arrayConcat(arrayMap(g -> (grid_start + toInt64(g) * grid_step, toUInt32(0), 0.), range(c[1])),\n                        arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), pts, c, arrayPushBack(arrayPopFront(c), toUInt32(grid_n))))) AS lasts,\n            arrayConcat(arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), pts, arrayPushFront(arrayPopBack(d), toUInt32(0)), d)),\n                        arrayMap(g -> (grid_start + toInt64(g) * grid_step - 300000, toUInt32(0), 0.), range(d[-1], grid_n))) AS firsts,\n            arrayConcat(arrayMap((f, l, g) -> (g * 4294967296, if(f.3 < 0., (l.3 - f.3) + 0., l.3 - f.3)), firsts, lasts, range(grid_n)),\n                        arrayFlatten(arrayMap((x, p, a, z) -> arrayMap(g -> (g * 4294967296 + x.2, p.3), range(a, if(x.3 < p.3, z, a))),\n                                              pts, arrayPushFront(arrayPopBack(pts), pts[1]), c, arrayPushFront(arrayPopBack(d), d[1])))) AS ks\n          FROM (\n            SELECT fingerprint, pts,\n              arrayMap(x -> toUInt32(if(x.1 <= grid_start, 0, least(intDiv(x.1 - grid_start + grid_step - 1, grid_step), grid_n))), pts) AS c,\n              arrayMap(x -> toUInt32(if(x.1 <= grid_start - 300000, 0, least(intDiv(x.1 - (grid_start - 300000) + grid_step - 1, grid_step), grid_n))), pts) AS d\n            FROM (\n              SELECT fingerprint,\n                arrayMap((t, j, y) -> (t, toUInt32(j), y), ts, arrayEnumerate(ts), ys) AS pts\n              FROM (\n                SELECT fingerprint,\n                  arrayFilter((t, k) -> k, arrayMap(x -> x.1, raw), keep) AS ts,\n                  arrayMap(b -> reinterpretAsFloat64(b), arrayFilter((b, k) -> k, arrayMap(x -> x.2, raw), keep)) AS ys\n                FROM (\n                  SELECT fingerprint, raw,\n                    arrayMap((x, p) -> x.1 != p.1 OR x.2 != p.2, raw, arrayPushFront(arrayPopBack(raw), (toInt64(-9223372036854775808), toUInt64(0)))) AS keep\n                  FROM (\nSELECT fingerprint, arraySort(arrayZip(groupArray(unix_milli), arrayMap(v -> reinterpretAsUInt64(v), groupArray(value)))) AS raw\nFROM metric_samples\nWHERE org_id = 't2' AND unix_milli > 1782906900000 AND unix_milli <= 1782910800000 AND fingerprint IN (SELECT fp FROM ids_lhs)\n  AND reinterpretAsUInt64(value) != 9218868437227405314 AND hist_n = 0\nGROUP BY fingerprint\n                  )\n                )\n              )\n            )\n          )\n        )\n)\n  )\n  GROUP BY g, gi\n)\n)\nGROUP BY g\nUNION ALL\nSELECT toUInt32(0) AS sn, CAST([(grid_n + 1, hist_n)], 'Array(Tuple(UInt32, Float64))') AS points\nWHERE hist_n > 0",
        ),
        (
            "S26",
            "WITH 1782907200000 AS grid_start, 15000 AS grid_step, 241 AS grid_n,\n  (SELECT arraySort(groupArray((rank, fp, toUInt32(labels)))) FROM ids_lhs) AS series,\n  series.2 AS series_ids,\n  series.3 AS grouped,\n  ifNull((SELECT count() FROM metric_hist_samples WHERE org_id = 't2' AND (P)), 0) AS hist_n\nSELECT g AS sn, arraySort(groupArray((gi, agg))) AS points\nFROM (\nSELECT g, gi,\n  arrayCumSum(arrayPushFront(vs, 0.)) AS t,\n  arrayLastIndex(x -> isInfinite(x), t) AS inf_at,\n  arrayMap((p, x, s, j) -> if(j <= inf_at, 0., if(abs(p) >= abs(x), (p - s) + x, (x - s) + p)),\n           arrayPopBack(t), vs, arrayPopFront(t), arrayEnumerate(vs)) AS terms,\n  t[-1] + arrayCumSum(arrayPushFront(terms, 0.))[-1] AS agg\nFROM (\n  SELECT grouped[sn] AS g, gi, arraySort((x, r) -> r, groupArray(v), groupArray(sn)) AS vs\n  FROM (\nSELECT sn, gi,\n  avg_dur * 1.1 AS threshold,\n  if(d_start_raw >= threshold, avg_dur / 2., d_start_raw) AS d_start_1,\n  if(result > 0. AND y_f >= 0., sampled * (y_f / result), d_start_1) AS d_zero,\n  if(d_zero < d_start_1, d_zero, d_start_1) AS d_start,\n  if(d_end_raw >= threshold, avg_dur / 2., d_end_raw) AS d_end,\n  ((sampled + d_start + d_end) / sampled) / (toFloat64(300000) / 1000.) AS factor,\n  result * factor AS v\nFROM (\n  SELECT sn, gi, i_f, t_f, y_f, i_l, t_l, y_l,\n    if(y_f < 0., (y_l - y_f) + 0., y_l - y_f) AS base,\n    if(empty(rs), base, arrayCumSum(arrayPushFront(arrayMap(x -> x.2, arrayFilter(x -> x.1 > i_f AND x.1 <= i_l, rs)), base))[-1]) AS result,\n  i_l - i_f + 1 AS n,\n  toFloat64(t_f - (grid_start + gi * grid_step - 300000)) / 1000. AS d_start_raw,\n  toFloat64((grid_start + gi * grid_step) - t_l) / 1000. AS d_end_raw,\n  toFloat64(t_l - t_f) / 1000. AS sampled,\n  sampled / toFloat64(n - 1) AS avg_dur\n  FROM (\n    SELECT sn, rs, toUInt32(st.3) AS gi,\n      st.1.1 AS i_f, st.1.2 AS t_f, st.1.3 AS y_f, st.2.1 AS i_l, st.2.2 AS t_l, st.2.3 AS y_l\n    FROM (\n      SELECT transform(fingerprint, series_ids, arrayEnumerate(series_ids), toUInt32(0)) AS sn,\n      arrayZip(arrayEnumerate(cv), e.2, cv) AS lt, lt AS ft,\n      arrayFilter(x -> x.1 > 0, arrayMap((y, yp, j) -> if(j > 1 AND y < yp, (toUInt32(j), yp), (toUInt32(0), 0.)),\n                                          cv, arrayPushFront(arrayPopBack(cv), 0.), arrayEnumerate(cv))) AS rs,\n      arrayJoin(arrayFilter(x -> x.1.1 > 0 AND x.2.1 > x.1.1, arrayZip(\n        arrayConcat(arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), ft, arrayPushFront(arrayPopBack(e.6), toUInt32(0)), e.6)),\n                    arrayWithConstant(grid_n - e.6[-1], (toUInt32(0), toInt64(0), 0.))),\n        arrayConcat(arrayWithConstant(e.5[1], (toUInt32(0), toInt64(0), 0.)),\n                    arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), lt, e.5, arrayPushBack(arrayPopFront(e.5), toUInt32(grid_n))))),\n        range(grid_n)))) AS st\n      FROM (\n      SELECT fingerprint, e,\n      arrayFirstIndex(y -> NOT isNaN(y), e.3) AS s,\n      arrayCumSum(arrayMap((y, x, i) -> if(i < s, 0., if(i = s, y, x)), e.3, e.4, arrayEnumerate(e.3))) AS c,\n      arrayMap((y, x) -> if(isNaN(y), y, x), e.3, c) AS cv\n      FROM (\nSELECT fingerprint, arraySort(groupArrayIf((t_end, t_last, last, inc,\n    toUInt32(if(t_end <= grid_start, 0, least(intDiv(t_end - grid_start + grid_step - 1, grid_step), grid_n))),\n    toUInt32(if(t_end <= grid_start - 300000, 0, least(intDiv(t_end - (grid_start - 300000) + grid_step - 1, grid_step), grid_n)))), t_last > 0)) AS e\nFROM metric_samples_60s\nWHERE kind = 0 AND org_id = 't2' AND t_end > 1793299800000 AND t_end <= 1793386800000 AND fingerprint IN (SELECT fp FROM ids_lhs) AND hist_n = 0\nGROUP BY fingerprint\nHAVING notEmpty(e)\n      )\n      )\n    )\n  )\n)\n  )\n  GROUP BY g, gi\n)\n)\nGROUP BY g\nUNION ALL\nSELECT toUInt32(0) AS sn, CAST([(grid_n + 1, ifNull((SELECT count() FROM metric_hist_samples WHERE org_id = 't2' AND (fingerprint IN (SELECT fp FROM ids_lhs) AND unix_milli > 1793299800000 AND unix_milli <= 1793386800000)), 0)), (grid_n + 2, hist_n)], 'Array(Tuple(UInt32, Float64))') AS points\nWHERE hist_n > 0",
        ),
    ];

    /// The tenant `name`, built as a request's header builds it.
    fn tenant_named(name: &'static str) -> Tenant {
        Tenant::from_header(Some(&http::HeaderValue::from_static(name)), false).expect("tenant")
    }

    /// P4r's fixed inputs: three members in three groups over a 10-point
    /// range grid, tenant `''`.
    fn p4r_render(op: GroupedOp, form: RunForm, grid: Grid, lo: i64, hi: i64) -> String {
        let fps: Vec<FpLiteral> = [11u128, 205, 9_000_000]
            .map(|v| Fingerprint::from_raw(v).sql_literal())
            .to_vec();
        grouped_fetch(
            &Tenant::from_header(None, false).expect("the empty tenant"),
            "metric_samples",
            "metric_hist_samples",
            &fps,
            &[0, 1, 2],
            grid,
            lo,
            hi,
            op,
            &ScalarSteps::NONE,
            RunShape::of(grid, lo, hi, form),
        )
    }

    const P4R_OPS: [GroupedOp; 4] = [
        GroupedOp::Max,
        GroupedOp::Min,
        GroupedOp::Count,
        GroupedOp::Group,
    ];

    fn p4r_range() -> (Grid, i64, i64) {
        (
            Grid {
                start_ms: 1_765_000_000_000,
                step_ms: 15_000,
                points: 10,
                lookback_ms: 300_000,
                later_ms: Some(0),
            },
            1_765_000_000_000 - 300_000,
            1_765_000_000_000 + 9 * 15_000,
        )
    }

    /// The per-series statements of [`P4R_OPS`], one block an op, each
    /// headed `-- <op>`: what `p4r_per_series.txt` holds.
    fn p4r_per_series_text() -> String {
        let (grid, lo, hi) = p4r_range();
        P4R_OPS
            .iter()
            .map(|op| {
                format!(
                    "-- {op:?}\n{}\n",
                    p4r_render(*op, RunForm::PerSeries, grid, lo, hi)
                )
            })
            .collect()
    }

    /// **T-P4r-2**: a range statement of one member a group is written in
    /// the per-series form, each op's text the committed one, with no
    /// reading copied onto the chart points.
    #[test]
    fn t_p4r_2_the_per_series_text_is_the_committed_one() {
        let got = p4r_per_series_text();
        if let Ok(path) = std::env::var("P4R_WRITE") {
            std::fs::write(path, &got).expect("write the per-series texts");
        }
        let want = include_str!("../../../tests/golden/promql_compiler/p4r_per_series.txt");
        assert_eq!(got, want, "T-P4r-2: the per-series texts");
        let (grid, lo, hi) = p4r_range();
        for op in P4R_OPS {
            let per_series = p4r_render(op, RunForm::PerSeries, grid, lo, hi);
            assert!(
                !per_series.contains("arrayJoin(range("),
                "{op:?}: {per_series}"
            );
            let per_point = p4r_render(op, RunForm::PerPoint, grid, lo, hi);
            assert!(
                per_point.contains("arrayJoin(range("),
                "{op:?}: {per_point}"
            );
        }
    }

    /// The run statements of `ops`, each a fold, for both tenants, headed `--
    /// <op> <form> '<tenant>'`: listed raw at an instant, one row a point
    /// and one series a group, by the member statement, and at a level in
    /// both forms: what `p5a_folds.txt` (T-P5a-7) and `p6a_folds.txt`
    /// (T-P6a-3) hold.
    fn folds_text(ops: &[RangeAggOp]) -> String {
        let (range, lo, hi) = p4r_range();
        let instant = Grid { points: 1, ..range };
        let fps: Vec<FpLiteral> = [11u128, 205, 9_000_000]
            .map(|value| Fingerprint::from_raw(value).sql_literal())
            .to_vec();
        let by_i = Grouping {
            without: false,
            labels: vec!["i".to_string()],
        };
        // What sends each form: two of the series in one group, or none.
        let groups = |form: RunForm| match form {
            RunForm::PerPoint => [0, 1, 0],
            RunForm::PerSeries => [0, 1, 2],
        };
        let mut out = String::new();
        let mut block = |head: String, sql: String| out.push_str(&format!("-- {head}\n{sql}\n"));
        for (org, tenant) in [
            (
                "",
                Tenant::from_header(None, false).expect("the empty tenant"),
            ),
            ("t2", tenant_named("t2")),
        ] {
            for &fold in ops {
                let op = GroupedOp::Fold(fold);
                for (name, grid, until, form) in [
                    ("instant", instant, range.start_ms, RunForm::PerPoint),
                    ("range", range, hi, RunForm::PerPoint),
                    ("range, one a group", range, hi, RunForm::PerSeries),
                ] {
                    let sql = grouped_fetch(
                        &tenant,
                        "metric_samples",
                        "metric_hist_samples",
                        &fps,
                        &groups(form),
                        grid,
                        lo,
                        until,
                        op,
                        &ScalarSteps::NONE,
                        RunShape::of(grid, lo, until, form),
                    );
                    block(format!("{fold:?} {name} '{org}'"), sql);
                }
                let sql = grouped_fetch_by_mem(
                    &tenant,
                    "metric_samples",
                    "metric_hist_samples",
                    "SELECT 2",
                    "SELECT 1",
                    Some(&by_i),
                    false,
                    range,
                    lo,
                    hi,
                    op,
                    &ScalarSteps::NONE,
                    Some(100),
                    is_instant(range, lo, hi),
                );
                block(format!("{fold:?} by member '{org}'"), sql);
                for form in [RunForm::PerPoint, RunForm::PerSeries] {
                    let sql = level_runs_fetch(
                        &tenant,
                        "metric_samples_60s",
                        "metric_hist_samples",
                        "shardNum()",
                        2,
                        "HIST_PARTS",
                        &fps,
                        &groups(form),
                        range,
                        (lo, hi),
                        op,
                        &ScalarSteps::NONE,
                        form,
                    );
                    block(format!("{fold:?} level {form:?} '{org}'"), sql);
                }
            }
        }
        out
    }

    fn step(op: JoinOp, number: f64, number_on_left: bool, bool_modifier: bool) -> ScalarStep {
        ScalarStep {
            op,
            number,
            number_on_left,
            bool_modifier,
            // The answer's, not the statement's.
            drops_name: false,
        }
    }

    /// **T-P5c-2**: the text of the numbers inside an aggregate: the value
    /// after each step in turn, and the test a filter keeps it by.
    #[test]
    fn t_p5c_2_the_numbers_are_written_in_the_order_they_are_applied() {
        use JoinOp::{Div, Eq, Gt, Lt, Mul, Ne, Sub};
        for (steps, value, kept) in [
            (vec![], "v", None),
            (vec![step(Mul, 8., false, false)], "(v * 8.0)", None),
            (vec![step(Mul, -1., false, false)], "(v * (-1.0))", None),
            (vec![step(Mul, -0., false, false)], "(v * (-0.0))", None),
            (vec![step(Div, 8., true, false)], "(8.0 / v)", None),
            (
                vec![step(Div, 1024., false, false); 2],
                "((v / 1024.0) / 1024.0)",
                None,
            ),
            (vec![step(Gt, 0.01, false, false)], "v", Some("(v > 0.01)")),
            (vec![step(Lt, 0.01, true, false)], "v", Some("(0.01 < v)")),
            (
                vec![step(Gt, 0.01, false, true)],
                "toFloat64(v > 0.01)",
                None,
            ),
            (
                vec![
                    step(Ne, f64::NAN, false, false),
                    step(Sub, 1e16, true, false),
                    step(Eq, f64::NEG_INFINITY, false, false),
                    step(Mul, 5e-324, false, false),
                ],
                "((1e16 - v) * 5e-324)",
                Some("bitAnd((v != NaN), (1e16 - v) = (-inf))"),
            ),
        ] {
            let got = stepped(&ScalarSteps::of(steps), "v");
            assert_eq!((&*got.value, got.kept.as_deref()), (value, kept));
        }
    }

    /// One block a statement form for an aggregate with numbers inside, for
    /// both tenants: what `p5c_numbers.txt` holds (T-P5c-3).
    fn p5c_numbers_text() -> String {
        let (range, lo, hi) = p4r_range();
        let instant = Grid { points: 1, ..range };
        let fps: Vec<FpLiteral> = [11u128, 205, 9_000_000]
            .map(|value| Fingerprint::from_raw(value).sql_literal())
            .to_vec();
        let by_i = Grouping {
            without: false,
            labels: vec!["i".to_string()],
        };
        let groups = |form: RunForm| match form {
            RunForm::PerPoint => [0, 1, 0],
            RunForm::PerSeries => [0, 1, 2],
        };
        // A filter, then a multiplication: both columns change.
        let steps = ScalarSteps::of(vec![
            step(JoinOp::Gt, 0.01, false, false),
            step(JoinOp::Mul, 8., false, false),
        ]);
        let mut out = String::new();
        let mut block = |head: String, sql: String| out.push_str(&format!("-- {head}\n{sql}\n"));
        for (org, tenant) in [
            (
                "",
                Tenant::from_header(None, false).expect("the empty tenant"),
            ),
            ("t2", tenant_named("t2")),
        ] {
            for fold in [RangeAggOp::Sum, RangeAggOp::Count] {
                let op = GroupedOp::Fold(fold);
                for (name, grid, until, form) in [
                    ("instant", instant, range.start_ms, RunForm::PerPoint),
                    ("range", range, hi, RunForm::PerPoint),
                    ("range, one a group", range, hi, RunForm::PerSeries),
                ] {
                    let sql = grouped_fetch(
                        &tenant,
                        "metric_samples",
                        "metric_hist_samples",
                        &fps,
                        &groups(form),
                        grid,
                        lo,
                        until,
                        op,
                        &steps,
                        RunShape::of(grid, lo, until, form),
                    );
                    block(format!("{fold:?} {name} '{org}'"), sql);
                }
                let sql = grouped_fetch_by_mem(
                    &tenant,
                    "metric_samples",
                    "metric_hist_samples",
                    "SELECT 2",
                    "SELECT 1",
                    Some(&by_i),
                    false,
                    range,
                    lo,
                    hi,
                    op,
                    &steps,
                    Some(100),
                    is_instant(range, lo, hi),
                );
                block(format!("{fold:?} by member '{org}'"), sql);
                for form in [RunForm::PerPoint, RunForm::PerSeries] {
                    let sql = level_runs_fetch(
                        &tenant,
                        "metric_samples_60s",
                        "metric_hist_samples",
                        "shardNum()",
                        2,
                        "HIST_PARTS",
                        &fps,
                        &groups(form),
                        range,
                        (lo, hi),
                        op,
                        &steps,
                        form,
                    );
                    block(format!("{fold:?} level {form:?} '{org}'"), sql);
                }
            }
            for (name, level) in [
                ("rate raw", None),
                ("rate level", Some(fold_level(range, false))),
                (
                    "rate level, its built point read",
                    Some(fold_level(range, true)),
                ),
            ] {
                let ops = (RangeAggOp::Sum, PushedRangeFn::Rate);
                block(
                    format!("{name} '{org}'"),
                    fold_sql(&tenant, range, level, ops, &steps),
                );
            }
        }
        out
    }

    /// **T-P5c-3**: the statements of an aggregate with numbers inside are the
    /// committed ones, in every form, for both tenants.
    #[test]
    fn t_p5c_3_the_statements_with_numbers_are_the_committed_ones() {
        let got = p5c_numbers_text();
        if let Ok(path) = std::env::var("P5C_WRITE") {
            std::fs::write(path, &got).expect("write the statements");
        }
        let want = include_str!("../../../tests/golden/promql_compiler/p5c_numbers.txt");
        assert_eq!(got, want, "T-P5c-3: the statements' texts");
        assert_eq!(got.matches("\n-- ").count() + 1, 30);
    }

    /// **T-P5a-7**: the run statements of `sum` and `avg` are the committed
    /// ones; each folds the members' values in member order, by the same
    /// stage a pushed `sum(rate(…))` runs, and carries its flags; one series
    /// a group has nothing to fold.
    #[test]
    fn t_p5a_7_the_folds_statements_are_the_committed_ones() {
        let got = folds_text(&[RangeAggOp::Sum, RangeAggOp::Avg]);
        if let Ok(path) = std::env::var("P5A_WRITE") {
            std::fs::write(path, &got).expect("write the folds' texts");
        }
        let want = include_str!("../../../tests/golden/promql_compiler/p5a_folds.txt");
        assert_eq!(got, want, "T-P5a-7: the folds' texts");
        let blocks: Vec<&str> = got.split("\n-- ").collect();
        assert_eq!(blocks.len(), 24);
        for block in blocks {
            let head = block.lines().next().unwrap_or("");
            let op = match head.contains("Sum") {
                true => RangeAggOp::Sum,
                false => RangeAggOp::Avg,
            };
            let folds = !head.contains("one a group") && !head.contains("PerSeries");
            assert_eq!(block.contains(&range_agg_expression(op)), folds, "{head}");
            assert_eq!(
                block.contains(&values_in_order("v", "rank").to_string()),
                folds,
                "{head}"
            );
            assert!(block.contains("AS flags"), "{head}");
        }
    }

    /// **T-P6a-3**: the run statements of `stddev`, `stdvar` and `quantile`
    /// are the committed ones: `sum`'s, but for the fold's text and, with one
    /// series a group, the reading's own value.
    #[test]
    fn t_p6a_3_the_folds_statements_are_sums_but_for_the_value() {
        let ops = [
            RangeAggOp::Stddev,
            RangeAggOp::Stdvar,
            RangeAggOp::Quantile(crate::metrics::grouped::Phi::of(0.9).expect("a quantile")),
        ];
        let got = folds_text(&ops);
        if let Ok(path) = std::env::var("P6A_WRITE") {
            std::fs::write(path, &got).expect("write the folds' texts");
        }
        let want = include_str!("../../../tests/golden/promql_compiler/p6a_folds.txt");
        assert_eq!(got, want, "T-P6a-3: the folds' texts");
        for op in ops {
            let as_op = folds_text(&[RangeAggOp::Sum])
                .replace(
                    &range_agg_expression(RangeAggOp::Sum),
                    &range_agg_expression(op),
                )
                .replace(one_member_value(RangeAggOp::Sum), one_member_value(op))
                .replace("-- Sum", &format!("-- {op:?}"));
            assert_eq!(folds_text(&[op]), as_op, "{op:?}");
        }
        // Six forms, two of them with one series a group.
        for (value, blocks) in [
            ("sqrt(m.3 / m.1) AS agg", 8),
            ("  m.3 / m.1 AS agg", 8),
            ("0.9 * (toFloat64(length(vs)) - 1.) AS place", 8),
            ("if(is_hist, 0., sqrt(0. + v * (v - v)))", 4),
            ("if(is_hist, 0., 0. + v * (v - v))", 4),
            ("if(is_hist, 0., v * 1. + v * 0.)", 4),
        ] {
            assert_eq!(got.matches(value).count(), blocks, "{value}");
        }
    }

    /// **T-P6a-6**: with numbers inside the aggregate, the run statement of
    /// each of the nine writes the changed reading, then its own value over
    /// it: the group's fold, or, for one series a group, what the fold of
    /// one value is. The three are `sum`'s but for that.
    #[test]
    fn t_p6a_6_a_number_inside_changes_the_reading_alone() {
        let (range, lo, hi) = p4r_range();
        let steps = ScalarSteps::of(vec![
            step(JoinOp::Gt, 0.01, false, false),
            step(JoinOp::Mul, 8., false, false),
        ]);
        let fps: Vec<FpLiteral> = [11u128, 205, 9_000_000]
            .map(|value| Fingerprint::from_raw(value).sql_literal())
            .to_vec();
        let phi = crate::metrics::grouped::Phi::of(0.9).expect("a quantile");
        for tenant in [
            Tenant::from_header(None, false).expect("the empty tenant"),
            tenant_named("t2"),
        ] {
            let statement = |op: RangeAggOp, gids: [u32; 3], form: RunForm| {
                grouped_fetch(
                    &tenant,
                    "metric_samples",
                    "metric_hist_samples",
                    &fps,
                    &gids,
                    range,
                    lo,
                    hi,
                    GroupedOp::Fold(op),
                    &steps,
                    RunShape::of(range, lo, hi, form),
                )
            };
            let (whole, single) = ([0, 1, 0], [0, 1, 2]);
            let of_sum = (
                statement(RangeAggOp::Sum, whole, RunForm::PerPoint),
                statement(RangeAggOp::Sum, single, RunForm::PerSeries),
            );
            let sum_of_one = "if(is_hist, 0., v + 0.)";
            assert_eq!(of_sum.1.matches(sum_of_one).count(), 1, "{}", of_sum.1);
            for (op, of_one) in [
                (RangeAggOp::Sum, sum_of_one),
                (RangeAggOp::Avg, sum_of_one),
                (RangeAggOp::Min, "if(is_hist, 0., v)"),
                (RangeAggOp::Max, "if(is_hist, 0., v)"),
                (RangeAggOp::Count, "1."),
                (RangeAggOp::Group, "1."),
                (
                    RangeAggOp::Stddev,
                    "if(is_hist, 0., sqrt(0. + v * (v - v)))",
                ),
                (RangeAggOp::Stdvar, "if(is_hist, 0., 0. + v * (v - v))"),
                (
                    RangeAggOp::Quantile(phi),
                    "if(is_hist, 0., v * 1. + v * 0.)",
                ),
            ] {
                let point = statement(op, whole, RunForm::PerPoint);
                let series = statement(op, single, RunForm::PerSeries);
                for text in [&point, &series] {
                    assert!(text.contains("(v * 8.0) AS v"), "{op:?}: {text}");
                    assert!(text.contains("(v > 0.01)"), "{op:?}: {text}");
                }
                let folded = of_sum.0.replace(
                    &range_agg_expression(RangeAggOp::Sum),
                    &range_agg_expression(op),
                );
                assert_eq!(point, folded, "{op:?}");
                assert_eq!(series, of_sum.1.replace(sum_of_one, of_one), "{op:?}");
            }
        }
    }

    /// **T-P5a-8**: one place chooses how a point's value is written, a fold
    /// or an aggregate function: [`PointRows`]. The raw and the level route
    /// each hand it their coverage and their own projection, and neither
    /// asks which kind of op it has.
    #[test]
    fn t_p5a_8_one_place_chooses_how_a_point_is_written() {
        use crate::metrics::exec::verdict_tests::homes;
        let text = include_str!("grouped.rs");
        let text = &text[..text.find("\nmod tests {").expect("the tests")];
        let mut failures = Vec::new();
        for (call, want) in [
            // The choice, and the column a fold's coverage carries.
            (".fold()", &["fmt", "rank_columns"][..]),
            ("write_folded_points(", &["fmt"]),
            // What each route gives.
            ("= PointRows {", &["run_body", "level_runs_fetch"]),
            ("point_agg(", &["run_body", "level_runs_fetch"]),
            // No other function tells the folded ops apart but for a
            // reading's own value and the flags.
            ("GroupedOp::Fold", &["of", "per_series_runs", "point_agg"]),
        ] {
            let got = homes(text, call);
            if got != want {
                failures.push(format!("`{call}`: {got:?}, want {want:?}"));
            }
        }
        assert!(failures.is_empty(), "T-P5a-8:\n{}", failures.join("\n"));
    }

    /// **T-P4r-3**: an instant grid keeps its one body whatever the form.
    #[test]
    fn t_p4r_3_an_instant_keeps_its_body() {
        let grid = Grid {
            start_ms: 1_765_000_000_000,
            step_ms: 15_000,
            points: 1,
            lookback_ms: 300_000,
            later_ms: Some(0),
        };
        let (lo, hi) = (grid.start_ms - grid.lookback_ms, grid.start_ms);
        for op in P4R_OPS {
            assert_eq!(
                p4r_render(op, RunForm::PerSeries, grid, lo, hi),
                p4r_render(op, RunForm::PerPoint, grid, lo, hi),
                "{op:?}"
            );
        }
    }

    /// The name-less statements of [`P4R_OPS`], each under no grouping,
    /// `by (i)` and `by (__name__, i)` (the name in the key), on an instant
    /// grid and on P4r's range grid, one block each, headed `-- <op>
    /// <grouping> <grid>`, once with the cap 100 and once with no cap
    /// (P4a2's lookup, headed `… nocap`): what `p4r_by_mem.txt` holds
    /// (T-P4a-5, T-P4a2-4).
    fn p4r_by_mem_text() -> String {
        let (range, lo, hi) = p4r_range();
        let instant = Grid {
            start_ms: range.start_ms,
            step_ms: 1,
            points: 1,
            lookback_ms: range.lookback_ms,
            later_ms: Some(0),
        };
        let grids = [
            (
                "instant",
                instant,
                range.start_ms - range.lookback_ms,
                range.start_ms,
            ),
            ("range", range, lo, hi),
        ];
        let by = |labels: &[&str]| Grouping {
            without: false,
            labels: labels.iter().map(|l| l.to_string()).collect(),
        };
        let by_i = by(&["i"]);
        let by_name = by(&["__name__", "i"]);
        let groupings: [(&str, Option<&Grouping>, bool); 3] = [
            ("none", None, false),
            ("by(i)", Some(&by_i), false),
            ("by(__name__,i)", Some(&by_name), true),
        ];
        let mut out = String::new();
        for op in P4R_OPS {
            for (gname, grouping, name_in_key) in groupings {
                for ((grid_name, grid, lo, hi), (cap, cap_name)) in grids
                    .into_iter()
                    .flat_map(|g| [(g, (Some(100), "")), (g, (None, " nocap"))])
                {
                    let sql = grouped_fetch_by_mem(
                        &Tenant::from_header(None, false).expect("the empty tenant"),
                        "metric_samples",
                        "metric_hist_samples",
                        "SELECT 2",
                        "SELECT 1",
                        grouping,
                        name_in_key,
                        grid,
                        lo,
                        hi,
                        op,
                        &ScalarSteps::NONE,
                        cap,
                        is_instant(grid, lo, hi),
                    );
                    out.push_str(&format!("-- {op:?} {gname} {grid_name}{cap_name}\n{sql}\n"));
                }
            }
        }
        out
    }

    /// **T-P4a-5** (was T-P4r-6): every name-less statement text equals
    /// the committed `p4r_by_mem.txt`, and none carries a threshold term.
    #[test]
    fn t_p4a_5_the_name_less_statements_have_no_threshold() {
        let got = p4r_by_mem_text();
        if let Ok(path) = std::env::var("P4R_BY_MEM_WRITE") {
            std::fs::write(path, &got).expect("write the name-less texts");
        }
        let want = include_str!("../../../tests/golden/promql_compiler/p4r_by_mem.txt");
        assert_eq!(got, want, "T-P4a-5: the name-less texts");
        let blocks: Vec<&str> = got.split("\n-- ").collect();
        assert_eq!(blocks.len(), 48);
        let one = "(series_n > 0 AND series_n = groups_n)";
        for block in blocks {
            for gone in ["series_n < 2 * groups_n", "'raw'", "gi = grid_n"] {
                assert!(!block.contains(gone), "{gone}: {block}");
            }
            let head = block.lines().next().unwrap_or("");
            let range = head.contains(" range");
            // P4a2: the gate on a range grid only; the cap where given.
            let set = match (range, head.ends_with(" nocap")) {
                (false, false) => Some("series_n <= 100".to_string()),
                (false, true) => None,
                (true, false) => Some(format!("NOT {one} AND series_n <= 100")),
                (true, true) => Some(format!("NOT {one}")),
            };
            let in_set =
                |g: &str| format!("fingerprint IN (if({g}, fps, CAST([], 'Array(UInt128)')))");
            match &set {
                Some(g) => assert_eq!(block.matches(&in_set(g)).count(), 2, "the guard: {block}"),
                None => {
                    assert_eq!(
                        block.matches("fingerprint IN (fps)").count(),
                        2,
                        "no guard: {block}"
                    );
                    assert!(!block.contains("LIMIT"), "no cap: {block}");
                }
            }
            assert_eq!(
                block
                    .matches("toJSONString(arrayMap(x -> toString(x), fps))")
                    .count(),
                usize::from(range),
                "the IDs element: {block}"
            );
            // The two sample reads' gates and the IDs element.
            assert_eq!(
                block.matches(one).count(),
                3 * usize::from(range),
                "the rule: {block}"
            );
        }
    }

    /// **U1 (issue #904 part 6): a run statement reads its members from
    /// statement R.** Rendered for two tenants and two windows: the
    /// statement of plan section 2.1 as addendum 1 amends it (the runs
    /// route alone), its run body today's `grouped_fetch` body with the cap
    /// guard, each tenant and window only its own.
    #[test]
    fn a_run_statement_reads_its_members_from_statement_r() {
        use super::super::routed::HIST_TUPLE_L;
        let windows = [
            Grid {
                start_ms: 7_000_000_001,
                step_ms: 60_000,
                points: 3,
                lookback_ms: 300_000,
                later_ms: Some(0),
            },
            Grid {
                start_ms: 9_100_000_007,
                step_ms: 1_000,
                points: 2,
                lookback_ms: 60_000,
                later_ms: Some(0),
            },
        ];
        let bounds = |of_grid: &Grid| {
            (
                of_grid.start_ms - of_grid.lookback_ms,
                of_grid.start_ms + (i64::from(of_grid.points) - 1) * of_grid.step_ms,
            )
        };
        let by = |labels: &[&str]| Grouping {
            without: false,
            labels: labels.iter().map(|l| l.to_string()).collect(),
        };
        // P4a2: on a range grid the run-form gate, then the cap.
        let guard = "NOT (series_n > 0 AND series_n = groups_n) AND series_n <= 100";
        for (name, other) in [("tnt-q", "tnt-r"), ("tnt-r", "tnt-q")] {
            let tenant = tenant_named(name);
            let own = format!("org_id = '{name}'");
            let theirs = format!("org_id = '{other}'");
            for (window_index, grid) in windows.iter().enumerate() {
                let (lo, hi) = bounds(grid);
                let (other_lo, other_hi) = bounds(&windows[1 - window_index]);
                let render = |grouping: Option<&Grouping>, name_in_key: bool, op: GroupedOp| {
                    grouped_fetch_by_mem(
                        &tenant,
                        "metric_samples",
                        "metric_hist_samples",
                        "SELECT 2",
                        "SELECT 1",
                        grouping,
                        name_in_key,
                        *grid,
                        lo,
                        hi,
                        op,
                        &ScalarSteps::NONE,
                        Some(100),
                        is_instant(*grid, lo, hi),
                    )
                };
                // Today's run body, with the cap guard on both reads.
                let today = grouped_fetch(
                    &tenant,
                    "metric_samples",
                    "metric_hist_samples",
                    &[],
                    &[],
                    *grid,
                    lo,
                    hi,
                    GroupedOp::Count,
                    &ScalarSteps::NONE,
                    RunShape::of(*grid, lo, hi, RunForm::PerPoint),
                );
                // Addendum 4: the cap guard inside the set; issue #989 step
                // P4a: nothing else differs from `grouped_fetch`'s body.
                let today = &today[today.find("SELECT gid, min(gi)").expect("the run body")
                    ..today.rfind("\nORDER BY gid, gi_start").expect("its order")];
                let body = today.replace(
                    "AND fingerprint IN (fps)",
                    &format!("AND fingerprint IN (if({guard}, fps, CAST([], 'Array(UInt128)')))"),
                );
                let Grid {
                    start_ms,
                    step_ms,
                    points,
                    lookback_ms,
                    ..
                } = *grid;
                let gkey =
                    "arrayFilter(kv -> kv.1 IN ('k1'), JSONExtractKeysAndValues(l, 'String'))";
                let want = format!(
                    "WITH {start_ms} AS grid_start, {step_ms} AS grid_step, {points} AS grid_n, {lookback_ms} AS lookback,
  (SELECT tuple(groupArray(fingerprint), groupArray(gkey)) FROM (
    SELECT fingerprint, metric_name AS name, labels AS l, {gkey} AS gkey
    FROM (
SELECT 1
    )
  )) AS mem,
  mem.1 AS fps,
  arrayDistinct(mem.2) AS keys,
  arrayMap(x -> toUInt32(x - 1), arrayEnumerateDense(mem.2)) AS gids,
  length(fps) AS series_n,
  length(keys) AS groups_n
SELECT toUInt8(5) AS arm, toUInt128(gid) AS fingerprint, toInt64(gi_start) * 4294967296 + toInt64(gi_end) AS t, toFloat64(agg) AS v,
  [CAST((0, 0., 0, 0, 0., [], [], [], [], [], [], [], toUInt8(0), ''), '{HIST_TUPLE_L}')] AS h
FROM (
{body}
)
UNION ALL
(SELECT toUInt8(6), toUInt128(0), toInt64(series_n), toFloat64(groups_n), arrayConcat([CAST((0, 0., 0, 0, 0., [], [], [], [], [], [], [], 0, toJSONString(keys)), '{HIST_TUPLE_L}')], if((series_n > 0 AND series_n = groups_n), [CAST((0, 0., 0, 0, 0., [], [], [], [], [], [], [], 0, toJSONString(arrayMap(x -> toString(x), fps))), '{HIST_TUPLE_L}')], CAST([], 'Array({HIST_TUPLE_L})'))))"
                );
                let k1 = by(&["k1"]);
                let counted = render(Some(&k1), false, GroupedOp::Count);
                assert_eq!(
                    counted, want,
                    "{name}, window {window_index}: plan section 2.1"
                );

                let maxed = render(Some(&k1), false, GroupedOp::Max);
                assert!(
                    maxed.contains(
                        "argMaxIf(v, transform(fingerprint, fps, arrayEnumerate(fps), toUInt32(0)), NOT is_hist)"
                    ),
                    "{maxed}"
                );
                let named = render(Some(&by(&["__name__", "k1"])), true, GroupedOp::Count);
                assert!(
                    named.contains("arrayConcat([('__name__', name)],"),
                    "{named}"
                );
                let ungrouped = render(None, false, GroupedOp::Count);
                assert!(
                    ungrouped.contains(
                        "SELECT DISTINCT fingerprint FROM (\nSELECT 2\n    )\n    LIMIT 101"
                    ) && ungrouped.contains("(SELECT tuple(groupArray(fingerprint)) FROM (")
                        && ungrouped.contains("ids.1 AS fps")
                        && !ungrouped.contains("(SELECT groupArray(fingerprint) FROM (")
                        && !ungrouped.contains("SELECT 1")
                        && !ungrouped.contains("JSONExtractKeysAndValues"),
                    "{ungrouped}"
                );
                for (what, sql) in [
                    ("count by (k1)", &counted),
                    ("max by (k1)", &maxed),
                    ("count by (__name__, k1)", &named),
                    ("count", &ungrouped),
                ] {
                    assert_eq!(
                        sql.matches(own.as_str()).count(),
                        2,
                        "{name} {what}:\n{sql}"
                    );
                    assert_eq!(sql.matches(theirs.as_str()).count(), 0, "{name} {what}");
                    assert_eq!(sql.matches("org_id = ''").count(), 0, "{name} {what}");
                    assert_eq!(sql.matches(&lo.to_string()).count(), 2, "{name} {what}: lo");
                    assert_eq!(sql.matches(&hi.to_string()).count(), 3, "{name} {what}: hi");
                    assert_eq!(sql.matches(&other_lo.to_string()).count(), 0, "{what}");
                    assert_eq!(sql.matches(&other_hi.to_string()).count(), 0, "{what}");
                    // The two sample reads of the run body, and nothing else.
                    assert_eq!(sql.matches(guard).count(), 2, "{what}: the cap guard");
                    assert_eq!(
                        sql.matches(&format!(
                            "fingerprint IN (if({guard}, fps, CAST([], 'Array(UInt128)')))"
                        ))
                        .count(),
                        2,
                        "{what}: the guard inside the set"
                    );
                    // T-P4a-5: no threshold term.
                    for gone in [
                        "series_n < 2 * groups_n",
                        "'raw'",
                        "gi = grid_n",
                        "IN (fps) AND series_n",
                        "series_n >= 2 * groups_n",
                        "toUInt8(3)",
                        "toUInt8(1), hs.",
                        "toUInt8(2)",
                        "arrayZip(fps, mem.3)",
                    ] {
                        assert!(!sql.contains(gone), "{what}: {gone}");
                    }
                    assert!(
                        sql.ends_with(
                            "toJSONString(arrayMap(x -> toString(x), fps))), '{HIST_TUPLE_L}')], CAST([], 'Array({HIST_TUPLE_L})'))))"
                                .replace("{HIST_TUPLE_L}", HIST_TUPLE_L)
                                .as_str()
                        ),
                        "{what}: the sentinel"
                    );
                }
            }
        }
    }

    /// **Addendum 2, F3 (issue #904 part 6): an instant run reads each
    /// series' last sample**: on a one-point grid whose window is exactly the
    /// lookback, both run builders read one `argMax` per series in place of
    /// the coverage stage; any other grid keeps it.
    #[test]
    fn an_instant_run_reads_each_series_last_sample() {
        let tenant = tenant_named("tnt-q");
        let grid_of = |points: u32| Grid {
            start_ms: 7_000_000_001,
            step_ms: 60_000,
            points,
            lookback_ms: 300_000,
            later_ms: Some(0),
        };
        let end = |grid: Grid| grid.start_ms + (i64::from(grid.points) - 1) * grid.step_ms;
        let renders = |grid: Grid, lo: i64, hi: i64| {
            let by = Grouping {
                without: false,
                labels: vec!["k1".to_string()],
            };
            [
                grouped_fetch_by_mem(
                    &tenant,
                    "metric_samples",
                    "metric_hist_samples",
                    "SELECT 2",
                    "SELECT 1",
                    Some(&by),
                    false,
                    grid,
                    lo,
                    hi,
                    GroupedOp::Max,
                    &ScalarSteps::NONE,
                    Some(100),
                    is_instant(grid, lo, hi),
                ),
                grouped_fetch(
                    &tenant,
                    "metric_samples",
                    "metric_hist_samples",
                    &[],
                    &[],
                    grid,
                    lo,
                    hi,
                    GroupedOp::Count,
                    &ScalarSteps::NONE,
                    RunShape::of(grid, lo, hi, RunForm::PerPoint),
                ),
            ]
        };
        let last = "argMax((v, is_hist, stale), bitShiftLeft(toUInt128(ts), 65)";
        let instant = grid_of(1);
        let lookback = instant.start_ms - instant.lookback_ms;
        for sql in renders(instant, lookback, end(instant)) {
            assert!(
                sql.contains(last)
                    && sql.contains("WHERE NOT last.3")
                    && !sql.contains("leadInFrame(ts"),
                "{sql}"
            );
            // Addendum 4: the samples arm reads in the table's order.
            assert!(
                sql.contains("ORDER BY fingerprint, ts\n            UNION ALL"),
                "{sql}"
            );
        }
        let range = grid_of(61);
        for sql in renders(range, range.start_ms - range.lookback_ms, end(range))
            .into_iter()
            .chain(renders(instant, lookback - 1, end(instant)))
            // Addendum 4: an upper bound short of the grid's end.
            .chain(renders(instant, lookback, instant.start_ms - 1))
        {
            assert!(
                sql.contains("leadInFrame(ts") && !sql.contains("argMax((v, is_hist, stale)"),
                "{sql}"
            );
        }
    }

    // Issue #983 tests U1–U5: the level statement names its IDs once.
}
