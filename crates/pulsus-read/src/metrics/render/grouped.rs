//! What the pushed statements are written from (issues #549, #579 and #989),
//! pure, `data -> String`, no `ChClient` and no I/O: the levels' reads, a
//! range function's value at each step, the numbers applied inside an
//! aggregate, and the expression of each aggregation over the members
//! gathered in order.
//!
//! # Why the reference's extremum rule is written out
//!
//! ClickHouse's own `max` over `[NaN, 1, 3]` answers `nan` while
//! `[1, NaN, 3]` answers `3`, because a NaN accumulator is never replaced.
//! The reference replaces its accumulator when the comparison says to **or
//! the accumulator is NaN**: the extremum of the members that are numbers, or
//! NaN when there are none. **The NaN a group answers is the payload its
//! members carried**: the last member's in fold order, under both `min` and
//! `max`, for the rule selects the last member, not the extremum.

use std::borrow::Cow;

use pulsus_model::Tenant;

use pulsus_promql::{Grouping, KeptLabels};

use crate::logql::escape::ch_string;

use super::super::grouped::{
    Grid, GridCall, JoinOp, LeafValue, Parameter, Pick, PickBy, PushedRangeFn, RangeAggOp,
    ScalarSteps, ValueFn, ValueStep, WindowEnd,
};
use super::names::{Col, Set, TableName, member};
use super::stages::Facts;
use super::tenancy::{TenantLit, level_markers, level_rows, shared_run_rows, sql_text, table_read};

/// The bits of the reference's stale marker, as ClickHouse's
/// `reinterpretAsUInt64` gives them.
pub(super) const STALE_NAN_DECIMAL: u64 = pulsus_model::STALE_NAN_BITS;

/// The members' values at one point in member order, the input of
/// [`range_agg_expression`], for every statement that folds: a
/// floating-point sum or mean depends on the order it is taken in, so the
/// order is part of the answer. `value`
/// is a member's, over the rows' columns, and `rank` its place.
pub(super) fn values_in_order(value: &str, rank: &str) -> impl std::fmt::Display {
    std::fmt::from_fn(move |formatter| {
        write!(
            formatter,
            "arraySort((x, r) -> r, groupArray({value}), groupArray({rank}))"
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
            Cow::Owned(format!("if({}, v, {value})", Facts::BUILT)),
            format!("{} OR ", Facts::BUILT),
        )
    } else {
        (value, String::new())
    };
    let kept = kept.map_or_else(String::new, |kept| format!("\n  WHERE {spared}{kept}"));
    (value, kept)
}

/// The most text of what is applied to an aggregate's values. A clamp writes
/// the value under it twice, `sgn` three times, and a comparison the value it
/// passes on twice, so each doubles what is inside. `stage` asks before
/// anything is sent, and reads an aggregate past it in.
pub(in crate::metrics) const MOST_TEXT: usize = 8 * 1024;

/// Whether `steps` over a leaf's value are held to [`MOST_TEXT`].
pub(in crate::metrics) fn leaf_fits(steps: &ScalarSteps) -> bool {
    stepped_to(steps, "v", MOST_TEXT).size() <= MOST_TEXT
}

/// Step P5c: a value after an aggregate's numbers, and the test a filter
/// among them keeps it by.
pub(super) struct Stepped<'v> {
    pub value: Cow<'v, str>,
    pub kept: Option<String>,
}

impl Stepped<'_> {
    pub(super) fn size(&self) -> usize {
        self.value.len() + self.kept.as_ref().map_or(0, String::len)
    }
}

/// Step P5c: the one writer of the numbers inside an aggregate, over the SQL
/// text `value`. Each step is written over the last one's result, in the
/// order they are applied: `x / 1024 / 1024` divides twice, for one division
/// by the product can differ in the last bit.
pub(super) fn stepped<'v>(steps: &ScalarSteps, value: impl Into<Cow<'v, str>>) -> Stepped<'v> {
    stepped_to(steps, value, usize::MAX)
}

/// [`stepped`], given up once its text is past `most`: for asking whether it
/// is, never for a statement.
pub(super) fn stepped_to<'v>(
    steps: &ScalarSteps,
    value: impl Into<Cow<'v, str>>,
    most: usize,
) -> Stepped<'v> {
    let mut value = value.into();
    let mut kept: Option<String> = None;
    for step in steps.iter() {
        if value.len() + kept.as_ref().map_or(0, String::len) > most {
            break;
        }
        let step = match step {
            ValueStep::Number(step) => step,
            ValueStep::Function(func) => {
                value = Cow::Owned(function_value(*func, &value));
                continue;
            }
        };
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

/// A function of one value, as the evaluator works it out, to the bit.
/// Not `greatest`, `least` and `sign`: they take NaN for the least value, and
/// for a positive one. `<=` makes `-0.` the zero `clamp_min(v, 0)` gives.
fn function_value(func: ValueFn, value: &str) -> String {
    match func {
        ValueFn::Abs => format!("abs({value})"),
        ValueFn::Ceil => format!("ceil({value})"),
        ValueFn::Floor => format!("floor({value})"),
        ValueFn::Sqrt => format!("sqrt({value})"),
        ValueFn::Sgn => format!("multiIf({value} < 0., -1., {value} > 0., 1., {value})"),
        ValueFn::Deg => format!("({value} * 180. / {:?})", std::f64::consts::PI),
        ValueFn::Rad => format!("({value} * {:?} / 180.)", std::f64::consts::PI),
        ValueFn::Round(nearest) => {
            let inverse = 1. / nearest;
            let inverse = number_text(inverse);
            format!("(floor({value} * {inverse} + 0.5) / {inverse})")
        }
        ValueFn::AtLeast(least) => {
            let least = number_text(least);
            format!("if({value} <= {least}, {least}, {value})")
        }
        ValueFn::AtMost(most) => {
            let most = number_text(most);
            format!("if({value} > {most}, {most}, {value})")
        }
    }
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
pub const RAW_POINTS: &str = "arrayDistinct(arraySort(arrayZip(groupArray(unix_milli), arrayMap(v -> reinterpretAsUInt64(v), groupArray(value))))) AS raw";

/// Issue #989 step P7a: `func`'s [`RangeWindows`]: the one place a raw
/// statement asks which kind of function it computes. `gather` writes the
/// read of a series' samples around what is made of them; `number`, `range`
/// and `scale` are [`series_windows`]' and [`value_parts`]'s.
pub(super) fn range_windows(
    func: PushedRangeFn,
    gather: impl Fn(&str) -> String,
    number: &str,
    range: &str,
    scale: Option<f64>,
) -> RangeWindows {
    let [of_step, value] = value_parts(func, range, scale).map(|lines| {
        let lines: Vec<String> = lines.iter().map(|line| format!("        {line}")).collect();
        lines.join(",\n")
    });
    match func {
        PushedRangeFn::Rate | PushedRangeFn::Increase | PushedRangeFn::Irate => {
            let windows = series_windows(&gather(RAW_POINTS), number, range, func);
            let step = "toUInt32(st.4) AS gi,
  st.1.2 AS i_f, st.1.1 AS t_f, st.1.3 AS y_f, st.2.2 AS i_l, st.2.1 AS t_l, st.2.3 AS y_l, st.3 AS result";
            // A name written over a name repeats its text wherever ClickHouse
            // goes through the statement, so what the last lines use often is
            // a column of its own stage.
            let (stage, columns) = match of_step.is_empty() {
                true => (windows, format!("{step},\n{value}")),
                false => (
                    format!("SELECT sn, {step},\n{of_step}\nFROM (\n{windows}\n)"),
                    format!("gi,\n{value}"),
                ),
            };
            RangeWindows {
                stage,
                columns,
                keep: matches!(func, PushedRangeFn::Irate)
                    .then(|| format!("t_p > grid_start + gi * grid_step - {range} AND t_l != t_p")),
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
            "arrayMap((x, j, p) -> (x.1, toUInt32(j), reinterpretAsFloat64(x.2), p.1, reinterpretAsFloat64(p.2)), \
             raw, arrayEnumerate(raw), arrayPushFront(arrayPopBack(raw), (toInt64(0), toUInt64(0))))",
            ", toUInt32(0), 0., toInt64(0), 0.)",
        )
    } else {
        (
            "arrayMap((x, j) -> (x.1, toUInt32(j), reinterpretAsFloat64(x.2)), raw, arrayEnumerate(raw))",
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
            SELECT fingerprint,
              {pts} AS pts,
              arrayMap(x -> toUInt32(if(x.1 <= grid_start, 0, least(intDiv(x.1 - grid_start + grid_step - 1, grid_step), grid_n))), raw) AS c,
              arrayMap(x -> toUInt32(if(x.1 <= grid_start - {range}, 0, least(intDiv(x.1 - (grid_start - {range}) + grid_step - 1, grid_step), grid_n))), raw) AS d
            FROM (
{gather}
            )
          )
        )"
    )
}

/// Issues #579, #967: the arithmetic over a step's first and last point and its
/// result, ending in `v`, unindented, cut after `avg_dur`: the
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

/// The aggregation of a statement: the projection over `vs` — the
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
        RangeAggOp::Count | RangeAggOp::Group => {
            format!("  {} AS agg", number_of_members(op, "length(vs)"))
        }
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
        // The reference's replacement rule: replace when the comparison
        // says to or the accumulator is NaN, so the answer is the first
        // member holding the extremum of the non-NaN members, or the last
        // member when every member is NaN.
        RangeAggOp::Min | RangeAggOp::Max => {
            let extremum = Extremum::of(op).in_array;
            let agg = number_before_nan(op, Members::Listed);
            format!(
                "  arrayFilter(x -> NOT isNaN(x), vs) AS nn,\n\
                 \x20 {extremum}(nn) AS extremum,\n\
                 \x20 {agg} AS agg"
            )
        }
    }
}

/// What `count`, or `group`, answers where a group has `members` of them; a
/// group is here only with a member at the step.
pub(super) fn number_of_members(op: RangeAggOp, members: &str) -> String {
    match op {
        RangeAggOp::Group => "toFloat64(1)".to_string(),
        _ => format!("toFloat64({members})"),
    }
}

/// The function that `min`, or `max`, takes the extremum by.
struct Extremum {
    in_array: &'static str,
    of_rows: &'static str,
}

impl Extremum {
    fn of(op: RangeAggOp) -> Self {
        let (in_array, of_rows) = match op {
            RangeAggOp::Min => ("arrayMin", "minIf"),
            _ => ("arrayMax", "maxIf"),
        };
        Extremum { in_array, of_rows }
    }
}

/// How `min` and `max` meet the members of a group.
#[derive(Clone, Copy)]
pub(super) enum Members {
    /// In an array in their order, `vs`; its numbers are `nn`, their extremum
    /// `extremum`.
    Listed,
    /// One a row, `v`, in the order of `ord`.
    Rows,
}

/// What `min` and `max` answer: the evaluator replaces what it holds where
/// the comparison says to or where it holds a NaN, so the extremum of the
/// numbers, or, with none of them, the last member.
pub(super) fn number_before_nan(op: RangeAggOp, members: Members) -> String {
    match members {
        Members::Listed => "if(empty(nn), vs[-1], arrayFirst(x -> x = extremum, nn))".to_string(),
        Members::Rows => format!(
            "if(countIf(NOT isNaN(v)) = 0, argMax(v, ord), {}(v, NOT isNaN(v)))",
            Extremum::of(op).of_rows
        ),
    }
}

/// Issue #989 step P6b: the members kept at a step, `kept`, over `vs`, the
/// members' values, and `ns`, their numbers in the same order: `(number,
/// value)`, in the order the evaluator chooses them: by value, NaN last and
/// equal values by number, or by number alone. By value, the last one kept is
/// found among the values alone, and only the members that reach it are put
/// in that order: 25,010 series sorted whole take ClickHouse twice the CPU.
pub fn pick_expression(pick: Pick) -> String {
    let keep = pick.keep;
    // What a rising order puts first.
    let rising = |value: &str| match pick.by {
        PickBy::Largest => Some(format!("-{value}")),
        PickBy::Smallest => Some(value.to_string()),
        PickBy::First => None,
    };
    let (Some(of_value), Some(of_member)) = (rising("x"), rising("x.2")) else {
        return format!(
            "  arraySlice(arrayPartialSort(x -> x.1, {keep}, arrayZip(ns, vs)), 1, {keep}) AS kept"
        );
    };
    let reaches = format!("isNaN(last) OR {of_value} <= last");
    format!(
        "  arrayPartialSort({keep}, arrayMap(x -> {of_value}, vs))[least({keep}, length(vs))] AS last,
  arraySlice(arraySort(x -> (isNaN(x.2), if(isNaN(x.2), 0., {of_member}), x.1),
    arrayZip(arrayFilter((n, x) -> {reaches}, ns, vs), arrayFilter(x -> {reaches}, vs))), 1, {keep}) AS kept"
    )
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
    /// Issue #836: how the level's built point is read: with the leaf's rows
    /// where its windows move with the steps ([`SideSql::tells_built`]), and
    /// ahead of them where it has one window ([`level_start`]).
    pub built: BuiltCut<'a>,
    /// P3-cut: the end of the window the run rows are read over, the
    /// fetch window's, as the routed read's.
    pub markers_hi: i64,
    /// Issue #989 step P7a: what the selector reads of the level.
    pub use_: pulsus_promql::RollupUse,
}

/// P3-cut: [`super::super::rollup::built_point`]'s rule over one scan's run
/// rows: each `shard`'s newest `time`, the least over `shards` shards, `lo`
/// when a shard has none. The only built-point text. Its aggregate takes the
/// run rows alone (`-If`), those `run` tells, so the data rows feed it
/// nothing (over every row, `maxMap` cost a level node about 5 % of its
/// query CPU on dev), and a data group's value is `lo`, which the scan's
/// `max(b0) OVER ()` never prefers to the run rows' point.
pub fn built_point_sql(shard: &str, time: &str, run: &str, shards: u32, lo: i64) -> String {
    format!(
        "if(length(maxMapIf([{shard}], [{time}], {run}).1) < {shards}, toInt64({lo}), arrayMin(maxMapIf([{shard}], [{time}], {run}).2))"
    )
}

/// Issue #989 step P8d: [`WindowEnd`] in a statement, over a level whose
/// built point is the expression `built`.
fn window_end(end: WindowEnd, built: &str) -> String {
    let (earlier, _) = WindowEnd::EARLIER;
    sql_text(format_args!(
        "{earlier}(toInt64({}), {built})",
        end.asked_ms
    ))
}

/// Issue #989 step P8d: a leaf's `grid_start` where that is no number: over a
/// level and for one window, the end of that window. Every function's window
/// is written from `grid_start`, so each ends where the level does.
pub(super) fn level_start(side: &SideSql<'_>) -> Option<String> {
    let level = side.level.filter(|_| side.grid.one_window)?;
    let (lo, _) = level.served;
    let BuiltCut { shard, shards } = level.built;
    let built = sql_text(format_args!(
        "ifNull((SELECT {point} FROM (
  SELECT fingerprint, t_end, toUInt32({shard}) AS shard
  {run_rows}
)), toInt64({lo}))",
        point = built_point_sql("shard", "t_end", "fingerprint = 0", shards, lo),
        run_rows = shared_run_rows(level.table, lo, level.markers_hi),
    ));
    let asked = WindowEnd {
        asked_ms: side.grid.start_ms,
    };
    Some(window_end(asked, &built))
}

/// P3-cut: `[first, second][(condition) + 1]`: `second` on the carrier row
/// (`condition`), `first` on every other. Both are computed on every row, as the `avg` readout's pick.
pub(super) fn pick<'a>(
    first: impl std::fmt::Display + 'a,
    second: impl std::fmt::Display + 'a,
    condition: &'a str,
) -> impl std::fmt::Display + 'a {
    std::fmt::from_fn(move |f| write!(f, "[{first}, {second}][({condition}) + 1]"))
}

/// Issue #836: what a level's built point is read by: the expression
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
    /// What it gives of each series at a step.
    pub value: LeafValue,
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

impl SideSql<'_> {
    /// Whether its rows carry the point its level is built to
    /// ([`Grid::tells_built`]).
    pub(super) fn tells_built(&self) -> bool {
        self.grid.tells_built(self.level.is_some())
    }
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
fn level_scan(side: &SideSql<'_>, level: &LevelRead<'_>, rows: LevelSeries) -> String {
    let LevelSeries { columns, of_series } = rows;
    let (lo, hi) = level.served;
    let lit = TenantLit::of(side.tenant);
    let reads = table_read(level.table, None, &lit);
    let filter = member(Col::Fp, Set::Table(side.table));
    // Issue #836: the scan also returns the level's run rows overlapping the
    // fetch window, so the replica answering a shard's rows answers its
    // built point: each shard's newest run-row end, the minimum over the
    // shards, `lo` when a shard has none; every row carries it. P3-cut: the
    // run rows' group (fingerprint 0) is kept, the carrier of the point.
    match side.tells_built() {
        true => {
            let BuiltCut { shard, shards } = level.built;
            let point = built_point_sql("shard", "t_end", "fingerprint = 0", shards, lo);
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
        false => sql_text(format_args!(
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
fn counter_steps(
    side: &SideSql<'_>,
    func: PushedRangeFn,
    level: &LevelRead<'_>,
    ahead_ms: i64,
    number: &str,
) -> String {
    let range = side.range_ms.to_string();
    let res = level.res_ms;
    let scan = level_scan(side, level, counter_rows(&range));
    let carry = side.tells_built();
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
    let [first, second] = value_parts(func, &range, side.scale);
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
                "if(fingerprint = 0, [((toUInt32(0), toInt64(0), 0.), (toUInt32(0), toInt64(0), 0.), {})], {zip})",
                Facts::FROM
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
/// are cut at it. The run rows' group gives one row at [`Facts::FROM`], never a
/// step, whose value is the point ([`with_built`]).
fn level_cut(carry: bool) -> (&'static str, impl std::fmt::Display) {
    let cut = std::fmt::from_fn(move |formatter| match carry {
        true => write!(
            formatter,
            "\n  WHERE {} OR grid_start + gi * grid_step <= built",
            Facts::BUILT
        ),
        false => Ok(()),
    });
    (if carry { " built," } else { "" }, cut)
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
        lines.push(format!("{} AS v", pick(value, point, Facts::BUILT)));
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
    let scan = level_scan(side, level, rows);
    let carry = side.tells_built();
    let (body, cut) = level_cut(carry);
    let value = value_parts(PushedRangeFn::Grid(call), "", side.scale).concat();
    let value = with_built(value, carry.then_some(ahead_ms)).join(",\n  ");
    let steps = std::fmt::from_fn(|formatter| match carry {
        true => write!(
            formatter,
            "if(fingerprint = 0, [(toUInt32({}), CAST(0, 'Nullable(Float64)'))], e)",
            Facts::FROM
        ),
        false => formatter.write_str("e"),
    });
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
    func: PushedRangeFn,
    level: &LevelRead<'_>,
    ahead_ms: i64,
    number: &str,
) -> String {
    match (func, super::super::rollup::LevelSample::of(level.use_)) {
        (PushedRangeFn::Grid(call), Some(sample)) => {
            sample_steps(side, level, ahead_ms, number, call, sample)
        }
        _ => counter_steps(side, func, level, ahead_ms, number),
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

/// Issue #989 step P8b: the fold's readout named `agg0`, and `told`, which
/// chooses between it and what a row of no group holds.
pub(super) fn agg_with_fact(op: RangeAggOp, told: impl std::fmt::Display) -> String {
    let agg = range_agg_expression(op);
    let agg0 = agg.strip_suffix(" AS agg").expect("the readout names agg");
    format!("{agg0} AS agg0,\n  {told} AS agg")
}

#[cfg(test)]
mod tests {
    use super::super::super::grouped::{BuiltLeaves, Combined, OnHistogram, OverGroup, ScalarStep};
    use super::super::super::series::tests::metrics_product;
    use super::super::stages::{FoldSql, LeavesSql, PairSql, fold_statement};
    use super::*;
    use pulsus_promql::BinOp;

    /// The single-tenant deployment's tenant: no `X-Scope-OrgID`.
    fn no_tenant() -> Tenant {
        Tenant::from_header(None, false).expect("no header is the empty tenant")
    }

    fn grid() -> Grid {
        Grid {
            start_ms: 1_782_907_200_000,
            step_ms: 15_000,
            points: 241,
            later_ms: Some(0),
            one_window: false,
        }
    }

    /// **T-P8d-4** (issue #989 step P8d): the statement and the reader end a
    /// level's one window alike, by the one rule: 11:57 built, asked for at
    /// 12:00, at 11:57 and at 11:00.
    #[test]
    fn t_p8d_4_the_statement_and_the_reader_end_a_window_alike() {
        const BUILT_MS: i64 = 43_020_000;
        for (asked_ms, text, end_ms) in [
            (43_200_000, "least(toInt64(43200000), B)", BUILT_MS),
            (BUILT_MS, "least(toInt64(43020000), B)", BUILT_MS),
            (39_600_000, "least(toInt64(39600000), B)", 39_600_000),
        ] {
            let end = WindowEnd { asked_ms };
            assert_eq!(window_end(end, "B"), text);
            assert_eq!(end.at(BUILT_MS), end_ms);
        }
    }

    // ------------------------- issue #989 step P8a, an aggregate's stages

    const FOLDS: &str = include_str!("../../../tests/golden/promql_compiler/p8a_folds.txt");
    const PAIRS: &str = include_str!("../../../tests/golden/promql_compiler/p8b_pairs.txt");
    const PLAIN_PAIRS: &str = include_str!("../../../tests/golden/promql_compiler/p8b2_pairs.txt");

    /// The design's example grid: 52 steps of 60 s from 03:48 UTC.
    fn plan_grid() -> Grid {
        Grid {
            start_ms: 1_791_431_280_000,
            step_ms: 60_000,
            points: 52,
            later_ms: Some(0),
            one_window: false,
        }
    }

    /// The last of [`plan_grid`]'s steps, asked for alone.
    fn one_window_grid() -> Grid {
        Grid {
            one_window: true,
            ..plan_grid().point(51)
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

    /// `op` over a leaf of `m`, on `grid`: `value` over five minutes, read raw
    /// or at `level`.
    fn fold_sql(
        tenant: &Tenant,
        grid: Grid,
        level: Option<LevelRead<'_>>,
        (op, value): (RangeAggOp, LeafValue),
        steps: &ScalarSteps,
    ) -> String {
        let window = range_window(grid, 300_000);
        let side = SideSql {
            tenant,
            samples_table: "metric_samples",
            table: TableName::Lhs,
            value,
            range_ms: 300_000,
            scale: None,
            grid,
            window,
            level,
        };
        fold_statement(&FoldSql {
            leaves: LeavesSql {
                grid,
                side,
                built: BuiltLeaves::of_sides(grid, &[Some(side)]),
                hist_samples_table: "metric_hist_samples",
                others: vec![],
            },
            pair: None,
            op: OverGroup::Fold(op),
            steps,
            hist_parts: level.map(|_| "P"),
            on_histogram: OnHistogram::of(value, OverGroup::Fold(op), steps, 0),
            sent: true,
        })
    }

    /// The level read of [`fold_sql`]'s leaf.
    fn fold_level(grid: Grid) -> LevelRead<'static> {
        let window = range_window(grid, 300_000);
        LevelRead {
            use_: pulsus_promql::RollupUse::Counter,
            table: "metric_samples_60s",
            res_ms: 60_000,
            served: window,
            built: BuiltCut {
                shard: "_shard_num",
                shards: 2,
            },
            markers_hi: window.1,
        }
    }

    fn raw_fold(op: RangeAggOp, func: PushedRangeFn) -> String {
        fold_sql(
            &no_tenant(),
            plan_grid(),
            None,
            (op, LeafValue::Window(func)),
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
    /// and `sum` over `rate` at a level, for one window and for many.
    const FOLD_SECTIONS: [&str; 10] = [
        "sum rate raw",
        "sum irate raw",
        "sum increase raw",
        "avg rate raw",
        "count rate raw",
        "min rate raw",
        "max rate raw",
        "group rate raw",
        "sum rate level, one window",
        "sum rate level",
    ];

    fn render_section(key: &str) -> String {
        let mut parts = key.splitn(3, ' ');
        let op = op_of(parts.next().expect("op"));
        let func = func_of(parts.next().expect("func"));
        let read = parts.next().expect("what is read");
        let grid = match read {
            "level, one window" => one_window_grid(),
            _ => plan_grid(),
        };
        fold_sql(
            &no_tenant(),
            grid,
            (read != "raw").then(|| fold_level(grid)),
            (op, LeafValue::Window(func)),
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
    /// raw beside a level or not (`mixed`). Step P8b2: a plain metric in
    /// place of `rate` on both sides (`plain`) or one (`plain_left`,
    /// `plain_right`), the right one pinned by `@` (`pinned`), and numbers
    /// (`numbers`, and on the right a comparison, `filter`).
    fn pair_sql(tenant: &Tenant, key: &str) -> String {
        over_sql(tenant, OverGroup::Fold(RangeAggOp::Sum), key)
    }

    /// `op` over the pair, or, `alone`, over its left side.
    fn over_sql<'a>(tenant: &'a Tenant, op: OverGroup, key: &str) -> String {
        let has = |word: &str| key.split(' ').any(|part| part == word);
        let grid = plan_grid();
        let level = || has("level").then(|| fold_level(grid));
        let side = |table, range_ms| SideSql {
            tenant,
            samples_table: "metric_samples",
            table,
            value: LeafValue::Window(PushedRangeFn::Rate),
            range_ms,
            scale: None,
            grid,
            window: range_window(grid, range_ms),
            level: level(),
        };
        let plain = |side: SideSql<'a>, word: &str| match has("plain") || has(word) {
            true => SideSql {
                value: LeafValue::LastReading,
                range_ms: 300_000,
                window: range_window(grid, 300_000),
                ..side
            },
            false => side,
        };
        let second = SideSql {
            level: if has("mixed") { None } else { level() },
            ..side(TableName::Rhs, 600_000)
        };
        let mut second = plain(second, "plain_right");
        if has("pinned") {
            second.grid = Grid {
                points: 1,
                later_ms: None,
                one_window: true,
                ..grid
            };
        }
        let numbered = |op, number, on_left| match has("numbers") {
            true => ScalarSteps::of(vec![ValueStep::Number(step(op, number, on_left, false))]),
            false => ScalarSteps::NONE,
        };
        let left = numbered(JoinOp::Mul, 100., true);
        let right = match has("filter") {
            true => numbered(JoinOp::Gt, 0., false),
            false => numbered(JoinOp::Div, 8., false),
        };
        let result = numbered(JoinOp::Gt, 90., false);
        let first = plain(side(TableName::Lhs, 300_000), "plain_left");
        let alone = has("alone");
        let second = (has("two") && !alone).then_some(second);
        let pair = PairSql {
            inputs: vec![&left, &right],
            result: Combined::for_test(
                if has("above") {
                    JoinOp::Gt
                } else {
                    JoinOp::Div
                },
                false,
                result,
            ),
            one_is_left: match (has("group_left"), has("group_right")) {
                (true, _) => Some(false),
                (_, true) => Some(true),
                _ => None,
            },
            checked: has("checked"),
            adds: has("added"),
            apart: op.pick().filter(|_| has("added")).map(|_| 65),
            leads_apart: None,
        };
        fold_statement(&FoldSql {
            leaves: LeavesSql {
                grid,
                side: first,
                built: BuiltLeaves::of_sides(grid, &[Some(first), second]),
                hist_samples_table: "metric_hist_samples",
                others: second.into_iter().collect(),
            },
            pair: (!alone).then_some(pair),
            op,
            steps: &ScalarSteps::NONE,
            hist_parts: has("level").then_some("P"),
            on_histogram: OnHistogram::ReadIn,
            sent: true,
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
            got.push_str(&format!(
                "-- golden[{key}]\n{}\n",
                pair_sql(&no_tenant(), key)
            ));
        }
        if let Ok(path) = std::env::var("P8B_WRITE") {
            std::fs::write(path, &got).expect("write the statements");
        }
        assert_eq!(got, PAIRS);
    }

    /// What step P8b2 adds to them: a plain metric on both sides and on one,
    /// one read and two, raw, at a level and one of each, a side pinned, and
    /// numbers.
    const PLAIN_PAIR_SECTIONS: [&str; 17] = [
        "one raw plain",
        "one raw plain above",
        "one raw plain checked",
        "one raw plain group_left checked added",
        "two raw plain",
        "two raw plain pinned",
        "two raw plain_left",
        "two raw plain_right",
        "one level plain",
        "two level plain_left",
        "two level plain_right",
        "two level mixed plain",
        "two level mixed plain_right",
        "two level mixed plain_left",
        "one raw plain numbers",
        "one raw plain numbers filter",
        "one raw group_left checked added numbers filter",
    ];

    /// **T-P8b2-2** (issue #989 step P8b2): the statement of a pair with a
    /// plain metric, or with numbers, is the recorded one, byte for byte, and
    /// another tenant's differs in the tenant alone. A side pinned by `@` has
    /// its histogram told past the node's own steps.
    #[test]
    fn t_p8b2_2_every_pair_with_a_plain_side_renders_its_golden() {
        let mut got = String::new();
        for key in PLAIN_PAIR_SECTIONS {
            let text = pair_sql(&no_tenant(), key);
            let other = pair_sql(&tenant_named("t2"), key);
            assert!(text.contains("org_id = ''"), "{key}");
            // A level's run rows are every tenant's.
            let shared = "kind = 1 AND org_id = ''";
            let same = text
                .replace(shared, "RUNS")
                .replace("org_id = ''", "org_id = 't2'")
                .replace("RUNS", shared);
            assert_eq!(other, same, "{key}");
            got.push_str(&format!("-- golden[{key}]\n{text}\n"));
        }
        let pinned = pair_sql(&no_tenant(), "two raw plain pinned");
        let moved = format!("if(sn = 0, [toUInt32(gi + {})], ", plan_grid().points - 1);
        assert_eq!(pinned.matches(&moved).count(), 1, "{pinned}");
        if let Ok(path) = std::env::var("P8B2_WRITE") {
            std::fs::write(path, &got).expect("write the statements");
        }
        assert_eq!(got, PLAIN_PAIRS);
    }

    /// **T-P6b-4** (issue #989 step P6b): the statement of each pick, over a
    /// plain metric, a range function and a pair, raw and at a level, is the
    /// recorded one, byte for byte; what it reads and how it pairs is what a
    /// sum does over the same, and another tenant's differs in the tenant
    /// alone.
    #[test]
    fn t_p6b_4_every_pick_renders_its_golden() {
        let mut got = String::new();
        let sum = OverGroup::Fold(RangeAggOp::Sum);
        for (by, keys) in [
            (
                PickBy::Largest,
                &[
                    "one raw plain alone",
                    "one level plain alone",
                    "one raw alone",
                    "one level alone",
                    "one raw",
                    "one raw plain checked",
                    "one raw plain group_left checked added",
                    "two level group_right checked added",
                    "two level mixed plain_left",
                ][..],
            ),
            (PickBy::Smallest, &["one raw plain alone"][..]),
            (PickBy::First, &["one raw plain alone", "two raw"][..]),
        ] {
            let pick = OverGroup::Pick(Pick { by, keep: 5 });
            for key in keys {
                let text = over_sql(&no_tenant(), pick, key);
                let other = over_sql(&tenant_named("t2"), pick, key);
                // A level's run rows are every tenant's.
                let shared = "kind = 1 AND org_id = ''";
                let same = text
                    .replace(shared, "RUNS")
                    .replace("org_id = ''", "org_id = 't2'")
                    .replace("RUNS", shared);
                assert_eq!(other, same, "{by:?} {key}");
                // The reads, to the last condition.
                let reads = |text: &str| -> Vec<String> {
                    let lines = text.lines().map(str::trim);
                    lines
                        .filter(|line| {
                            line.starts_with("FROM metric_") || line.starts_with("WHERE org_id")
                        })
                        .map(str::to_string)
                        .collect()
                };
                assert_eq!(
                    reads(&text),
                    reads(&over_sql(&no_tenant(), sum, key)),
                    "{by:?} {key}"
                );
                got.push_str(&format!("-- golden[{by:?} {key}]\n{text}\n"));
            }
        }
        if let Ok(path) = std::env::var("P6B_WRITE") {
            std::fs::write(path, &got).expect("write the statements");
        }
        let want = include_str!("../../../tests/golden/promql_compiler/p6b_picks.txt");
        assert_eq!(got, want);
    }

    /// The statement of `query`'s aggregate over [`plan_grid`], `a` to `c` of 95
    /// series in all, raw or `at_a_level`; what reads alike is read once.
    fn query_sql(tenant: &Tenant, query: &str, at_a_level: bool) -> String {
        use crate::metrics::{exec, shape, stage};
        let grid = plan_grid();
        let params = pulsus_promql::PlanParams {
            start_ms: grid.start_ms,
            end_ms: grid.start_ms + (i64::from(grid.points) - 1) * grid.step_ms,
            step_ms: grid.step_ms,
            lookback_ms: 300_000,
            experimental_functions: false,
        };
        let expr = pulsus_promql::parser::parse(query).expect("parse");
        let plan = pulsus_promql::plan(&expr, params).expect("plan");
        let verdicts = stage::node_verdicts(&plan, &params, true, &Default::default());
        let shapes = shape::Candidates::new(verdicts);
        let node = shapes.nodes().next().expect("a node");
        let shape = shape::FoldShape::of(&node.kind);
        let mut specs: Vec<exec::SideSpec> = Vec::new();
        for spec in shape.specs() {
            if !specs.contains(&spec) {
                specs.push(spec);
            }
        }
        let sides: Vec<SideSql<'_>> = specs
            .iter()
            .enumerate()
            .map(|(at, spec)| SideSql {
                tenant,
                samples_table: "metric_samples",
                table: TableName::of_side(at),
                value: spec.value,
                range_ms: spec.range_ms,
                scale: spec.scale,
                grid: spec.grid,
                window: range_window(spec.grid, spec.range_ms),
                level: at_a_level.then(|| fold_level(grid)),
            })
            .collect();
        let pair = match &node.kind {
            stage::Stage::Join(join) => Some(PairSql {
                inputs: join.inputs.iter().map(|input| &input.steps).collect(),
                result: &join.result,
                one_is_left: None,
                checked: false,
                adds: false,
                apart: None,
                leads_apart: (join.result.leads().count_ones() > 1).then_some(96),
            }),
            _ => None,
        };
        let leaves: Vec<Option<SideSql<'_>>> = sides.iter().copied().map(Some).collect();
        let (op, steps) = shape.fold().expect("an aggregate");
        fold_statement(&FoldSql {
            leaves: LeavesSql {
                grid,
                side: sides[0],
                built: BuiltLeaves::of_sides(grid, &leaves),
                hist_samples_table: "metric_hist_samples",
                others: sides[1..].to_vec(),
            },
            pair,
            op,
            steps,
            hist_parts: at_a_level.then_some("P"),
            on_histogram: shape.on_histogram(),
            sent: true,
        })
    }

    /// **T-P8c-3** (issue #1125): the whole statement of each function, of three
    /// inputs, of each set operator, of conditions and results inside results,
    /// over one read, two and three, raw and at a level, is the recorded one,
    /// byte for byte, and another tenant's differs in the tenant alone.
    #[test]
    fn t_p8c_3_every_longer_expression_renders_its_golden() {
        let mut got = String::new();
        for (query, at_a_level) in [
            ("sum(sgn(sqrt(floor(ceil(abs(rate(a[5m])))))))", false),
            ("sum(deg(rad(round(a, 0.5))))", false),
            ("max(clamp(clamp_min(clamp_max(a, 9), 1), 2, 8))", false),
            ("sum(a + b + c)", false),
            ("sum by (pod) (a or b)", false),
            (
                "sum by (pod) (rate(a[5m]) or rate(b[5m]) or rate(c[5m]))",
                false,
            ),
            ("sum(a and b)", false),
            ("sum(a unless b)", false),
            ("sum((a > 0) or b)", false),
            ("sum(abs((a + b) * 2) - c)", false),
            ("avg(a + rate(b[5m]) + c)", false),
            ("sum(a + rate(b[5m]) or max_over_time(c[10m]))", false),
            ("sum(rate(a[5m]) or rate(b[5m]) or rate(c[5m]))", true),
            ("sum(a or rate(b[5m]))", true),
        ] {
            let text = query_sql(&no_tenant(), query, at_a_level);
            let other = query_sql(&tenant_named("t2"), query, at_a_level);
            // A level's run rows are every tenant's.
            let shared = "kind = 1 AND org_id = ''";
            let same = text
                .replace(shared, "RUNS")
                .replace("org_id = ''", "org_id = 't2'")
                .replace("RUNS", shared);
            assert_eq!(other, same, "{query}");
            let at = if at_a_level { "level" } else { "raw" };
            got.push_str(&format!("-- golden[{at} {query}]\n{text}\n"));
        }
        if let Ok(path) = std::env::var("P8C_WRITE") {
            std::fs::write(path, &got).expect("write the statements");
        }
        let want = include_str!("../../../tests/golden/promql_compiler/several_inputs.txt");
        assert_eq!(got, want);
    }

    /// The window is `(grid start - range, grid end]` on both tables, and
    /// the stale literal is the model's stale marker.
    #[test]
    fn the_raw_fold_reads_its_window_and_drops_stale_markers() {
        let sql = raw_fold(RangeAggOp::Sum, PushedRangeFn::Rate);
        let window = super::super::sample::window_predicate(1_791_430_980_000, 1_791_434_340_000);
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

    /// T7: the three grouping forms of the labels a group keeps, as text.
    #[test]
    fn the_kept_labels_render_each_grouping_form() {
        assert_eq!(
            group_key_over(None, "JSONExtractKeysAndValues(l, 'String')"),
            "CAST([], 'Array(Tuple(String, String))')"
        );
        assert_eq!(
            group_key_over(
                grouping_of("by (a, b)").as_ref(),
                "JSONExtractKeysAndValues(l, 'String')"
            ),
            "arrayFilter(kv -> kv.1 IN ('a', 'b'), JSONExtractKeysAndValues(l, 'String'))"
        );
        assert_eq!(
            group_key_over(
                grouping_of("without (a)").as_ref(),
                "JSONExtractKeysAndValues(l, 'String')"
            ),
            "arrayFilter(kv -> kv.1 NOT IN ('a'), JSONExtractKeysAndValues(l, 'String'))"
        );
        // A label name reaches the statement through the string escaper.
        assert_eq!(
            group_key_over(
                grouping_of("by (it's)").as_ref(),
                "JSONExtractKeysAndValues(l, 'String')"
            ),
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
            built: BuiltCut {
                shard: "_shard_num",
                shards: 2,
            },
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
        let tenant = &*Box::leak(Box::new(no_tenant()));
        let side = |table, range_ms| SideSql {
            tenant,
            samples_table: "metric_samples",
            table,
            value: LeafValue::Window(PushedRangeFn::Rate),
            range_ms,
            scale: None,
            grid: grid(),
            window: (1, 2),
            level: None,
        };
        let fold = |second: Option<SideSql<'static>>| FoldSql {
            leaves: LeavesSql {
                grid: grid(),
                side: side(TableName::Lhs, 300_000),
                hist_samples_table: "metric_hist_samples",
                built: None,
                others: second.into_iter().collect(),
            },
            pair: Some(PairSql {
                inputs: vec![&ScalarSteps::NONE; 2],
                result: Combined::for_test(
                    JoinOp::of(BinOp::Add).expect("a pushed operator"),
                    false,
                    ScalarSteps::NONE,
                ),
                one_is_left: None,
                checked: false,
                adds: false,
                apart: None,
                leads_apart: None,
            }),
            op: OverGroup::Fold(RangeAggOp::Sum),
            steps: &ScalarSteps::NONE,
            hist_parts: None,
            on_histogram: OnHistogram::ReadIn,
            sent: true,
        };
        let one = "(fingerprint IN (SELECT fp FROM ids_lhs) AND unix_milli > 1782906900000 AND unix_milli <= 1782910800000)";
        eq(
            &mut failures,
            "one read's",
            fold(None).leaves.own_histograms(),
            one,
        );
        eq(
            &mut failures,
            "two reads'",
            fold(Some(side(TableName::Rhs, 600_000)))
                .leaves
                .own_histograms(),
            &format!(
                "{one} OR (fingerprint IN (SELECT fp FROM ids_rhs) AND unix_milli > 1782906600000 AND unix_milli <= 1782910800000)"
            ),
        );
        assert!(failures.is_empty(), "T6-3:\n{}", failures.join("\n"));
    }

    /// **T6-4** (issue #989 step 6.1), render/grouped.rs's sites S20–S26 for
    /// tenant `t2`: each text equals the base's, at its exact length.
    #[test]
    fn t6_4_grouped_sql_rs_sites_are_exact() {
        use crate::metrics::t6_4::{check, t2};
        let t2 = t2();
        let side = |table, level| SideSql {
            tenant: &t2,
            samples_table: "metric_samples",
            table,
            value: LeafValue::Window(PushedRangeFn::Rate),
            range_ms: 300_000,
            scale: None,
            grid: grid(),
            window: T11_WINDOW,
            level,
        };
        let one_window = SideSql {
            grid: Grid {
                one_window: true,
                ..grid()
            },
            ..side(TableName::Lhs, Some(t11_level()))
        };
        let fold = |level, pair: Option<PairSql<'_>>, hist_parts| {
            fold_statement(&FoldSql {
                leaves: LeavesSql {
                    grid: grid(),
                    side: side(TableName::Lhs, level),
                    hist_samples_table: "metric_hist_samples",
                    built: None,
                    others: pair
                        .iter()
                        .map(|_| side(TableName::Rhs, Some(t11_level())))
                        .collect(),
                },
                pair,
                op: OverGroup::Fold(RangeAggOp::Sum),
                steps: &ScalarSteps::NONE,
                hist_parts,
                on_histogram: OnHistogram::ReadIn,
                sent: true,
            })
        };
        check(
            &[
                ("S20", fold(None, None, None)),
                (
                    "S22",
                    level_scan(&one_window, &t11_level(), counter_rows("RANGE")),
                ),
                (
                    "S25",
                    fold(
                        None,
                        Some(PairSql {
                            inputs: vec![&ScalarSteps::NONE; 2],
                            result: Combined::for_test(
                                JoinOp::of(BinOp::Add).expect("a pushed operator"),
                                false,
                                ScalarSteps::NONE,
                            ),
                            one_is_left: None,
                            checked: false,
                            adds: false,
                            apart: None,
                            leads_apart: None,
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
    /// a pair's, raw beside a level (step P8b); both tell their built point.
    /// A raw rate's text in them is issue #1125's.
    const T6_4_GROUPED_SQL: &[(&str, &str)] = &[
        (
            "S22",
            "SELECT fingerprint, arraySort(groupArrayIf((t_end, t_last, last, inc,\n    toUInt32(if(t_end <= grid_start, 0, least(intDiv(t_end - grid_start + grid_step - 1, grid_step), grid_n))),\n    toUInt32(if(t_end <= grid_start - RANGE, 0, least(intDiv(t_end - (grid_start - RANGE) + grid_step - 1, grid_step), grid_n)))), t_last > 0)) AS e\nFROM metric_samples_60s\nWHERE kind = 0 AND org_id = 't2' AND t_end > 1793299800000 AND t_end <= 1793386800000 AND fingerprint IN (SELECT fp FROM ids_lhs) AND hist_n = 0\nGROUP BY fingerprint\nHAVING notEmpty(e)",
        ),
        (
            "S25",
            "WITH 1782907200000 AS grid_start, 15000 AS grid_step, 241 AS grid_n,\n  (SELECT arraySort(groupArray((rank, fp, matched, side, grouped))) FROM ids_lhs) AS series,\n  series.2 AS series_ids,\n  (SELECT arraySort(groupArray((rank, fp, matched, side, grouped))) FROM ids_rhs) AS second,\n  second.2 AS second_ids,\n  arrayConcat(series.3, second.3) AS matched,\n  arrayConcat(series.4, second.4) AS side,\n  arrayConcat(series.5, second.5) AS grouped,\n  ifNull((SELECT count() FROM metric_hist_samples WHERE org_id = 't2' AND ((fingerprint IN (SELECT fp FROM ids_lhs) AND unix_milli > 1782906900000 AND unix_milli <= 1782910800000) OR (fingerprint IN (SELECT fp FROM ids_rhs) AND unix_milli > 1793299800000 AND unix_milli <= 1793386800000))), 0) AS own_n,\n  ifNull((SELECT count() FROM metric_hist_samples WHERE org_id = 't2' AND (P)), 0) AS hist_n\nSELECT g AS sn, arraySort(groupArray((gi, agg))) AS points\nFROM (\nSELECT g, gi,\n  arrayCumSum(arrayPushFront(vs, 0.)) AS t,\n  arrayLastIndex(x -> isInfinite(x), t) AS inf_at,\n  arrayMap((p, x, s, j) -> if(j <= inf_at, 0., if(abs(p) >= abs(x), (p - s) + x, (x - s) + p)),\n           arrayPopBack(t), vs, arrayPopFront(t), arrayEnumerate(vs)) AS terms,\n  t[-1] + arrayCumSum(arrayPushFront(terms, 0.))[-1] AS agg\nFROM (\n  SELECT grouped[sn] AS g, gi, arraySort((x, r) -> r, groupArray(v), groupArray(sn)) AS vs\n  FROM (\nSELECT k AS sn, gi, mv + ov AS v\nFROM (\nSELECT matched[sn] AS k, gi, anyIf(v, bitTest(side[sn], 0)) AS mv, anyIf(v, bitTest(side[sn], 1)) AS ov, groupBitOr(side[sn]) AS sides\nFROM (\nSELECT sn, gi, v FROM (\nSELECT sn, gi,\n        avg_dur * 1.1 AS threshold,\n        if(d_start_raw >= threshold, avg_dur / 2., d_start_raw) AS d_start_1,\n        if(result > 0. AND y_f >= 0., sampled * (y_f / result), d_start_1) AS d_zero,\n        if(d_zero < d_start_1, d_zero, d_start_1) AS d_start,\n        if(d_end_raw >= threshold, avg_dur / 2., d_end_raw) AS d_end,\n        ((sampled + d_start + d_end) / sampled) / (toFloat64(300000) / 1000.) AS factor,\n        result * factor AS v\nFROM (\nSELECT sn, toUInt32(st.4) AS gi,\n  st.1.2 AS i_f, st.1.1 AS t_f, st.1.3 AS y_f, st.2.2 AS i_l, st.2.1 AS t_l, st.2.3 AS y_l, st.3 AS result,\n        i_l - i_f + 1 AS n,\n        toFloat64(t_f - (grid_start + gi * grid_step - 300000)) / 1000. AS d_start_raw,\n        toFloat64((grid_start + gi * grid_step) - t_l) / 1000. AS d_end_raw,\n        toFloat64(t_l - t_f) / 1000. AS sampled,\n        sampled / toFloat64(n - 1) AS avg_dur\nFROM (\n        SELECT transform(fingerprint, series_ids, arrayEnumerate(series_ids), toUInt32(0)) AS sn,\n          arrayJoin(arrayFilter(x -> x.1.2 > 0 AND x.2.2 > x.1.2, arrayZip(firsts, lasts,\n            if(length(ks) = grid_n, ks.2,\n               arrayMap(x -> arrayCumSum(x)[-1], arraySplit((x, k) -> k % 4294967296 = 0, arraySort((x, k) -> k, ks.2, ks.1), arraySort(ks.1)))),\n            range(grid_n)))) AS st\n        FROM (\n          SELECT fingerprint,\n            arrayConcat(arrayMap(g -> (grid_start + toInt64(g) * grid_step, toUInt32(0), 0.), range(c[1])),\n                        arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), pts, c, arrayPushBack(arrayPopFront(c), toUInt32(grid_n))))) AS lasts,\n            arrayConcat(arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), pts, arrayPushFront(arrayPopBack(d), toUInt32(0)), d)),\n                        arrayMap(g -> (grid_start + toInt64(g) * grid_step - 300000, toUInt32(0), 0.), range(d[-1], grid_n))) AS firsts,\n            arrayConcat(arrayMap((f, l, g) -> (g * 4294967296, if(f.3 < 0., (l.3 - f.3) + 0., l.3 - f.3)), firsts, lasts, range(grid_n)),\n                        arrayFlatten(arrayMap((x, p, a, z) -> arrayMap(g -> (g * 4294967296 + x.2, p.3), range(a, if(x.3 < p.3, z, a))),\n                                              pts, arrayPushFront(arrayPopBack(pts), pts[1]), c, arrayPushFront(arrayPopBack(d), d[1])))) AS ks\n          FROM (\n            SELECT fingerprint,\n              arrayMap((x, j) -> (x.1, toUInt32(j), reinterpretAsFloat64(x.2)), raw, arrayEnumerate(raw)) AS pts,\n              arrayMap(x -> toUInt32(if(x.1 <= grid_start, 0, least(intDiv(x.1 - grid_start + grid_step - 1, grid_step), grid_n))), raw) AS c,\n              arrayMap(x -> toUInt32(if(x.1 <= grid_start - 300000, 0, least(intDiv(x.1 - (grid_start - 300000) + grid_step - 1, grid_step), grid_n))), raw) AS d\n            FROM (\nSELECT fingerprint, arrayDistinct(arraySort(arrayZip(groupArray(unix_milli), arrayMap(v -> reinterpretAsUInt64(v), groupArray(value))))) AS raw\nFROM metric_samples\nWHERE org_id = 't2' AND unix_milli > 1782906900000 AND unix_milli <= 1782910800000 AND fingerprint IN (SELECT fp FROM ids_lhs)\n  AND reinterpretAsUInt64(value) != 9218868437227405314 AND hist_n = 0 AND own_n = 0\nGROUP BY fingerprint\n            )\n          )\n        )\n)\n)\n)\nUNION ALL\nSELECT if(sn = 0, 0, sn + length(series_ids)) AS sn, gi, v FROM (\nSELECT sn, gi,\n  avg_dur * 1.1 AS threshold,\n  if(d_start_raw >= threshold, avg_dur / 2., d_start_raw) AS d_start_1,\n  if(result > 0. AND y_f >= 0., sampled * (y_f / result), d_start_1) AS d_zero,\n  if(d_zero < d_start_1, d_zero, d_start_1) AS d_start,\n  if(d_end_raw >= threshold, avg_dur / 2., d_end_raw) AS d_end,\n  ((sampled + d_start + d_end) / sampled) / (toFloat64(300000) / 1000.) AS factor,\n  [result * factor, toFloat64(built)][(gi = grid_n) + 1] AS v\nFROM (\n  SELECT sn, built, gi, i_f, t_f, y_f, i_l, t_l, y_l,\n    if(y_f < 0., (y_l - y_f) + 0., y_l - y_f) AS base,\n    if(empty(rs), base, arrayCumSum(arrayPushFront(arrayMap(x -> x.2, arrayFilter(x -> x.1 > i_f AND x.1 <= i_l, rs)), base))[-1]) AS result,\n  i_l - i_f + 1 AS n,\n  toFloat64(t_f - (grid_start + gi * grid_step - 300000)) / 1000. AS d_start_raw,\n  toFloat64((grid_start + gi * grid_step) - t_l) / 1000. AS d_end_raw,\n  toFloat64(t_l - t_f) / 1000. AS sampled,\n  sampled / toFloat64(n - 1) AS avg_dur\n  FROM (\n    SELECT sn, built, rs, toUInt32(st.3) AS gi,\n      st.1.1 AS i_f, st.1.2 AS t_f, st.1.3 AS y_f, st.2.1 AS i_l, st.2.2 AS t_l, st.2.3 AS y_l\n    FROM (\n      SELECT transform(fingerprint, second_ids, arrayEnumerate(second_ids), toUInt32(0)) AS sn, built,\n      arrayZip(arrayEnumerate(cv), e.2, cv) AS lt, lt AS ft,\n      arrayFilter(x -> x.1 > 0, arrayMap((y, yp, j) -> if(j > 1 AND y < yp, (toUInt32(j), yp), (toUInt32(0), 0.)),\n                                          cv, arrayPushFront(arrayPopBack(cv), 0.), arrayEnumerate(cv))) AS rs,\n      arrayJoin(if(fingerprint = 0, [((toUInt32(0), toInt64(0), 0.), (toUInt32(0), toInt64(0), 0.), grid_n)], arrayFilter(x -> x.1.1 > 0 AND x.2.1 > x.1.1, arrayZip(\n        arrayConcat(arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), ft, arrayPushFront(arrayPopBack(e.6), toUInt32(0)), e.6)),\n                    arrayWithConstant(grid_n - e.6[-1], (toUInt32(0), toInt64(0), 0.))),\n        arrayConcat(arrayWithConstant(e.5[1], (toUInt32(0), toInt64(0), 0.)),\n                    arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), lt, e.5, arrayPushBack(arrayPopFront(e.5), toUInt32(grid_n))))),\n        range(grid_n))))) AS st\n      FROM (\n      SELECT fingerprint, built, e,\n      arrayFirstIndex(y -> NOT isNaN(y), e.3) AS s,\n      arrayCumSum(arrayMap((y, x, i) -> if(i < s, 0., if(i = s, y, x)), e.3, e.4, arrayEnumerate(e.3))) AS c,\n      arrayMap((y, x) -> if(isNaN(y), y, x), e.3, c) AS cv\n      FROM (\nSELECT fingerprint, e, built FROM (\nSELECT fingerprint, e, ifNull(max(b0) OVER (), toInt64(1793299800000)) AS built FROM (\nSELECT fingerprint, arraySort(groupArrayIf((t_end, t_last, last, inc,\n    toUInt32(if(t_end <= grid_start, 0, least(intDiv(t_end - grid_start + grid_step - 1, grid_step), grid_n))),\n    toUInt32(if(t_end <= grid_start - 300000, 0, least(intDiv(t_end - (grid_start - 300000) + grid_step - 1, grid_step), grid_n)))), t_last > 0)) AS e,\n  if(length(maxMapIf([shard], [t_end], fingerprint = 0).1) < 2, toInt64(1793299800000), arrayMin(maxMapIf([shard], [t_end], fingerprint = 0).2)) AS b0\nFROM (\n  SELECT fingerprint, t_end, t_last, last, inc, toUInt32(_shard_num) AS shard\n  FROM metric_samples_60s\n  WHERE kind = 0 AND org_id = 't2' AND t_end > 1793299800000 AND t_end <= 1793386800000 AND fingerprint IN (SELECT fp FROM ids_rhs) AND hist_n = 0\n     OR kind = 1 AND org_id = '' AND fingerprint = 0 AND t_end > 1793299800000 AND t_last < 1793386800000 AND hist_n = 0\n)\nGROUP BY fingerprint\n)\n)\nWHERE fingerprint = 0 OR notEmpty(e)\n      )\n      )\n    )\n  )\n  WHERE gi = grid_n OR grid_start + gi * grid_step <= built\n)\n)\n)\nGROUP BY k, gi\nHAVING sides = 3\n)\n  )\n  GROUP BY g, gi\n)\n)\nGROUP BY g\nUNION ALL\nSELECT toUInt32(0) AS sn, CAST([(grid_n + 1, own_n), (grid_n + 2, hist_n)], 'Array(Tuple(UInt32, Float64))') AS points\nWHERE hist_n > 0 OR own_n > 0",
        ),
        (
            "S20",
            "WITH 1782907200000 AS grid_start, 15000 AS grid_step, 241 AS grid_n,\n  (SELECT arraySort(groupArray((rank, fp, toUInt32(labels)))) FROM ids_lhs) AS series,\n  series.2 AS series_ids,\n  series.3 AS grouped,\n  ifNull((SELECT count() FROM metric_hist_samples WHERE org_id = 't2' AND ((fingerprint IN (SELECT fp FROM ids_lhs) AND unix_milli > 1782906900000 AND unix_milli <= 1782910800000))), 0) AS hist_n\nSELECT g AS sn, arraySort(groupArray((gi, agg))) AS points\nFROM (\nSELECT g, gi,\n  arrayCumSum(arrayPushFront(vs, 0.)) AS t,\n  arrayLastIndex(x -> isInfinite(x), t) AS inf_at,\n  arrayMap((p, x, s, j) -> if(j <= inf_at, 0., if(abs(p) >= abs(x), (p - s) + x, (x - s) + p)),\n           arrayPopBack(t), vs, arrayPopFront(t), arrayEnumerate(vs)) AS terms,\n  t[-1] + arrayCumSum(arrayPushFront(terms, 0.))[-1] AS agg\nFROM (\n  SELECT grouped[sn] AS g, gi, arraySort((x, r) -> r, groupArray(v), groupArray(sn)) AS vs\n  FROM (\nSELECT sn, gi,\n        avg_dur * 1.1 AS threshold,\n        if(d_start_raw >= threshold, avg_dur / 2., d_start_raw) AS d_start_1,\n        if(result > 0. AND y_f >= 0., sampled * (y_f / result), d_start_1) AS d_zero,\n        if(d_zero < d_start_1, d_zero, d_start_1) AS d_start,\n        if(d_end_raw >= threshold, avg_dur / 2., d_end_raw) AS d_end,\n        ((sampled + d_start + d_end) / sampled) / (toFloat64(300000) / 1000.) AS factor,\n        result * factor AS v\nFROM (\nSELECT sn, toUInt32(st.4) AS gi,\n  st.1.2 AS i_f, st.1.1 AS t_f, st.1.3 AS y_f, st.2.2 AS i_l, st.2.1 AS t_l, st.2.3 AS y_l, st.3 AS result,\n        i_l - i_f + 1 AS n,\n        toFloat64(t_f - (grid_start + gi * grid_step - 300000)) / 1000. AS d_start_raw,\n        toFloat64((grid_start + gi * grid_step) - t_l) / 1000. AS d_end_raw,\n        toFloat64(t_l - t_f) / 1000. AS sampled,\n        sampled / toFloat64(n - 1) AS avg_dur\nFROM (\n        SELECT transform(fingerprint, series_ids, arrayEnumerate(series_ids), toUInt32(0)) AS sn,\n          arrayJoin(arrayFilter(x -> x.1.2 > 0 AND x.2.2 > x.1.2, arrayZip(firsts, lasts,\n            if(length(ks) = grid_n, ks.2,\n               arrayMap(x -> arrayCumSum(x)[-1], arraySplit((x, k) -> k % 4294967296 = 0, arraySort((x, k) -> k, ks.2, ks.1), arraySort(ks.1)))),\n            range(grid_n)))) AS st\n        FROM (\n          SELECT fingerprint,\n            arrayConcat(arrayMap(g -> (grid_start + toInt64(g) * grid_step, toUInt32(0), 0.), range(c[1])),\n                        arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), pts, c, arrayPushBack(arrayPopFront(c), toUInt32(grid_n))))) AS lasts,\n            arrayConcat(arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), pts, arrayPushFront(arrayPopBack(d), toUInt32(0)), d)),\n                        arrayMap(g -> (grid_start + toInt64(g) * grid_step - 300000, toUInt32(0), 0.), range(d[-1], grid_n))) AS firsts,\n            arrayConcat(arrayMap((f, l, g) -> (g * 4294967296, if(f.3 < 0., (l.3 - f.3) + 0., l.3 - f.3)), firsts, lasts, range(grid_n)),\n                        arrayFlatten(arrayMap((x, p, a, z) -> arrayMap(g -> (g * 4294967296 + x.2, p.3), range(a, if(x.3 < p.3, z, a))),\n                                              pts, arrayPushFront(arrayPopBack(pts), pts[1]), c, arrayPushFront(arrayPopBack(d), d[1])))) AS ks\n          FROM (\n            SELECT fingerprint,\n              arrayMap((x, j) -> (x.1, toUInt32(j), reinterpretAsFloat64(x.2)), raw, arrayEnumerate(raw)) AS pts,\n              arrayMap(x -> toUInt32(if(x.1 <= grid_start, 0, least(intDiv(x.1 - grid_start + grid_step - 1, grid_step), grid_n))), raw) AS c,\n              arrayMap(x -> toUInt32(if(x.1 <= grid_start - 300000, 0, least(intDiv(x.1 - (grid_start - 300000) + grid_step - 1, grid_step), grid_n))), raw) AS d\n            FROM (\nSELECT fingerprint, arrayDistinct(arraySort(arrayZip(groupArray(unix_milli), arrayMap(v -> reinterpretAsUInt64(v), groupArray(value))))) AS raw\nFROM metric_samples\nWHERE org_id = 't2' AND unix_milli > 1782906900000 AND unix_milli <= 1782910800000 AND fingerprint IN (SELECT fp FROM ids_lhs)\n  AND reinterpretAsUInt64(value) != 9218868437227405314 AND hist_n = 0\nGROUP BY fingerprint\n            )\n          )\n        )\n)\n)\n  )\n  GROUP BY g, gi\n)\n)\nGROUP BY g\nUNION ALL\nSELECT toUInt32(0) AS sn, CAST([(grid_n + 1, hist_n)], 'Array(Tuple(UInt32, Float64))') AS points\nWHERE hist_n > 0",
        ),
        (
            "S26",
            "WITH 1782907200000 AS grid_start, 15000 AS grid_step, 241 AS grid_n,\n  (SELECT arraySort(groupArray((rank, fp, toUInt32(labels)))) FROM ids_lhs) AS series,\n  series.2 AS series_ids,\n  series.3 AS grouped,\n  ifNull((SELECT count() FROM metric_hist_samples WHERE org_id = 't2' AND (P)), 0) AS hist_n\nSELECT g AS sn, arraySort(groupArray((gi, agg))) AS points\nFROM (\nSELECT g, gi,\n  arrayCumSum(arrayPushFront(vs, 0.)) AS t,\n  arrayLastIndex(x -> isInfinite(x), t) AS inf_at,\n  arrayMap((p, x, s, j) -> if(j <= inf_at, 0., if(abs(p) >= abs(x), (p - s) + x, (x - s) + p)),\n           arrayPopBack(t), vs, arrayPopFront(t), arrayEnumerate(vs)) AS terms,\n  t[-1] + arrayCumSum(arrayPushFront(terms, 0.))[-1] AS agg\nFROM (\n  SELECT grouped[sn] AS g, gi, arraySort((x, r) -> r, groupArray(v), groupArray(sn)) AS vs\n  FROM (\nSELECT sn, gi,\n  avg_dur * 1.1 AS threshold,\n  if(d_start_raw >= threshold, avg_dur / 2., d_start_raw) AS d_start_1,\n  if(result > 0. AND y_f >= 0., sampled * (y_f / result), d_start_1) AS d_zero,\n  if(d_zero < d_start_1, d_zero, d_start_1) AS d_start,\n  if(d_end_raw >= threshold, avg_dur / 2., d_end_raw) AS d_end,\n  ((sampled + d_start + d_end) / sampled) / (toFloat64(300000) / 1000.) AS factor,\n  [result * factor, toFloat64(built)][(gi = grid_n) + 1] AS v\nFROM (\n  SELECT sn, built, gi, i_f, t_f, y_f, i_l, t_l, y_l,\n    if(y_f < 0., (y_l - y_f) + 0., y_l - y_f) AS base,\n    if(empty(rs), base, arrayCumSum(arrayPushFront(arrayMap(x -> x.2, arrayFilter(x -> x.1 > i_f AND x.1 <= i_l, rs)), base))[-1]) AS result,\n  i_l - i_f + 1 AS n,\n  toFloat64(t_f - (grid_start + gi * grid_step - 300000)) / 1000. AS d_start_raw,\n  toFloat64((grid_start + gi * grid_step) - t_l) / 1000. AS d_end_raw,\n  toFloat64(t_l - t_f) / 1000. AS sampled,\n  sampled / toFloat64(n - 1) AS avg_dur\n  FROM (\n    SELECT sn, built, rs, toUInt32(st.3) AS gi,\n      st.1.1 AS i_f, st.1.2 AS t_f, st.1.3 AS y_f, st.2.1 AS i_l, st.2.2 AS t_l, st.2.3 AS y_l\n    FROM (\n      SELECT transform(fingerprint, series_ids, arrayEnumerate(series_ids), toUInt32(0)) AS sn, built,\n      arrayZip(arrayEnumerate(cv), e.2, cv) AS lt, lt AS ft,\n      arrayFilter(x -> x.1 > 0, arrayMap((y, yp, j) -> if(j > 1 AND y < yp, (toUInt32(j), yp), (toUInt32(0), 0.)),\n                                          cv, arrayPushFront(arrayPopBack(cv), 0.), arrayEnumerate(cv))) AS rs,\n      arrayJoin(if(fingerprint = 0, [((toUInt32(0), toInt64(0), 0.), (toUInt32(0), toInt64(0), 0.), grid_n)], arrayFilter(x -> x.1.1 > 0 AND x.2.1 > x.1.1, arrayZip(\n        arrayConcat(arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), ft, arrayPushFront(arrayPopBack(e.6), toUInt32(0)), e.6)),\n                    arrayWithConstant(grid_n - e.6[-1], (toUInt32(0), toInt64(0), 0.))),\n        arrayConcat(arrayWithConstant(e.5[1], (toUInt32(0), toInt64(0), 0.)),\n                    arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), lt, e.5, arrayPushBack(arrayPopFront(e.5), toUInt32(grid_n))))),\n        range(grid_n))))) AS st\n      FROM (\n      SELECT fingerprint, built, e,\n      arrayFirstIndex(y -> NOT isNaN(y), e.3) AS s,\n      arrayCumSum(arrayMap((y, x, i) -> if(i < s, 0., if(i = s, y, x)), e.3, e.4, arrayEnumerate(e.3))) AS c,\n      arrayMap((y, x) -> if(isNaN(y), y, x), e.3, c) AS cv\n      FROM (\nSELECT fingerprint, e, built FROM (\nSELECT fingerprint, e, ifNull(max(b0) OVER (), toInt64(1793299800000)) AS built FROM (\nSELECT fingerprint, arraySort(groupArrayIf((t_end, t_last, last, inc,\n    toUInt32(if(t_end <= grid_start, 0, least(intDiv(t_end - grid_start + grid_step - 1, grid_step), grid_n))),\n    toUInt32(if(t_end <= grid_start - 300000, 0, least(intDiv(t_end - (grid_start - 300000) + grid_step - 1, grid_step), grid_n)))), t_last > 0)) AS e,\n  if(length(maxMapIf([shard], [t_end], fingerprint = 0).1) < 2, toInt64(1793299800000), arrayMin(maxMapIf([shard], [t_end], fingerprint = 0).2)) AS b0\nFROM (\n  SELECT fingerprint, t_end, t_last, last, inc, toUInt32(_shard_num) AS shard\n  FROM metric_samples_60s\n  WHERE kind = 0 AND org_id = 't2' AND t_end > 1793299800000 AND t_end <= 1793386800000 AND fingerprint IN (SELECT fp FROM ids_lhs) AND hist_n = 0\n     OR kind = 1 AND org_id = '' AND fingerprint = 0 AND t_end > 1793299800000 AND t_last < 1793386800000 AND hist_n = 0\n)\nGROUP BY fingerprint\n)\n)\nWHERE fingerprint = 0 OR notEmpty(e)\n      )\n      )\n    )\n  )\n  WHERE gi = grid_n OR grid_start + gi * grid_step <= built\n)\n  )\n  GROUP BY g, gi\n)\n)\nGROUP BY g\nUNION ALL\nSELECT toUInt32(0) AS sn, CAST([(grid_n + 1, ifNull((SELECT count() FROM metric_hist_samples WHERE org_id = 't2' AND (fingerprint IN (SELECT fp FROM ids_lhs) AND unix_milli > 1793299800000 AND unix_milli <= 1793386800000)), 0)), (grid_n + 2, hist_n)], 'Array(Tuple(UInt32, Float64))') AS points\nWHERE hist_n > 0",
        ),
    ];

    /// The tenant `name`, built as a request's header builds it.
    fn tenant_named(name: &'static str) -> Tenant {
        Tenant::from_header(Some(&http::HeaderValue::from_static(name)), false).expect("tenant")
    }

    fn p4r_range() -> Grid {
        Grid {
            start_ms: 1_765_000_000_000,
            step_ms: 15_000,
            points: 10,
            later_ms: Some(0),
            one_window: false,
        }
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
            let got = stepped(
                &ScalarSteps::of(steps.into_iter().map(ValueStep::Number).collect()),
                "v",
            );
            assert_eq!((&*got.value, got.kept.as_deref()), (value, kept));
        }
    }

    /// One block a statement form for an aggregate with numbers inside, for
    /// both tenants: what `p5c_numbers.txt` holds (T-P5c-3).
    fn p5c_numbers_text() -> String {
        let range = p4r_range();
        let one = Grid {
            one_window: true,
            ..range.point(0)
        };
        // A filter, then a multiplication: both columns change.
        let steps = ScalarSteps::of(vec![
            ValueStep::Number(step(JoinOp::Gt, 0.01, false, false)),
            ValueStep::Number(step(JoinOp::Mul, 8., false, false)),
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
            for (name, grid, level) in [
                ("rate raw", range, None),
                ("rate level, one window", one, Some(fold_level(one))),
                ("rate level", range, Some(fold_level(range))),
            ] {
                let ops = (RangeAggOp::Sum, LeafValue::Window(PushedRangeFn::Rate));
                block(
                    format!("{name} '{org}'"),
                    fold_sql(&tenant, grid, level, ops, &steps),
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
        assert_eq!(got.matches("\n-- ").count() + 1, 6);
    }

    /// **T-P8b2-4**: where number 0's facts begin is written once, in
    /// `Facts`. The leaves that put a fact there, and the folds and the pair
    /// that tell a fact's row from a step's, take it from there, so that they
    /// can only move together.
    #[test]
    fn t_p8b2_4_where_the_facts_begin_is_written_once() {
        let written = [
            "gi = grid_n",
            "gi >= grid_n",
            "gi > grid_n",
            "gi < grid_n",
            "toUInt32(grid_n)]",
            "toUInt32(grid_n), CAST(",
            "0.), grid_n)]",
            "grid_n + {",
        ];
        let mut found = Vec::new();
        for (file, lines) in metrics_product() {
            for line in &lines {
                if written.iter().any(|by_hand| line.contains(by_hand)) {
                    found.push(format!("{file}: {}", line.trim()));
                }
            }
        }
        assert!(found.is_empty(), "T-P8b2-4:\n{}", found.join("\n"));
    }

    // Issue #983 tests U1–U5: the level statement names its IDs once.
}
