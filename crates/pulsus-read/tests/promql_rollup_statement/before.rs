//! Issue #967: today's level statement, the reference the new one is
//! compared against. `level_rows`, `counter_elements`, `counter_gather`,
//! `series_windows`, `value_text` and `series_steps` are copied from
//! `crates/pulsus-read/src/metrics/grouped_sql.rs` at 636f1136 and not
//! edited afterwards; only this header, its imports and the stale marker's
//! decimal (private there) are added.

#![allow(dead_code)]

use pulsus_model::Tenant;
use pulsus_read::metrics::grouped::{Grid, PushedRangeFn};
use pulsus_read::metrics::render::grouped::{
    BuiltCut, LevelRead, SideSeries, SideSql, range_window, raw_gather_within,
};
use pulsus_read::metrics::render::names::{Col, member};
use pulsus_read::metrics::render::tenancy::TenantSql;

const STALE_NAN_DECIMAL: u64 = 9_218_868_437_227_405_314;

/// Issue #579: the stage that turns each series' gathered points into its
/// steps, `sts`: one `(first, last, result, step)` per grid index with two
/// or more points in its window. `gather` returns `fingerprint[, arm], raw`;
/// `carry` is the columns carried beside `fingerprint` (part 4's ` arm,`);
/// `range` is the window width as SQL.
///
/// Issue #913 part 5: each step's first and last sample by where the
/// sample falls on the regular grid, with no sort.
fn series_windows(gather: &str, carry: &str, range: &str, func: PushedRangeFn) -> String {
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
    format!(
        "        SELECT fingerprint,{carry}
          arrayFilter(x -> x.1.2 > 0 AND x.2.2 > x.1.2, arrayZip(firsts, lasts,
            if(empty(rs),
               arrayMap((f, l) -> if(f.3 < 0., (l.3 - f.3) + 0., l.3 - f.3), firsts, lasts),
               arrayMap((f, l) -> arrayCumSum(arrayPushFront(arrayMap(x -> x.2, arrayFilter(x -> x.1 > f.2 AND x.1 <= l.2, rs)),
                                                            if(f.3 < 0., (l.3 - f.3) + 0., l.3 - f.3)))[-1], firsts, lasts)),
            range(grid_n))) AS sts
        FROM (
          SELECT fingerprint,{carry} rs,
            arrayConcat(arrayMap(g -> (grid_start + toInt64(g) * grid_step{marker_tail}, range(c[1])),
                        arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), pts, c, arrayPushBack(arrayPopFront(c), toUInt32(grid_n))))) AS lasts,
            arrayConcat(arrayFlatten(arrayMap((x, a, z) -> arrayWithConstant(z - a, x), pts, arrayPushFront(arrayPopBack(d), toUInt32(0)), d)),
                        arrayMap(g -> (grid_start + toInt64(g) * grid_step - {range}{marker_tail}, range(d[-1], grid_n))) AS firsts
          FROM (
            SELECT fingerprint,{carry} pts, rs,
              arrayMap(x -> toUInt32(if(x.1 <= grid_start, 0, least(intDiv(x.1 - grid_start + grid_step - 1, grid_step), grid_n))), pts) AS c,
              arrayMap(x -> toUInt32(if(x.1 <= grid_start - {range}, 0, least(intDiv(x.1 - (grid_start - {range}) + grid_step - 1, grid_step), grid_n))), pts) AS d
            FROM (
              SELECT fingerprint,{carry}
                {pts} AS pts,
                arrayFilter(x -> x.1 > 0, arrayMap((y, yp, j) -> if(j > 1 AND y < yp, (toUInt32(j), yp), (toUInt32(0), 0.)),
                                                    ys, arrayPushFront(arrayPopBack(ys), 0.), arrayEnumerate(ys))) AS rs
              FROM (
                SELECT fingerprint,{carry}
                  arrayFilter((t, k) -> k, arrayMap(x -> x.1, raw), keep) AS ts,
                  arrayMap(b -> reinterpretAsFloat64(b), arrayFilter((b, k) -> k, arrayMap(x -> x.2, raw), keep)) AS ys
                FROM (
                  SELECT fingerprint,{carry} raw,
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
fn value_text(func: PushedRangeFn, range: &str, scale: Option<f64>) -> String {
    match func {
        PushedRangeFn::Rate | PushedRangeFn::Increase => {
            let factor = if matches!(func, PushedRangeFn::Rate) {
                format!(
                    "((sampled + d_start + d_end) / sampled) / (toFloat64({range}) / 1000.) AS factor"
                )
            } else {
                "(sampled + d_start + d_end) / sampled AS factor".to_string()
            };
            // Rust's shortest round-trip text of the factor, which the
            // statement reads back as the same `Float64`.
            let v = match scale {
                Some(f) => format!("result * factor * {f:?} AS v"),
                None => "result * factor AS v".to_string(),
            };
            format!(
                "        i_l - i_f + 1 AS n,\n\
                 \x20       toFloat64(t_f - (grid_start + gi * grid_step - {range})) / 1000. AS d_start_raw,\n\
                 \x20       toFloat64((grid_start + gi * grid_step) - t_l) / 1000. AS d_end_raw,\n\
                 \x20       toFloat64(t_l - t_f) / 1000. AS sampled,\n\
                 \x20       sampled / toFloat64(n - 1) AS avg_dur,\n\
                 \x20       avg_dur * 1.1 AS threshold,\n\
                 \x20       if(d_start_raw >= threshold, avg_dur / 2., d_start_raw) AS d_start_1,\n\
                 \x20       if(result > 0. AND y_f >= 0., sampled * (y_f / result), d_start_1) AS d_zero,\n\
                 \x20       if(d_zero < d_start_1, d_zero, d_start_1) AS d_start,\n\
                 \x20       if(d_end_raw >= threshold, avg_dur / 2., d_end_raw) AS d_end,\n\
                 \x20       {factor},\n\
                 \x20       {v}"
            )
        }
        PushedRangeFn::Irate => "        st.2.4 AS t_p, st.2.5 AS y_p,\n\
             \x20       if(y_l < y_p, y_l, y_l - y_p) / (toFloat64(t_l - t_p) / 1000.) AS v"
            .to_string(),
    }
}

/// Issue #579 part 4: `LEVEL_ROWS` — the level table's data rows of
/// `(lo, hi]` for the selector's series, one row per series with its rows
/// sorted. Issue #810: read only while the query has no native-histogram
/// sample (`hist_n = 0`, D9).
pub fn level_rows(
    tenant: &Tenant,
    series: &SideSeries<'_>,
    table: &str,
    (lo, hi): (i64, i64),
    built: Option<BuiltCut<'_>>,
) -> String {
    // Issue #836: the scan also returns the level's run rows overlapping the
    // window, so the replica answering a shard's rows answers its built
    // point: each shard's newest run-row end, the minimum over the shards,
    // `lo` when a shard has none; every row carries it.
    if let Some(BuiltCut { shard, shards }) = built {
        return format!(
            "SELECT fingerprint, rows0, built FROM (
SELECT fingerprint, rows0, ifNull(max(b0) OVER (), toInt64({lo})) AS built FROM (
SELECT fingerprint, arraySort(arrayMap(x -> (x.1, x.2, x.3, x.4), groupArray((t_end, t_last, last, inc)))) AS rows0,
  if(fingerprint = 0,
     if(length(arrayDistinct(groupArray(shard))) < {shards}, toInt64({lo}),
        arrayMin(arrayMap(h -> arrayMax(arrayFilter((e, k) -> k = h, groupArray(t_end), groupArray(shard))),
                          arrayDistinct(groupArray(shard))))),
     NULL) AS b0
FROM (
  SELECT fingerprint, t_end, t_last, last, inc, toUInt32({shard}) AS shard
  FROM {table}
  WHERE kind = 0 AND org_id = {} AND t_end > {lo} AND t_end <= {hi} AND {} AND hist_n = 0
     OR kind = 1 AND org_id = '' AND fingerprint = 0 AND t_end > {lo} AND t_last < {hi} AND hist_n = 0
)
GROUP BY fingerprint
)
)
WHERE fingerprint != 0",
            tenant.sql_literal(),
            member(Col::Fp, series.set()).global(),
        );
    }
    format!(
        "SELECT fingerprint, arraySort(arrayMap(x -> (x.1, x.2, x.3, x.4), groupArray((t_end, t_last, last, inc)))) AS rows0
FROM (
  SELECT fingerprint, t_end, t_last, last, inc
  FROM {table}
  WHERE kind = 0 AND org_id = {} AND t_end > {lo} AND t_end <= {hi} AND {} AND hist_n = 0
)
GROUP BY fingerprint",
        tenant.sql_literal(),
        member(Col::Fp, series.set()).global(),
    )
}

/// Issue #810: `COUNTER_GATHER`'s elements — the route's level's
/// `LEVEL_ROWS` rows as `(t_end, width, t_last, last, inc)`.
fn counter_elements(tenant: &Tenant, series: &SideSeries<'_>, level: &LevelRead<'_>) -> String {
    let built = if level.built.is_some() { ", built" } else { "" };
    format!(
        "SELECT fingerprint, arrayMap(r -> (r.1, toInt64({}), r.2, r.3, r.4), rows0) AS es{built}
FROM (
{}
)",
        level.res_ms,
        level_rows(tenant, series, level.table, level.served, level.built)
    )
}

/// Issue #18 part 2a: `COUNTER_GATHER` — a `Level` arm's points: one
/// counter (`rollup::counter`) folded over the rows of every level the side
/// reads and, from 720 s, the raw samples no level covers, each series'
/// elements in time order. A level row adds its increase; a raw sample its
/// step from the last value, or itself on a drop; the first row or sample
/// with a number starts the counter. From 720 s a level row also gives a
/// start point: the counter before the row (issue #863), or `last − inc`
/// for the first. Each point carries its element's position and a sub-order
/// (the start point first), so points at one time keep the fold's order.
/// Stale markers are dropped and the groups with no point removed last.
pub fn counter_gather(tenant: &Tenant, series: &SideSeries<'_>, level: &LevelRead<'_>) -> String {
    let elements = counter_elements(tenant, series, level);
    // Issue #836: the side's built point, carried to its steps.
    let (b, out, any) = if level.built.is_some() {
        (" built,", ", built", ", any(built) AS built")
    } else {
        ("", "", "")
    };
    format!(
        "SELECT fingerprint, arm, raw{out} FROM (
SELECT fingerprint,{b} toUInt8(0) AS arm,
  arrayMap(q -> (q.1, q.4), arraySort(arrayFilter(q -> q.4 != {STALE_NAN_DECIMAL}, arrayFlatten(arrayMap((x, i, c) ->
    if(s = 0 OR i < s,
       if(isNaN(x.4) AND (x.2 = 0 OR x.3 > 0), [(x.3, i, 1, reinterpretAsUInt64(x.4))], []),
       multiIf(x.2 > 0 AND x.3 = 0, CAST([], 'Array(Tuple(Int64, UInt64, UInt8, UInt64))'),
               isNaN(x.4), [(x.3, i, 1, reinterpretAsUInt64(x.4))],
               x.2 >= 720000, [(x.1 - x.2 + 1, i, 0, reinterpretAsUInt64(if(i > s, cs[i - 1], c - x.5))), (x.3, i, 1, reinterpretAsUInt64(c))],
               [(x.3, i, 1, reinterpretAsUInt64(c))])),
    e, arrayEnumerate(e), cs))))) AS raw
FROM (
  SELECT fingerprint,{b} e, s,
    arrayConcat(arrayWithConstant(toUInt64(if(s = 0, length(e), s - 1)), 0.),
                if(s = 0, CAST([], 'Array(Float64)'),
                   arrayCumSum(arrayMap((x, d, i) -> if(i = 1, x.4, d), arraySlice(e, s), arraySlice(ds, s), arrayEnumerate(arraySlice(e, s)))))) AS cs
  FROM (
    SELECT fingerprint,{b} e, s,
      arrayMap((x, pb) -> if(x.2 > 0, x.5, if(isNaN(x.4), 0., if(x.4 >= pb, x.4 - pb, x.4))), e,
               arrayPushFront(arrayPopBack(arrayFill((v, ok) -> ok, arrayMap(x -> x.4, e), sp)), nan)) AS ds
    FROM (
      SELECT fingerprint,{b} e, arrayMap(x -> (x.2 = 0 OR x.3 > 0) AND NOT isNaN(x.4), e) AS sp, arrayFirstIndex(b -> b, sp) AS s
      FROM (
        SELECT fingerprint, arraySort(x -> (x.1, x.2, reinterpretAsUInt64(x.4), x.3, x.5), arrayFlatten(groupArray(es))) AS e{any}
        FROM (
{elements}
        )
        GROUP BY fingerprint
      )
    )
  )
)
)
WHERE notEmpty(raw)"
    )
}

/// Issue #579 part 4: `SERIES_STEPS` — one row per series and grid index,
/// `fingerprint, gi, v`, each step taken from the arm today's route reads
/// it from: raw where its window reaches time no level covers (the raw
/// steps), the level elsewhere.
pub fn series_steps(side: &SideSql<'_>, grid: Grid) -> String {
    let range = side.range_ms.to_string();
    // Issue #810 (D1): a level side reads its level's rows alone; a raw
    // side its raw samples over the grid's windows.
    let (gather, raw) = match &side.level {
        Some(level) => (counter_gather(side.tenant, &side.series, level), false),
        None => {
            let (lo, hi) = range_window(grid, side.range_ms);
            (
                raw_gather_within(side.tenant, side.samples_table, &side.series, &[(lo, hi)]),
                true,
            )
        }
    };
    // Issue #836: a level side's steps after its built point are dropped.
    let cut = side.level.as_ref().is_some_and(|l| l.built.is_some());
    let mut keep = Vec::new();
    if cut {
        keep.push("grid_start + gi * grid_step <= built".to_string());
    }
    if raw {
        keep.push(format!(
            "arm = toUInt8(arrayExists(x -> gi >= x.1 AND gi < x.2, [(0, {})]))",
            grid.points
        ));
    }
    if matches!(side.func, PushedRangeFn::Irate) {
        keep.push(format!(
            "t_p > grid_start + gi * grid_step - {range} AND t_l != t_p"
        ));
    }
    let keep = if keep.is_empty() {
        String::new()
    } else {
        format!("\nWHERE {}", keep.join(" AND "))
    };
    let value = value_text(side.func, &range, side.scale);
    let carry = if cut { " arm, built," } else { " arm," };
    let windows = series_windows(&gather, carry, &range, side.func);
    format!(
        "SELECT fingerprint, toUInt32(st.4) AS gi,
  st.1.2 AS i_f, st.1.1 AS t_f, st.1.3 AS y_f, st.2.2 AS i_l, st.2.1 AS t_l, st.2.3 AS y_l, st.3 AS result,
{value}
FROM (
  SELECT fingerprint,{carry} arrayJoin(sts) AS st
  FROM (
{windows}
  )
){keep}"
    )
}
