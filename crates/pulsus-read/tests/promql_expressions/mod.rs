//! Issue #1125: the metrics and the queries of the aggregates over functions,
//! over several metrics and over `or`, `and` and `unless`, for
//! `live_metrics_rollup.rs`.

const MIN: i64 = 60_000;
const HOUR: i64 = 60 * MIN;
const SCRAPE: i64 = 15_000;

/// How long before the corpus' end its samples begin.
pub const SPAN: i64 = 5 * HOUR;

/// What a metric's samples are.
#[derive(Clone, Copy)]
enum Values {
    /// Rising, and starting again after some 300 samples.
    Counter,
    /// Of both signs, a seventh of the series a thousand million times larger.
    Gauge,
    /// NaN, `-0`, the infinities and 1e300 among them.
    Odd,
    /// 0.1 each, whose average ClickHouse gives with another last digit.
    Tenth,
}

impl Values {
    /// Sample `t.number` of series `s`, `random` a number of its own.
    fn sql(self, random: &str) -> String {
        match self {
            Values::Counter => {
                format!("toFloat64((t.number % (300 + s)) * 7 + {random} % 7) / 3.")
            }
            Values::Gauge => {
                format!("(toFloat64({random} % 100000) - 50000.) / 7. * if(s % 7 = 0, 1e9, 1.)")
            }
            Values::Odd => format!(
                "multiIf({random} % 11 = 0, nan, {random} % 11 = 1, -0., {random} % 11 = 2, 0., \
                 {random} % 11 = 3, inf, {random} % 11 = 4, -inf, {random} % 11 = 5, 2.5, \
                 {random} % 11 = 6, -2.5, {random} % 11 = 7, 1e300, (toFloat64({random} % 1000) - 500.) / 9.)"
            ),
            Values::Tenth => "0.1".to_string(),
        }
    }
}

/// `(metric, which of 60 series it has, its samples, labels besides the job
/// and the pod)`.
const METRICS: [(&str, &str, Values, &str); 14] = [
    ("ca", "1", Values::Counter, ""),
    ("cb", "s % 3 != 0", Values::Counter, ""),
    ("cc", "s % 4 != 0", Values::Counter, ""),
    ("cd", "s < 10", Values::Counter, ""),
    ("ga", "1", Values::Gauge, ""),
    ("gb", "s % 3 != 1", Values::Gauge, ""),
    ("gc", "s % 5 != 0", Values::Gauge, ""),
    ("odd", "1", Values::Odd, ""),
    ("odb", "s % 2 = 0", Values::Odd, ""),
    ("hh", "s < 6", Values::Gauge, ""),
    ("ta", "1", Values::Gauge, r#""__type__":"gauge","#),
    ("tb", "1", Values::Gauge, r#""__type__":"gauge","#),
    ("tc", "1", Values::Gauge, ""),
    ("te", "1", Values::Tenth, ""),
];

/// A metric with a unit and no type.
const UNIT: (&str, &str, Values, &str) = ("tu", "1", Values::Gauge, r#""__unit__":"bytes","#);

/// The tenants, with the same series and other values.
pub const TENANTS: [&str; 2] = ["", "team-b"];

/// The ID of series `s` of `metric`, the metric's in its first 32 bits.
const ID: &str = "bitOr(bitShiftLeft(toUInt128(bitShiftRight(cityHash64(metric), 32)), 96), \
     bitAnd(bitOr(bitShiftLeft(toUInt128(cityHash64(metric, s)), 64), toUInt128(xxHash64(metric, s))), \
            bitShiftLeft(toUInt128(1), 96) - 1))";

/// The statements that land the corpus in `db`, its samples the five hours
/// before `end`. Each series is away for some blocks of ten minutes, which a
/// stale marker begins in every other series. Of `ca` and `cb` one sample in
/// seven is stored a second time, and one in thirteen again with another value
/// at the same millisecond. Two series of `hh` have native histograms.
pub fn land(db: &str, end: i64) -> Vec<String> {
    let from = end - SPAN;
    let samples = SPAN / SCRAPE;
    let received = "toInt64(toUnixTimestamp64Milli(now64(3)))";
    let registered = |org: &str, series: &str, kind: u8| {
        format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             SELECT '{org}', {received}, 2, metric, fp, toInt64({from}) + toInt64(h.number) * {HOUR} + 1000, labels, {kind} \
             FROM {series}, numbers(5) AS h"
        )
    };
    let series = |metric: &str, more: &str, which: &str| {
        format!(
            "(SELECT toUInt32(number) AS s, '{metric}' AS metric, \
                     concat('{{{more}\"job\":\"j', toString(s % 5), '\",\"pod\":\"p', toString(s), '\"}}') AS labels, \
                     {ID} AS fp FROM numbers(60) WHERE {which}) AS x"
        )
    };
    let mut land = Vec::new();
    for org in TENANTS {
        for (metric, which, values, more) in METRICS.into_iter().chain([UNIT]) {
            let series = series(metric, more, which);
            land.push(registered(org, &series, 0));
            let random = format!("cityHash64('{org}{metric}', s, t.number)");
            let value = values.sql(&random);
            let away = format!("cityHash64('{org}{metric}', s, intDiv(t.number, 40), 'x') % 4 = 0");
            let at =
                format!("toInt64({from}) + {SCRAPE} * toInt64(t.number) + toInt64(s) * 97 + 1");
            let landed = |value: &str, rows: &str| {
                format!(
                    "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
                     SELECT '{org}', {received}, 0, metric, fp, {at}, {value} \
                     FROM {series}, numbers({samples}) AS t WHERE {rows}"
                )
            };
            land.push(landed(
                &format!(
                    "if({away}, reinterpretAsFloat64(toUInt64(9218868437227405314)), {value})"
                ),
                &format!("NOT ({away}) OR (s % 2 = 0 AND t.number % 40 = 0)"),
            ));
            if matches!(metric, "ca" | "cb") {
                for (more, which) in [(0, "t.number % 7 = 0"), (11, "t.number % 13 = 0")] {
                    land.push(landed(
                        &format!("{value} + {more}"),
                        &format!("NOT ({away}) AND {which}"),
                    ));
                }
            }
        }
        let series = series("hh", "", "s >= 58");
        land.push(registered(org, &series, 1));
        land.push(format!(
            "INSERT INTO {db}.metric_hist_samples (org_id, fingerprint, unix_milli, schema, zero_threshold, zero_count, \
                                                           count, sum, pos_span_offsets, pos_span_lengths, pos_bucket_deltas, counter_reset_hint) \
             SELECT '{org}', fp, toInt64({end}) - 50 * {MIN} + {SCRAPE} * toInt64(t.number), 0, 0.001, 0, 3 + t.number * 3, \
                    5. + toFloat64(t.number), [toInt32(0)], [toUInt32(2)], [toInt64(1 + t.number), toInt64(1)], 0 \
             FROM {series}, numbers(100) AS t"
        ));
    }
    land
}

/// The aggregates over the one operand of each query.
const AGGREGATES: [&str; 10] = [
    "sum ({})",
    "avg by (job) ({})",
    "min ({})",
    "max by (job) ({})",
    "count by (job) ({})",
    "stddev ({})",
    "quantile by (job) (0.5, {})",
    "sum without (pod) ({})",
    "group by (job) ({})",
    "stdvar by (job) ({})",
];

/// Each function, and some calls ClickHouse is not asked for.
const FUNCTIONS: [&str; 25] = [
    "abs({})",
    "ceil({})",
    "floor({})",
    "sqrt({})",
    "sgn({})",
    "deg({})",
    "rad({})",
    "round({})",
    "round({}, 0.1)",
    "round({}, -3)",
    "round({}, 0)",
    "clamp_min({}, 0)",
    "clamp_min({}, -5)",
    "clamp_min({}, 2.5)",
    "clamp_max({}, 0)",
    "clamp_max({}, 1)",
    "clamp_max({}, -0.25)",
    "clamp({}, -1, 1)",
    "clamp({}, 0, 0)",
    "clamp({}, 3, 1)",
    "clamp_max({}, 1e999)",
    "clamp_min({}, 0/0)",
    "exp({})",
    "ln({})",
    "round({}, 0/0)",
];

/// What a function is asked of, in its aggregate: a plain metric, the odd
/// values, a rate and a pair.
const OVER: [(&str, &str); 6] = [
    ("sum ({})", "ga"),
    ("sum by (job) ({})", "odd"),
    ("avg ({})", "rate(ca[5m])"),
    ("sum by (pod) ({})", "odd"),
    ("sum ({})", "ga / gb"),
    ("count ({})", "odd"),
];

/// Results of results.
pub const LONGER: [&str; 58] = [
    "ga + gb + gc",
    "ga - gb - gc",
    "ga - (gb - gc)",
    "ga * gb / gc",
    "rate(ca[5m]) + rate(cb[5m]) + rate(cc[5m])",
    "rate(ca[5m]) / (rate(cb[5m]) + rate(cc[5m]))",
    "(ga + gb) * 2 - abs(gc)",
    "ga > gb > gc",
    "(ga > bool gb) + gc",
    "ga + (gb > gc)",
    "(ga > 0) + gb + (gc > 0)",
    "abs(ga + gb) + gc",
    "odd + odb + odd",
    "odd == odb == odd",
    "rate(ca[5m]) or rate(cb[5m])",
    "rate(cb[5m]) or rate(ca[5m])",
    "rate(cb[5m]) or rate(cc[5m]) or rate(cd[5m])",
    "rate(cd[5m]) or (rate(cc[5m]) or rate(cb[5m]))",
    "gb or ga",
    "odb or odd",
    "gb or gc or ga",
    "clamp_max(rate(cb[5m]), 1) or clamp_max(irate(ca[5m]), 1)",
    "rate(cb[5m]) / rate(cc[5m]) or irate(ca[5m]) / irate(cb[5m]) or last_over_time(ga[5m]) or last_over_time(gb[5m])",
    "max_over_time(gb[5m]) or ga",
    "(gb or gc) + ga",
    "ga - (gb or gc)",
    "(gb > 0) or ga",
    "(gb > 0) or (gc < 0) or (ga > 5)",
    "(gb or ga) * 2 > 0",
    "abs(gb or ga)",
    "gb or ga offset 10m",
    "ga or ga",
    "none or ga",
    "ga or none",
    "ga unless none",
    "gb - gc or ga - gb",
    "ga and gb",
    "ga unless gb",
    "ga and (gb > 0)",
    "(ga > 0) and (gb > 0) and gc",
    "ga unless gb unless gc",
    "ga unless (gb or gc)",
    "(ga and gb) or gc",
    "ga + (gb and gc)",
    "(ga unless gb) + gc",
    "ga and none",
    "rate(ca[5m]) or ga @ end()",
    "ga @ end() or gb @ end()",
    "ga + gb + gc + ca + cb + cc + odd + odb",
    "ga + gb + gc + ca + cb + cc + odd + odb + cd",
    "ga or hh",
    "hh or ga",
    "hh + ga + gb",
    "ga unless hh",
    "rate(hh[5m]) or rate(ca[5m])",
    "ga or on (pod) gb",
    "ga and on (job) gb",
    "ga + on (job, pod) gb + on (job, pod) gc",
];

/// Queries that stand alone.
const ALONE: [&str; 81] = [
    "sum(abs(abs(abs(abs(abs(abs(ga)))))))",
    "sum(abs(abs(abs(abs(abs(abs(abs(ga))))))))",
    "topk(3, abs(ga))",
    "bottomk by (job) (2, round(odd))",
    "limitk(3, abs(ga))",
    "topk(3, abs(ga / gb))",
    "sum by (__name__) (abs(ga))",
    "topk(3, ga or gb)",
    "topk(3, ga + gb + gc)",
    "sum by (__name__) (ga or gb)",
    "sum(ga + gb) + sum(gb or ga)",
    "sum(gb or ga) / count(ga)",
    "sum(ga or gb) + sum(rate(hh[5m]))",
    // The sign of a zero.
    "sum by (pod) (1 / clamp_min(odd, 0))",
    "max by (pod) (clamp_min(odd, 0))",
    "sum by (pod) (1 / clamp_max(odd, 0))",
    "sum by (pod) (1 / round(odd))",
    "sum by (pod) (1 / sgn(odd))",
    "sum by (pod) (1 / clamp(odd, 0, 1))",
    // Series with a type or a unit.
    "count(ga or ta)",
    "sum by (__type__) (abs(ta) or tc)",
    "sum by (__type__) (ta or tc)",
    "sum((ta or tb) + tc)",
    "sum by (job) (ta or tb)",
    "sum without (pod) (ta or tc)",
    "sum((ta > tb) or tc)",
    "sum(ta > bool tb or tc)",
    "sum((tc > ta) or tb)",
    "sum by (job) (ta unless tb)",
    "sum by (__type__) (abs(ta / tb))",
    "sum by (__type__) (abs(ta > tb))",
    "sum by (__type__) ((ta > tb) or tc)",
    "sum(ta + tb or tc)",
    "sum(tu + ga + gb)",
    "sum by (__unit__) (tu or ga)",
    "sum by (job) (tu or ga)",
    "sum by (__unit__) (abs(tu))",
    r#"label_replace(sum(abs(ga)), "__unit__", "s", "missing", ".*")"#,
    r#"label_replace(sum(abs(ga / gb)), "__unit__", "s", "missing", ".*")"#,
    r#"label_replace(sum(abs(ga) and gb), "__unit__", "s", "missing", ".*")"#,
    // Eight reads, and the text's limit on one value and over nested results.
    "sum(ga offset 0m + ga offset 1m + ga offset 2m + ga offset 3m + ga offset 4m + ga offset 5m + ga offset 6m + ga offset 7m)",
    "sum(gb offset 0m or gb offset 1m or gb offset 2m or gb offset 3m or gb offset 4m or gb offset 5m or gb offset 6m or gb offset 7m)",
    "sum(sgn(sgn(sgn(sgn(sgn(sgn(gb or ga)))))))",
    "sum(sgn(sgn(sgn(sgn(gb + ga)))) + sgn(sgn(sgn(gc))))",
    "sum(sgn(sgn(sgn(sgn(sgn(gb + ga)) + gc))))",
    "sum(sgn(sgn(sgn(sgn(sgn(gb + ga)) + sgn(gc)) or gb)))",
    "sum(sgn(sgn(sgn(sgn(sgn(ga))))))",
    "sum(sgn(sgn(sgn(sgn(sgn(sgn(ga)))))))",
    r#"sum({__name__=~"ga|gb"} or gc)"#,
    r#"sum(abs({__name__=~"ga|gb"}))"#,
    r#"sum(abs({job="j1"}))"#,
    "sum(clamp(clamp(clamp(ga, 0, 9), 1, 8), 2, 7))",
    "sum(clamp(clamp(clamp(clamp(ga, 0, 9), 1, 8), 2, 7), 3, 6))",
    "sum(clamp(clamp(clamp(clamp(clamp(ga, 0, 9), 1, 8), 2, 7), 3, 6), 4, 5))",
    "sum((hh + ga) and none)",
    "sum((hh + ga) and gb)",
    "sum((ga @ end()) + (gb @ end()) + gc)",
    "sum by (pod) ((ga @ end()) or gb @ end() or gc)",
    // Samples of 0.1, whose average has another last digit.
    "sum((avg_over_time(te[5m]) == te) or (te * 990))",
    "sum((te == avg_over_time(te[5m])) + ga + gb)",
    "sum(ceil(avg_over_time(te[5m]) * 10))",
    "sum(sgn(avg_over_time(te[5m]) - te))",
    "sum(sqrt(te - avg_over_time(te[5m])))",
    "sum(clamp_max(avg_over_time(te[5m]) + ga, 3) or gb)",
    LAST_DIGIT,
    "topk(1, abs(avg_over_time(te[5m])))",
    "bottomk by (job) (2, abs(avg_over_time(te[5m])))",
    "sum(abs(avg_over_time(te[5m])) > bool 0.1)",
    "sum(abs(avg_over_time(te[5m])) == te)",
    "limitk(3, abs(avg_over_time(te[5m])))",
    "sum(floor(delta(ga[5m])))",
    "sum(round(stddev_over_time(ga[5m])))",
    "sum(sqrt(stdvar_over_time(ga[5m])))",
    "sum(sgn(deriv(ga[5m])))",
    "sum(ceil(predict_linear(ga[5m], 60)))",
    "topk(2, abs(max_over_time(ga[5m])))",
    "sum(ceil(max_over_time(ga[5m])) > 2 or gb)",
    // Numbers that are not known beforehand, or that cannot be a bound.
    "sum(clamp_max(ga, pi()))",
    "sum(clamp_min(ga, -0.0))",
    "sum(clamp_max(ga, scalar(count(gb))))",
    "sum(round(ga, time()))",
];

/// The query whose answer ClickHouse gives with other last digits.
pub const LAST_DIGIT: &str = "sum(avg_over_time(te[5m]) or ga)";

/// The query the evaluator warns of and the database does not: the histogram is
/// in a result the rest of the expression discards.
pub const UNTOLD: &str = "sum((hh + ga) and none)";

/// The query whose answer keeps a unit the query itself puts on it.
pub const KEPT_UNIT: &str =
    r#"label_replace(sum(abs(ga) and gb), "__unit__", "s", "missing", ".*")"#;

/// Six of today's queries over the samples stored twice.
pub const STORED_TWICE: [&str; 6] = [
    "sum(irate(ca[5m]))",
    "sum(rate(ca[5m]))",
    "sum(increase(ca[5m]))",
    "sum by (pod) (irate(ca[5m]))",
    "sum by (pod) (rate(ca[5m]))",
    "sum(rate(ca[5m]) / rate(cb[5m]))",
];

/// `query`'s one operand put in `aggregate`.
pub fn aggregated(aggregate: &str, operand: &str) -> String {
    aggregate.replace("{}", operand)
}

/// Every query, once.
pub fn queries() -> Vec<String> {
    let mut queries = Vec::new();
    for function in FUNCTIONS {
        for (aggregate, operand) in OVER {
            queries.push(aggregated(aggregate, &aggregated(function, operand)));
        }
    }
    for operand in [
        "abs(ceil(ga * 0.5))",
        "-abs(ga)",
        "abs(ga) * 2 > 5",
        "abs(ga > 100)",
        "clamp_max(rate(ca[5m]) / rate(cb[5m]), 1) * 100",
        "abs(ga) / clamp_min(gb, 1)",
        "abs(ga) - on (job, pod) floor(gb)",
    ] {
        for aggregate in &AGGREGATES[..2] {
            queries.push(aggregated(aggregate, operand));
        }
    }
    for operand in LONGER {
        for aggregate in [
            "sum ({})",
            "avg by (job) ({})",
            "max by (job) ({})",
            "count ({})",
            "stddev ({})",
            "sum by (pod) ({})",
        ] {
            queries.push(aggregated(aggregate, operand));
        }
    }
    for operand in LONGER[..3]
        .iter()
        .chain(&LONGER[14..16])
        .chain(&LONGER[36..38])
    {
        for aggregate in AGGREGATES {
            queries.push(aggregated(aggregate, operand));
        }
    }
    queries.extend(ALONE.map(String::from));
    let mut seen = std::collections::HashSet::new();
    queries.retain(|query| seen.insert(query.clone()));
    queries
}

/// Which queries are read in, and why: the first of these that is part of the
/// query says it. Every other query is worked out in the database.
const READ_IN: [(&str, &str); 44] = [
    ("(__name__) (ga or gb)", "NameGrouping"),
    // A function ClickHouse has with other last digits, and bounds that are
    // not finite, the wrong way round or not known beforehand.
    ("exp(", "Function"),
    ("ln(", "Function"),
    (", 0/0)", "Function"),
    (", 1e999)", "Function"),
    (", 3, 1)", "Function"),
    ("pi()", "Function"),
    ("-0.0)", "Function"),
    ("scalar(", "Function"),
    ("time()", "Function"),
    // Members of more than two inputs or of a set operator, and nine inputs.
    ("topk(3, ga or gb)", "Operator"),
    ("topk(3, ga + gb + gc)", "Operator"),
    ("odd + odb + cd", "Operator"),
    ("or on (pod)", "Matching"),
    ("and on (job)", "Matching"),
    ("gb + on (job, pod) gc", "Matching"),
    (r#"{__name__=~"ga|gb"} or gc"#, "Selector"),
    // A type or a unit the aggregate keeps, or arithmetic takes away.
    ("(__type__) (abs(ta) or tc)", "TypeOrUnit"),
    ("(__type__) (ta or tc)", "TypeOrUnit"),
    ("(__type__) ((ta > tb) or tc)", "TypeOrUnit"),
    ("without (pod) (ta or tc)", "TypeOrUnit"),
    ("(ta or tb) + tc", "TypeOrUnit"),
    ("ta + tb or tc", "TypeOrUnit"),
    ("tu + ga + gb", "TypeOrUnit"),
    ("(__unit__) (tu or ga)", "TypeOrUnit"),
    // One more than the text has room for.
    ("sgn(sgn(sgn(sgn(sgn(sgn(ga))))))", "StatementTooLarge"),
    (
        "sgn(sgn(sgn(sgn(sgn(sgn(gb or ga))))))",
        "StatementTooLarge",
    ),
    ("3, 6), 4, 5)", "StatementTooLarge"),
    // What a last digit would decide.
    ("== te) or (te * 990)", "RangeFunction"),
    ("(te == avg_over_time(te[5m])) + ga", "RangeFunction"),
    ("ceil(avg_over_time(", "RangeFunction"),
    ("sgn(avg_over_time(", "RangeFunction"),
    ("sqrt(te - avg_over_time(", "RangeFunction"),
    ("topk(1, abs(avg_over_time(", "RangeFunction"),
    ("(2, abs(avg_over_time(", "RangeFunction"),
    ("abs(avg_over_time(te[5m])) > bool", "RangeFunction"),
    ("abs(avg_over_time(te[5m])) == te", "RangeFunction"),
    ("floor(delta(", "RangeFunction"),
    ("round(stddev_over_time(", "RangeFunction"),
    ("sqrt(stdvar_over_time(", "RangeFunction"),
    ("sgn(deriv(", "RangeFunction"),
    ("ceil(predict_linear(", "RangeFunction"),
    // In a discarded result: no series of it is read.
    (UNTOLD, ""),
    ("hh", "HistogramSamples"),
];

/// Why `query` is read in, or nothing; `histograms`: whether the window asked
/// reaches the native histograms of `hh`.
pub fn read_in(query: &str, histograms: bool) -> &'static str {
    let first = READ_IN.iter().find(|(part, _)| query.contains(part));
    let why = first.map_or("", |(_, why)| *why);
    if why == "HistogramSamples" && !histograms {
        return "";
    }
    why
}
