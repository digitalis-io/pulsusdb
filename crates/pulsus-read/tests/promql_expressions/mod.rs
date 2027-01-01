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

/// Six of today's queries over the samples stored twice.
pub const STORED_TWICE: [&str; 6] = [
    "sum(irate(ca[5m]))",
    "sum(rate(ca[5m]))",
    "sum(increase(ca[5m]))",
    "sum by (pod) (irate(ca[5m]))",
    "sum by (pod) (rate(ca[5m]))",
    "sum(rate(ca[5m]) / rate(cb[5m]))",
];
