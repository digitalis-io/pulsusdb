//! Issue #579: the corpora and the two-engine harness the pushed
//! aggregate's live suites share — `live_metrics_pushed_rate.rs` and the
//! statement gate in `query_log_gates.rs`.
//!
//! `#[path]`-included rather than a test target of its own, so it carries
//! no test and each including file uses the part it needs.
//!
//! # `CPU_CORPUS`
//!
//! The issue's scale: 16 CPUs x 8 modes of `node_cpu_seconds_total`, one
//! scrape per 15 s, 24 h plus a 15-minute lead-in, each scrape 0-900 ms
//! late and every 97th 0-9 s late. On mode `user`:
//!
//! ```text
//!   cpu 0   a counter reset at 6 h
//!   cpu 1   a 12-minute gap at 10 h, longer than the lookback and the range
//!   cpu 2   starts from 0 at 3 h 45 m
//!   cpu 3   ends at 20 h with a stale marker
//!   cpu 4   every sample of one hour stored twice
//!   cpu 5   restarts near 0 every 30 minutes
//!   cpu 6   resets twice within 75 s
//! ```
//!
//! The values come from a fixed-seed generator, so every run seeds the
//! same corpus relative to its anchor.

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, Idempotency, QuerySettings, Row};
use pulsus_model::{ACTIVITY_BUCKET_MS, STALE_NAN_BITS};
use pulsus_promql::parser::parse;
use pulsus_read::{
    HistOrFloat, LabelCache, LabelCacheConfig, MetricQueryParams, MetricsConfig, MetricsEngine,
    QueryResult,
};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;

pub const CPU_METRIC: &str = "node_cpu_seconds_total";
pub const MODES: [&str; 8] = [
    "idle", "iowait", "irq", "nice", "softirq", "steal", "system", "user",
];
pub const SCRAPE_MS: i64 = 15_000;
/// Scrapes before the range start: 15 minutes.
pub const LEAD: i64 = 60;
/// 24 h of scrapes, the lead-in, and the one at the range end.
pub const N_SCRAPES: i64 = LEAD + 5_760 + 1;
pub const DAY_MS: i64 = 86_400_000;

/// The issue's query.
pub const ISSUE_QUERY: &str = "sum by (mode) (rate(node_cpu_seconds_total[5m])) / on() \
                               group_left count(count by (cpu)(node_cpu_seconds_total)) * 100";

/// splitmix64 — the project's fixed-seed generator for committed corpora.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^ (mixed >> 31)
    }

    /// Uniform in `[lo, hi)`.
    pub fn uniform(&mut self, lo: f64, hi: f64) -> f64 {
        let unit = (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64;
        lo + (hi - lo) * unit
    }

    /// Uniform in `[0, most]`.
    pub fn upto(&mut self, most: u64) -> i64 {
        (self.next_u64() % (most + 1)) as i64
    }

    pub fn fingerprint(&mut self) -> u128 {
        (u128::from(self.next_u64()) << 64) | u128::from(self.next_u64())
    }
}

/// One seeded series: identity, float samples `(ms, value)` and the times
/// of its histogram samples.
#[derive(Debug, Clone)]
pub struct SeedSeries {
    pub fp: u128,
    pub metric: String,
    pub labels: Vec<(String, String)>,
    pub samples: Vec<(i64, f64)>,
    pub hist: Vec<i64>,
}

/// `CPU_CORPUS`, anchored so the last scrape is at `t_end` and the 24-hour
/// range starts at `t_end - DAY_MS`.
pub fn cpu_corpus(t_end: i64) -> Vec<SeedSeries> {
    let t0 = t_end - DAY_MS;
    let mut rng = Rng::new(579);
    let mut out = Vec::new();
    for cpu in 0..16 {
        for mode in MODES {
            out.push(SeedSeries {
                fp: rng.fingerprint(),
                metric: CPU_METRIC.to_string(),
                labels: vec![
                    ("cpu".to_string(), cpu.to_string()),
                    ("mode".to_string(), mode.to_string()),
                ],
                samples: Vec::new(),
                hist: Vec::new(),
            });
        }
    }
    let stale = f64::from_bits(STALE_NAN_BITS);
    for series in &mut out {
        let kind = if series.labels[1].1 == "user" {
            match series.labels[0].1.as_str() {
                "0" => "reset",
                "1" => "gap",
                "2" => "start",
                "3" => "end",
                "4" => "dup",
                "5" => "zero",
                "6" => "multi",
                _ => "",
            }
        } else {
            ""
        };
        let mut value = if matches!(kind, "start" | "zero") {
            0.0
        } else {
            rng.uniform(1_000.0, 100_000.0)
        };
        for scrape in 0..N_SCRAPES {
            let jitter = if scrape % 97 != 0 {
                rng.upto(900)
            } else {
                rng.upto(9_000)
            };
            let ts = t0 + (scrape - LEAD) * SCRAPE_MS + jitter;
            if kind == "start" && scrape < 900 {
                continue;
            }
            if kind == "gap" && (2_400..2_448).contains(&scrape) {
                continue;
            }
            if kind == "end" && scrape > 4_860 {
                if scrape == 4_861 {
                    series.samples.push((ts, stale));
                }
                continue;
            }
            value += rng.uniform(0.0, 15.0);
            if kind == "reset" && scrape == 1_440 {
                value = rng.uniform(0.0, 3.0);
            }
            if kind == "zero" && scrape % 120 == 0 {
                value = rng.uniform(0.0, 0.5);
            }
            if kind == "multi" && (scrape == 3_600 || scrape == 3_605) {
                value = rng.uniform(0.0, 2.0);
            }
            series.samples.push((ts, value));
            if kind == "dup" && (3_000..3_240).contains(&scrape) {
                series.samples.push((ts, value));
            }
        }
    }
    out
}

pub const EDGE_METRIC: &str = "edge_counter_total";

/// T3b: four counters rising by `f64::MAX / 48` a scrape for ten minutes,
/// so a 5-minute `increase` is near `f64::MAX / 2.3` and the `sum` of four
/// overflows while `avg` switches to the incremental mean; the fourth
/// carries one NaN sample.
pub fn edge_corpus(t_end: i64) -> Vec<SeedSeries> {
    let step = f64::MAX / 48.0;
    (0..4u128)
        .map(|i| SeedSeries {
            fp: 0x5790_0000_0000_0000_0000_0000_0000_0000 | i,
            metric: EDGE_METRIC.to_string(),
            labels: vec![("series".to_string(), i.to_string())],
            samples: (0..41)
                .map(|scrape| {
                    let value = if i == 3 && scrape == 20 {
                        f64::from_bits(0x7FF8_0000_0000_0001)
                    } else {
                        (scrape as f64) * step * (1.0 + i as f64 / 64.0)
                    };
                    (t_end - (40 - scrape) * SCRAPE_MS, value)
                })
                .collect(),
            hist: Vec::new(),
        })
        .collect()
}

pub const MIXED_METRIC: &str = "mixed_counter_total";
pub const HIST_ONLY_METRIC: &str = "hist_only_total";

/// T6: (a) three float counters, one of which also holds ONE histogram
/// sample; (b) two series holding only histogram samples, 41 of them
/// 15 s apart, so every 5-minute window holds 20.
pub fn histogram_corpora(t_end: i64) -> Vec<SeedSeries> {
    let mut out = Vec::new();
    for i in 0..3u128 {
        out.push(SeedSeries {
            fp: 0x5791_0000_0000_0000_0000_0000_0000_0000 | i,
            metric: MIXED_METRIC.to_string(),
            labels: vec![("series".to_string(), i.to_string())],
            samples: (0..41)
                .map(|k| (t_end - (40 - k) * SCRAPE_MS, (k * 10) as f64 + i as f64))
                .collect(),
            hist: if i == 1 {
                vec![t_end - 20 * SCRAPE_MS + 7_000]
            } else {
                Vec::new()
            },
        });
    }
    for i in 0..2u128 {
        out.push(SeedSeries {
            fp: 0x5792_0000_0000_0000_0000_0000_0000_0000 | i,
            metric: HIST_ONLY_METRIC.to_string(),
            labels: vec![("series".to_string(), i.to_string())],
            samples: Vec::new(),
            hist: (0..41).map(|k| t_end - (40 - k) * SCRAPE_MS).collect(),
        });
    }
    out
}

// ------------------------------------------------ issue #579 part 3

/// The metric of the scale corpus.
pub const SCALE_METRIC: &str = "cpu_seconds";

/// The series ID of the scale corpus's one histogram series.
pub const SCALE_HIST_FP: u128 = 0x5793_0000_0000_0000_0000_0000_0000_0001;

/// Part 3's corpus (plan section 4) at `series_count` series, with 20 one-minute
/// samples a series ending a minute before `t_end` rather than 260
/// fifteen-second ones: `cpu_seconds` with `cpu`, `instance` and `mode`
/// (8 values) labels, every 97th series reset half-way. `hist` adds one
/// more series of the same metric holding only histogram samples, one a
/// minute.
pub fn scale_corpus_sql(t_end: i64, series_count: u64, hist: bool) -> Vec<String> {
    let mut out = vec![
        format!("CREATE TABLE p3_anchor ENGINE = Memory AS SELECT toInt64({t_end}) AS t_end"),
        format!(
            "CREATE TABLE p3_series ENGINE = Memory AS \
             SELECT s, 'cpu_seconds' AS metric_name, \
                    concat('{{\"cpu\":\"', toString(intDiv(s, 8) % 16), '\",\"instance\":\"host-', \
                           toString(intDiv(s, 128)), ':9100\",\"mode\":\"', \
                           ['idle', 'iowait', 'irq', 'nice', 'softirq', 'steal', 'system', 'user'][s % 8 + 1], \
                           '\"}}') AS labels, \
                    concat(metric_name, unhex('FF'), 'cpu', unhex('FF'), toString(intDiv(s, 8) % 16), unhex('FF'), \
                           'instance', unhex('FF'), 'host-', toString(intDiv(s, 128)), ':9100', unhex('FF'), \
                           'mode', unhex('FF'), \
                           ['idle', 'iowait', 'irq', 'nice', 'softirq', 'steal', 'system', 'user'][s % 8 + 1], \
                           unhex('FF')) AS buf, \
                    bitOr(bitShiftLeft(toUInt128(bitShiftRight(cityHash64(metric_name), 32)), 96), \
                          bitAnd(bitOr(bitShiftLeft(toUInt128(cityHash64(buf)), 64), toUInt128(xxHash64(buf))), \
                                 toUInt128('79228162514264337593543950335'))) AS fingerprint \
             FROM numbers({series_count}) AS n \
             ARRAY JOIN [toUInt32(n.number)] AS s"
        ),
        "INSERT INTO metric_landing (received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
         SELECT toUnixTimestamp64Milli(now64(3)), 2, metric_name, fingerprint, \
                (SELECT t_end FROM p3_anchor) - h * 3600000, labels, 0 \
         FROM p3_series ARRAY JOIN [0, 1] AS h"
            .to_string(),
        "INSERT INTO metric_samples (fingerprint, unix_milli, value) \
         SELECT fingerprint, \
                (SELECT t_end FROM p3_anchor) - 1200000 + k * 60000 + cityHash64(s, k) % 900, \
                if(s % 97 = 0 AND k >= 10, toFloat64(k - 10) * 0.25, toFloat64(k) * (1 + s % 7) * 0.25 + s) \
         FROM p3_series ARRAY JOIN range(20) AS k"
            .to_string(),
    ];
    if hist {
        out.push(format!(
            "INSERT INTO metric_landing (received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             SELECT toUnixTimestamp64Milli(now64(3)), 2, 'cpu_seconds', toUInt128('{SCALE_HIST_FP}'), \
                    (SELECT t_end FROM p3_anchor) - h * 3600000, \
                    '{{\"cpu\":\"h\",\"instance\":\"host-h:9100\",\"mode\":\"idle\"}}', 0 \
             FROM numbers(1) ARRAY JOIN [0, 1] AS h"
        ));
        out.push(format!(
            "INSERT INTO metric_hist_samples (fingerprint, unix_milli, schema, zero_threshold, zero_count, \
                                              count, sum, pos_span_offsets, pos_span_lengths, pos_bucket_deltas, \
                                              neg_span_offsets, neg_span_lengths, neg_bucket_deltas, custom_values) \
             SELECT toUInt128('{SCALE_HIST_FP}'), (SELECT t_end FROM p3_anchor) - 1200000 + k * 60000, \
                    0, 0., 0, 4 + k, 5. + toFloat64(k), [0], [3], [1, 1, -1], [], [], [], [] \
             FROM numbers(20) ARRAY JOIN [number] AS k"
        ));
    }
    for table in ["metric_labels", "metric_series", "metric_samples"] {
        out.push(format!("OPTIMIZE TABLE {table} FINAL"));
    }
    out
}

pub const SAMPLE_EDGE_METRIC: &str = "sample_edge_total";

/// T10: 300 counters scraped every 5 to 75 s over the 40 minutes before
/// `t_end`, in four groups (`grp`): a single-sample series, positive and
/// negative infinities, NaN samples, stale markers, negative and `-0.`
/// values and resets. The second vector is every third series's samples
/// again, to be written by a second insert: exact repeats in another
/// part.
pub fn sample_edge_corpus(t_end: i64) -> (Vec<SeedSeries>, Vec<SeedSeries>) {
    let mut rng = Rng::new(5_793);
    let stale = f64::from_bits(STALE_NAN_BITS);
    let mut out = Vec::new();
    for i in 0..300i64 {
        let interval = 5_000 + (i % 15) * 5_000;
        let mut samples = Vec::new();
        let mut level = if i % 11 == 3 {
            -rng.uniform(1.0, 50.0)
        } else {
            rng.uniform(0.0, 1_000.0)
        };
        let mut ts = t_end - 2_400_000 + rng.upto(interval as u64);
        let mut scrape = 0i64;
        while ts <= t_end {
            let value = match (i % 10, scrape % 23) {
                (1, 7) => f64::INFINITY,
                (2, 9) => f64::NEG_INFINITY,
                (3, 5) => f64::from_bits(0x7FF8_0000_0000_0000 | (i as u64 + 1)),
                (4, 11) => stale,
                (5, 13) => -0.0,
                (6, 4) => {
                    level = rng.uniform(0.0, 2.0);
                    level
                }
                _ => {
                    level += rng.uniform(0.0, 20.0);
                    level
                }
            };
            samples.push((ts, value));
            if i == 0 {
                break;
            }
            ts += interval - interval / 10 + rng.upto((interval / 5) as u64);
            scrape += 1;
        }
        out.push(SeedSeries {
            fp: 0x5794_0000_0000_0000_0000_0000_0000_0000 | i as u128,
            metric: SAMPLE_EDGE_METRIC.to_string(),
            labels: vec![
                ("grp".to_string(), (i % 4).to_string()),
                ("series".to_string(), i.to_string()),
            ],
            samples,
            hist: Vec::new(),
        });
    }
    let repeats = out
        .iter()
        .filter(|s| (s.fp & 0xFFFF) % 3 == 0)
        .cloned()
        .collect();
    (out, repeats)
}

pub const EQUAL_TIME_METRIC: &str = "equal_time_total";

/// T11: six counters scraped every 15 s over the 25 minutes before
/// `t_end`, rising by 10 a scrape, and at every fourth scrape a second
/// sample at the same millisecond 0.5 higher. The two vectors are the two
/// inserts: an even series's first insert holds the lower value of each
/// pair and its second the higher, an odd series's the other way round.
pub fn equal_time_corpus(t_end: i64) -> (Vec<SeedSeries>, Vec<SeedSeries>) {
    let mut first = Vec::new();
    let mut second = Vec::new();
    for i in 0..6u128 {
        let mut first_samples = Vec::new();
        let mut second_samples = Vec::new();
        for scrape in 0..100i64 {
            let ts = t_end - 1_500_000 + scrape * SCRAPE_MS + (i as i64) * 37;
            let value = (scrape * 10) as f64 + i as f64;
            if scrape % 4 == 0 {
                let (lo, hi) = ((ts, value), (ts, value + 0.5));
                if i % 2 == 0 {
                    first_samples.push(lo);
                    second_samples.push(hi);
                } else {
                    first_samples.push(hi);
                    second_samples.push(lo);
                }
            } else {
                first_samples.push((ts, value));
            }
        }
        let series = |samples| SeedSeries {
            fp: 0x5795_0000_0000_0000_0000_0000_0000_0000 | i,
            metric: EQUAL_TIME_METRIC.to_string(),
            labels: vec![("series".to_string(), i.to_string())],
            samples,
            hist: Vec::new(),
        };
        first.push(series(first_samples));
        second.push(series(second_samples));
    }
    (first, second)
}

// ------------------------------------------------ issue #913 part 5

pub const WINDOW_EDGE_METRIC: &str = "edge_total";

/// L2: ten counters (`s`) over the two hours to `t_end`, whose samples
/// sit on and beside the step ends and window starts. `k` counts from 0
/// at `t_end - 2 h`:
///
/// ```text
///   s 0   every 15 s, 1.5k; every sample written again by the second insert
///   s 1   every 15 s, k; every 4th also k + 0.5 at the same millisecond,
///         written by the second insert
///   s 2   every 15 s, k mod 3
///   s 3   every 15 s, 2k; NaN every 11th
///   s 4   one sample, 5, at t_end - 30 min
///   s 5   every 30 s, k: on every step end and window start that is a
///         multiple of 30 s
///   s 6   at 7 s·k + (7919k mod 3000) ms, k; none in every third
///         7-minute block
///   s 7   every 15 s, -0.5k; -0. every 5th
///   s 8   every 15 s, k; +Inf at k = 200
///   s 9   every 60 s, 3k; a stale marker 1 ms after the 71st
///   s 10  every 15 s, k, through the hour that starts 2 h before
///         `t_end`'s hour: active in that hour only
///   s 11  the same through the next hour: active in that hour only
/// ```
///
/// The two vectors are the two inserts.
/// The first of [`window_edge_corpus`]'s two adjacent hours: the hour
/// that starts 2 h before `t_end`'s hour.
pub fn window_edge_hours(t_end: i64) -> i64 {
    t_end.div_euclid(ACTIVITY_BUCKET_MS) * ACTIVITY_BUCKET_MS - 2 * ACTIVITY_BUCKET_MS
}

pub fn window_edge_corpus(t_end: i64) -> (Vec<SeedSeries>, Vec<SeedSeries>) {
    let lo = t_end - 7_200_000;
    let stale = f64::from_bits(STALE_NAN_BITS);
    let mut first: Vec<Vec<(i64, f64)>> = vec![Vec::new(); 12];
    let mut second: Vec<Vec<(i64, f64)>> = vec![Vec::new(); 12];
    for scrape in 0..=7_200_000 / SCRAPE_MS {
        let ts = lo + scrape * SCRAPE_MS;
        let kf = scrape as f64;
        first[0].push((ts, 1.5 * kf));
        second[0].push((ts, 1.5 * kf));
        first[1].push((ts, kf));
        if scrape % 4 == 0 {
            second[1].push((ts, kf + 0.5));
        }
        first[2].push((ts, (scrape % 3) as f64));
        first[3].push((ts, if scrape % 11 == 0 { f64::NAN } else { 2.0 * kf }));
        first[7].push((ts, if scrape % 5 == 0 { -0.0 } else { -0.5 * kf }));
        first[8].push((ts, if scrape == 200 { f64::INFINITY } else { kf }));
    }
    first[4].push((t_end - 1_800_000, 5.0));
    for k in 0..=7_200_000 / 30_000 {
        first[5].push((lo + k * 30_000, k as f64));
    }
    for k in 0..=7_200_000 / 7_000 {
        let ts = lo + k * 7_000 + (7_919 * k) % 3_000;
        if (k / 60) % 3 != 2 && ts <= t_end {
            first[6].push((ts, k as f64));
        }
    }
    for minute in 0..=7_200_000 / 60_000 {
        let ts = lo + minute * 60_000;
        first[9].push((ts, 3.0 * minute as f64));
        if minute == 70 {
            first[9].push((ts + 1, stale));
        }
    }
    let h0 = window_edge_hours(t_end);
    for (i, from) in [(10, h0), (11, h0 + ACTIVITY_BUCKET_MS)] {
        for k in 0..ACTIVITY_BUCKET_MS / SCRAPE_MS {
            first[i].push((from + k * SCRAPE_MS, k as f64));
        }
    }
    let series = |i: usize, samples: Vec<(i64, f64)>| SeedSeries {
        fp: 0x5796_0000_0000_0000_0000_0000_0000_0000 | i as u128,
        metric: WINDOW_EDGE_METRIC.to_string(),
        labels: vec![("s".to_string(), i.to_string())],
        samples,
        hist: Vec::new(),
    };
    let first = first
        .into_iter()
        .enumerate()
        .map(|(i, v)| series(i, v))
        .collect();
    let second = second
        .into_iter()
        .enumerate()
        .filter(|(_, v)| !v.is_empty())
        .map(|(i, v)| series(i, v))
        .collect();
    (first, second)
}

pub const GAUGE_METRIC: &str = "gauge_level";

/// Issue #989 step P7a: eight gauges (`s`) of ordinary readings over the two
/// hours to `t_end`: fractions, fractions around zero, fractions on a large
/// level, a constant, a slow ramp, whole numbers, irregular times, and runs of
/// one value.
pub fn gauge_corpus(t_end: i64) -> Vec<SeedSeries> {
    let mut rng = Rng::new(9_897);
    let lo = t_end - 7_200_000;
    let mut readings: Vec<Vec<(i64, f64)>> = vec![Vec::new(); 8];
    for scrape in 0..=7_200_000 / SCRAPE_MS {
        let at = lo + scrape * SCRAPE_MS;
        readings[0].push((at, rng.uniform(0.0, 1.0)));
        readings[1].push((at, rng.uniform(-1_000.0, 1_000.0)));
        readings[2].push((at, 6.4e9 + rng.uniform(0.0, 1.0e8)));
        readings[3].push((at, 0.1));
        readings[4].push((at, 100.0 + 0.1 * scrape as f64));
        readings[5].push((at, rng.upto(10) as f64));
        readings[6].push((at - rng.upto(14_000), rng.uniform(0.0, 50.0)));
        readings[7].push((at, (scrape / 9) as f64 * 0.3));
    }
    readings
        .into_iter()
        .enumerate()
        .map(|(i, samples)| SeedSeries {
            fp: 0x5797_0000_0000_0000_0000_0000_0000_0000 | i as u128,
            metric: GAUGE_METRIC.to_string(),
            labels: vec![
                ("grp".to_string(), (i % 3).to_string()),
                ("s".to_string(), i.to_string()),
            ],
            samples,
            hist: Vec::new(),
        })
        .collect()
}

/// Inserts `fx`'s float samples alone, as one more part.
pub async fn seed_samples(client: &ChClient, fx: &[SeedSeries]) {
    let samples: Vec<SeedSampleRow> = fx
        .iter()
        .flat_map(|series| {
            series.samples.iter().map(move |(at, value)| SeedSampleRow {
                org_id: String::new(),
                fingerprint: series.fp,
                unix_milli: *at,
                value: *value,
            })
        })
        .collect();
    client
        .insert_block("metric_samples", &samples)
        .await
        .expect("seed metric_samples");
}

/// Inserts one activity row per series of `fx` for each of `days` with the
/// hour bits `hours`, as one more part. Two inserts of one day must differ
/// in `hours`: the table drops a block identical to one it already holds.
pub async fn seed_activity(client: &ChClient, fx: &[SeedSeries], days: &[u16], hours: u32) {
    let rows: Vec<SeedActivityRow> = days
        .iter()
        .flat_map(|day| {
            fx.iter().map(move |series| SeedActivityRow {
                org_id: String::new(),
                day: *day,
                fingerprint: series.fp,
                metric_name: series.metric.clone(),
                hours,
            })
        })
        .collect();
    client
        .insert_block("metric_series", &rows)
        .await
        .expect("seed metric_series");
}

// ------------------------------------------------------------- seeding

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct SeedSampleRow {
    org_id: String,
    fingerprint: u128,
    unix_milli: i64,
    value: f64,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct SeedHistRow {
    org_id: String,
    fingerprint: u128,
    unix_milli: i64,
    schema: i8,
    zero_threshold: f64,
    zero_count: u64,
    count: u64,
    sum: f64,
    pos_span_offsets: Vec<i32>,
    pos_span_lengths: Vec<u32>,
    pos_bucket_deltas: Vec<i64>,
    neg_span_offsets: Vec<i32>,
    neg_span_lengths: Vec<u32>,
    neg_bucket_deltas: Vec<i64>,
    custom_values: Vec<f64>,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct SeedActivityRow {
    org_id: String,
    day: u16,
    fingerprint: u128,
    metric_name: String,
    hours: u32,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct SeedLabelRow {
    org_id: String,
    metric_name: String,
    fingerprint: u128,
    labels: String,
    first_seen: i64,
    last_seen: i64,
}

/// Seeds `fx` the way the write path's views fill the tables: one activity
/// row per series and UTC day, one label row per series, the label index
/// rows, then the samples.
///
/// As the writer registers them: each series' hours are the hours it has a
/// float or histogram sample in, each day's row the union of that day's
/// hour bits, and its label rows' `first_seen` and `last_seen` the first
/// and last of those hours. A series with no sample registers nothing.
pub async fn seed(client: &ChClient, fx: &[SeedSeries]) {
    let hours_of = |series: &SeedSeries| -> std::collections::BTreeSet<i64> {
        series
            .samples
            .iter()
            .map(|(t, _)| *t)
            .chain(series.hist.iter().copied())
            .map(|t| t.div_euclid(ACTIVITY_BUCKET_MS) * ACTIVITY_BUCKET_MS)
            .collect()
    };
    let activity: Vec<SeedActivityRow> = fx
        .iter()
        .flat_map(|series| {
            let mut days: BTreeMap<u16, u32> = BTreeMap::new();
            for t in hours_of(series) {
                *days.entry(t.div_euclid(DAY_MS) as u16).or_default() |=
                    1u32 << (t.rem_euclid(DAY_MS) / ACTIVITY_BUCKET_MS);
            }
            days.into_iter().map(|(day, hours)| SeedActivityRow {
                org_id: String::new(),
                day,
                fingerprint: series.fp,
                metric_name: series.metric.clone(),
                hours,
            })
        })
        .collect();
    let labels: Vec<SeedLabelRow> = fx
        .iter()
        .filter_map(|series| {
            let hours = hours_of(series);
            let (first, last) = (*hours.first()?, *hours.last()?);
            let map: BTreeMap<&str, &str> = series
                .labels
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            Some(SeedLabelRow {
                org_id: String::new(),
                metric_name: series.metric.clone(),
                fingerprint: series.fp,
                labels: serde_json::to_string(&map).expect("labels json"),
                first_seen: first,
                last_seen: last,
            })
        })
        .collect();
    client
        .insert_block("metric_series", &activity)
        .await
        .expect("seed metric_series");
    client
        .insert_block("metric_labels", &labels)
        .await
        .expect("seed metric_labels");
    // Issue #635: the label index, as its two views derive it from the
    // same kind-2 row — a selector with no metric name and no `__name__`
    // matcher resolves through it.
    for sql in [
        "INSERT INTO metric_label_index (key, value, fingerprint, last_seen) \
         SELECT kv.1, kv.2, fingerprint, last_seen FROM metric_labels \
         ARRAY JOIN JSONExtractKeysAndValues(labels, 'String') AS kv",
        "INSERT INTO metric_label_values (key, value, last_seen) \
         SELECT kv.1, kv.2, max(last_seen) FROM metric_labels \
         ARRAY JOIN JSONExtractKeysAndValues(labels, 'String') AS kv GROUP BY kv.1, kv.2",
    ] {
        client
            .execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
            .await
            .unwrap_or_else(|e| panic!("seed the label index: {e}"));
    }
    let samples: Vec<SeedSampleRow> = fx
        .iter()
        .flat_map(|series| {
            series.samples.iter().map(move |(at, value)| SeedSampleRow {
                org_id: String::new(),
                fingerprint: series.fp,
                unix_milli: *at,
                value: *value,
            })
        })
        .collect();
    for block in samples.chunks(100_000) {
        client
            .insert_block("metric_samples", block)
            .await
            .expect("seed metric_samples");
    }
    let hist: Vec<SeedHistRow> = fx
        .iter()
        .flat_map(|series| {
            series.hist.iter().map(move |at| SeedHistRow {
                org_id: String::new(),
                fingerprint: series.fp,
                unix_milli: *at,
                schema: 0,
                zero_threshold: 0.0,
                zero_count: 0,
                count: 4,
                sum: 5.0,
                pos_span_offsets: vec![0],
                pos_span_lengths: vec![3],
                pos_bucket_deltas: vec![1, 1, -1],
                neg_span_offsets: vec![],
                neg_span_lengths: vec![],
                neg_bucket_deltas: vec![],
                custom_values: vec![],
            })
        })
        .collect();
    if !hist.is_empty() {
        client
            .insert_block("metric_hist_samples", &hist)
            .await
            .expect("seed metric_hist_samples");
    }
}

// ------------------------------------------------------------ the harness

pub fn test_config(database: &str) -> ChConnConfig {
    ChConnConfig {
        server: std::env::var("PULSUS_TEST_CH_HOST").unwrap_or_else(|_| "localhost".to_string()),
        http_port: std::env::var("PULSUS_TEST_CH_HTTP_PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(19123),
        database: database.to_string(),
        proto: ChProto::Http,
        pool_size: 8,
        query_timeout: Duration::from_secs(300),
        ..ChConnConfig::default()
    }
}

pub fn cache_config(db: &str) -> LabelCacheConfig {
    LabelCacheConfig {
        landing_table: "metric_landing".to_string(),
        feed_overlap_ms: 300_000,
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        db: db.to_string(),
        series_table: "metric_series".to_string(),
        labels_table: "metric_labels".to_string(),
        // Wider than the 24-hour range plus its range and lookback, so
        // the selectors resolve from the cache.
        window_ms: 3 * DAY_MS,
        cache_max_series: 50_000,
        ttl: Duration::from_secs(3_600),
        staleness_multiplier: 3,
    }
}

pub fn engine_config(db: &str) -> MetricsConfig {
    MetricsConfig {
        max_replica_delay_secs: 5,
        skip_unavailable_shards: false,
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        db: db.to_string(),
        samples_table: "metric_samples".to_string(),
        hist_samples_table: "metric_hist_samples".to_string(),
        series_table: "metric_series".to_string(),
        labels_table: "metric_labels".to_string(),
        label_index_table: "metric_label_index".to_string(),
        label_values_table: "metric_label_values".to_string(),
        exemplars_table: "metric_exemplars".to_string(),
        metadata_table: "metric_metadata".to_string(),
        experimental_functions: false,
        max_metric_fanout: 1_000,
        max_cache_scan: 200_000,
        cache_max_series: 50_000,
        max_info_series: 100_000,
        max_samples: 50_000_000,
        distributed: false,
    }
}

pub async fn drop_database(client: &ChClient, db: &str) {
    client
        .execute(
            &format!("DROP DATABASE IF EXISTS {db}"),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("drop test database");
}

pub fn now_ms() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_millis(),
    )
    .expect("now fits in i64")
}

/// One answer in a form two routes can be compared in: every series as
/// one line, labels sorted, floats as their bits so NaN equals NaN and
/// `-0.0` is not `0.0`, histograms by their `Debug` text; the lines
/// sorted.
pub fn canonical(result: &QueryResult) -> Vec<String> {
    let mut out = canonical_ordered(result);
    out.sort();
    out
}

/// [`canonical`]'s lines in the engine's own series order (issue #904
/// part 5).
pub fn canonical_ordered(result: &QueryResult) -> Vec<String> {
    fn labels(given: &[(String, String)]) -> String {
        let mut sorted = given.to_vec();
        sorted.sort();
        format!("{sorted:?}")
    }
    fn hof(value: &HistOrFloat) -> String {
        match value {
            HistOrFloat::Float(f) => format!("{:016x}", f.to_bits()),
            HistOrFloat::Hist(h) => format!("{h:?}"),
        }
    }
    let out: Vec<String> = match result {
        QueryResult::Vector(v) => v
            .iter()
            .map(|s| format!("{} {:016x}", labels(&s.labels), s.value.to_bits()))
            .collect(),
        QueryResult::Matrix(matrix) => matrix
            .iter()
            .map(|series| {
                let pts: Vec<String> = series
                    .points
                    .iter()
                    .map(|(t, v)| format!("{t}:{:016x}", v.to_bits()))
                    .collect();
                format!("{} {}", labels(&series.labels), pts.join(","))
            })
            .collect(),
        QueryResult::VectorHist(v) => v
            .iter()
            .map(|s| format!("{} {}", labels(&s.labels), hof(&s.value)))
            .collect(),
        QueryResult::MatrixHist(matrix) => matrix
            .iter()
            .map(|series| {
                let pts: Vec<String> = series
                    .points
                    .iter()
                    .map(|(t, v)| format!("{t}:{}", hof(v)))
                    .collect();
                format!("{} {}", labels(&series.labels), pts.join(","))
            })
            .collect(),
        QueryResult::Scalar(f) => vec![format!("scalar {:016x}", f.to_bits())],
        other => panic!("unexpected result shape: {other:?}"),
    };
    out
}

fn annotation_lines(annotations: pulsus_promql::Annotations) -> Vec<String> {
    let (mut warnings, mut infos) = annotations.base_messages();
    warnings.append(&mut infos);
    warnings.sort();
    warnings
}

/// One route's answer: the result, its annotations, and its explain
/// stages as `(name, sql)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Routed {
    pub answer: Vec<String>,
    pub annotations: Vec<String>,
    pub stages: Vec<(String, String)>,
}

pub struct Harness {
    pub bootstrap: ChClient,
    pub admin: ChClient,
    pub db: String,
    pub cache: Arc<LabelCache>,
    pub pushed: MetricsEngine,
    pub unpushed: MetricsEngine,
    /// The last scrape and the range end, minute-aligned.
    pub end_ms: i64,
}

/// Creates `db`, seeds `fx` at the anchor `end_ms`, warms one label cache and
/// builds two engines over it, the push on and off.
pub async fn harness(db: &str, end_ms: i64, fx: &[SeedSeries]) -> Harness {
    let (bootstrap, client) = fresh_database(db).await;
    seed(&client, fx).await;
    engines(bootstrap, client, db, end_ms).await
}

/// Issue #579 part 3: [`harness`] over a corpus written by SQL statements,
/// run in order in the fresh database.
pub async fn harness_sql(db: &str, end_ms: i64, statements: &[String]) -> Harness {
    let (bootstrap, client) = fresh_database(db).await;
    execute_all(&client, statements).await;
    engines(bootstrap, client, db, end_ms).await
}

/// Runs `statements` in order, failing the test on the first error.
pub async fn execute_all(client: &ChClient, statements: &[String]) {
    for sql in statements {
        client
            .execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// Drops and recreates `db`: the bootstrap client and one over `db`.
pub async fn fresh_database(db: &str) -> (ChClient, ChClient) {
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    drop_database(&bootstrap, db).await;
    run_init(&bootstrap, &RenderCtx::for_tests(db, 7))
        .await
        .expect("run_init");
    let client = ChClient::new(test_config(db)).await.expect("connect");
    (bootstrap, client)
}

/// The label cache, refreshed once, and the two engines over it.
async fn engines(bootstrap: ChClient, client: ChClient, db: &str, end_ms: i64) -> Harness {
    let cache = Arc::new(LabelCache::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        cache_config(db),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());
    // The range functions still read in beside a pushed one are experimental.
    let config = || MetricsConfig {
        experimental_functions: true,
        ..engine_config(db)
    };
    let pushed = MetricsEngine::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        Arc::clone(&cache),
        config(),
    );
    let unpushed = MetricsEngine::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        Arc::clone(&cache),
        config(),
    )
    .without_push();
    Harness {
        bootstrap,
        admin: client,
        db: db.to_string(),
        cache,
        pushed,
        unpushed,
        end_ms,
    }
}

/// An anchor fixed whatever the clock reads within the day: 12:30 UTC
/// yesterday, 30 minutes into a completed hour inside one completed UTC
/// day, so a test's hours, and the hours either side of them, are known.
pub fn fixed_anchor() -> i64 {
    let today = now_ms().div_euclid(DAY_MS) * DAY_MS;
    today - DAY_MS + 12 * 3_600_000 + 30 * 60_000
}

/// The minute-aligned anchor every corpus here is seeded against.
pub fn anchor() -> i64 {
    (now_ms() / 60_000) * 60_000
}

impl Harness {
    /// The 24-hour range ending at the anchor.
    pub fn day(&self, step_ms: i64) -> MetricQueryParams {
        MetricQueryParams {
            start_ms: self.end_ms - DAY_MS,
            end_ms: self.end_ms,
            step_ms,
            peer_view: None,
        }
    }

    /// The ten minutes ending at the anchor.
    pub fn ten_minutes(&self, step_ms: i64) -> MetricQueryParams {
        MetricQueryParams {
            start_ms: self.end_ms - 600_000,
            end_ms: self.end_ms,
            step_ms,
            peer_view: None,
        }
    }

    pub fn instant(&self) -> MetricQueryParams {
        MetricQueryParams {
            start_ms: self.end_ms,
            end_ms: self.end_ms,
            step_ms: 0,
            peer_view: None,
        }
    }

    pub async fn run(engine: &MetricsEngine, query: &str, params: &MetricQueryParams) -> Routed {
        let expr = parse(query).expect("parse");
        let (result, annotations, explain) = engine
            .query_explained(&no_tenant(), &expr, params)
            .await
            .unwrap_or_else(|err| panic!("{query}: {err:?}"));
        Routed {
            answer: canonical(&result),
            annotations: annotation_lines(annotations),
            stages: explain
                .stages
                .into_iter()
                .map(|s| (s.name.to_string(), s.sql))
                .collect(),
        }
    }

    /// Issue #904 part 5: `query`'s answer in the engine's own series
    /// order, and its annotations.
    pub async fn run_ordered(
        engine: &MetricsEngine,
        query: &str,
        params: &MetricQueryParams,
    ) -> (Vec<String>, Vec<String>) {
        let expr = parse(query).expect("parse");
        let (result, annotations) = engine
            .query(&no_tenant(), &expr, params)
            .await
            .unwrap_or_else(|err| panic!("{query}: {err:?}"));
        (canonical_ordered(&result), annotation_lines(annotations))
    }

    /// Both routes, pushed first.
    pub async fn both(&self, query: &str, params: &MetricQueryParams) -> (Routed, Routed) {
        (
            Self::run(&self.pushed, query, params).await,
            Self::run(&self.unpushed, query, params).await,
        )
    }

    /// Asserts both routes answer identically and returns the pushed one.
    pub async fn agree(&self, query: &str, params: &MetricQueryParams) -> Routed {
        let (pushed, unpushed) = self.both(query, params).await;
        assert_eq!(
            pushed.answer, unpushed.answer,
            "{query} at step {}: the pushed answer differs from the unpushed one",
            params.step_ms
        );
        assert_eq!(
            pushed.annotations, unpushed.annotations,
            "{query} at step {}: the annotations differ",
            params.step_ms
        );
        pushed
    }

    pub async fn finish(self) {
        drop_database(&self.bootstrap, &self.db).await;
    }
}

/// The pushed route's statements for one node: every `pushed_aggregate`
/// stage that carries a statement rather than a decline.
pub fn pushed_statements(routed: &Routed) -> Vec<&str> {
    routed
        .stages
        .iter()
        .filter(|(name, sql)| name == "pushed_aggregate" && sql.starts_with("WITH "))
        .map(|(_, sql)| sql.as_str())
        .collect()
}

/// The pushed route's declines, as the text after `declined: `.
pub fn pushed_declines(routed: &Routed) -> Vec<&str> {
    routed
        .stages
        .iter()
        .filter(|(name, _)| name == "pushed_aggregate")
        .filter_map(|(_, sql)| sql.strip_prefix("declined: "))
        .collect()
}

// ---------------------------------------------------- the server's record

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct NowRow {
    #[serde(rename = "t")]
    clock: String,
}

/// The server's clock, as the lower bound of a [`statements_since`] read.
pub async fn server_marker(admin: &ChClient) -> String {
    use futures::StreamExt;
    let mut stream = admin
        .query_stream::<NowRow>("SELECT toString(now64(6)) AS t", &QuerySettings::new())
        .await
        .expect("read the server clock");
    let mut out = String::new();
    while let Some(row) = stream.next().await {
        out = row.expect("decode").clock;
    }
    assert!(!out.is_empty());
    out
}

/// One finished statement from `system.query_log`.
#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct LoggedStatement {
    pub query: String,
    pub result_rows: u64,
    /// When the server started it, in microseconds since the epoch.
    pub start_us: u64,
    /// When the server finished it, in microseconds since the epoch.
    pub end_us: u64,
}

/// Every finished `SELECT` run in `db` since `marker`, oldest first.
///
/// The server can answer a statement before its `QueryFinish` row is
/// queued for the log, so a single flush can miss the last statement to
/// end. The read is repeated until two consecutive polls agree.
pub async fn statements_since(admin: &ChClient, db: &str, marker: &str) -> Vec<LoggedStatement> {
    use futures::StreamExt;
    let sql = format!(
        "SELECT query, toUInt64(result_rows) AS result_rows, \
                toUInt64(toUnixTimestamp64Micro(query_start_time_microseconds)) AS start_us, \
                toUInt64(toUnixTimestamp64Micro(event_time_microseconds)) AS end_us \
         FROM system.query_log \
         WHERE current_database = '{db}' AND type = 'QueryFinish' AND query_kind = 'Select' \
           AND query_start_time_microseconds >= toDateTime64('{marker}', 6) \
           AND query NOT LIKE '%system.query_log%' AND query NOT LIKE '%now64(6)%' \
         ORDER BY query_start_time_microseconds"
    );
    let mut previous: Option<usize> = None;
    for _ in 0..30 {
        admin
            .execute(
                "SYSTEM FLUSH LOGS",
                &QuerySettings::new(),
                Idempotency::Idempotent,
            )
            .await
            .expect("flush logs");
        let mut stream = admin
            .query_stream::<LoggedStatement>(&sql, &QuerySettings::new())
            .await
            .expect("read the query log");
        let mut out = Vec::new();
        while let Some(row) = stream.next().await {
            out.push(row.expect("decode"));
        }
        drop(stream);
        if previous == Some(out.len()) {
            return out;
        }
        previous = Some(out.len());
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("the query log never settled for {db}");
}

/// The single-tenant deployment's tenant: no `X-Scope-OrgID`.
#[allow(dead_code)]
fn no_tenant() -> pulsus_model::Tenant {
    pulsus_model::Tenant::from_header(None, false).expect("no header is the empty tenant")
}
