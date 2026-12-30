//! Issue #917: the answer test set of `live_metrics_answers.rs`, shared
//! with the memory route's suite through `#[path]`. Moved without change
//! of content; the items are public so both includers read them.

#![allow(dead_code)]

use pulsus_model::STALE_NAN_BITS;

/// One fixture series: its identity and its samples, as literals.
#[derive(Debug, Clone)]
pub struct FixtureSeries {
    pub fp: u64,
    pub metric: &'static str,
    pub labels: Vec<(String, String)>,
    /// `(unix_milli, value bits)` — bits so a NaN payload is a literal.
    pub samples: Vec<(i64, u64)>,
    /// Timestamps carrying the one fixed native-histogram sample shape.
    /// Present only to force the dual-read merge path; its CONTENT never
    /// reaches an asserted answer (min/max ignore histogram members).
    pub hist_samples: Vec<i64>,
}

pub fn hist_columns() -> pulsus_model::HistogramColumns {
    pulsus_model::HistogramColumns {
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
        counter_reset_hint: 0,
    }
}

pub const NAN_BITS: u64 = 0x7FF8_0000_0000_0001;

/// The scrape-gap fixture, in one place so the test can state the
/// arithmetic instead of a magic number.
pub const SCRAPE_MS: i64 = 15_000;
pub const HOUR_MS: i64 = 3_600_000;
/// Grid point indices 0..=240 -- 241 points at a 15 s step over one hour.
pub const GRID_POINTS: i64 = 240;
/// The removed run: 40 samples = 10 minutes, longer than the 5-minute lookback.
pub const GAP_FIRST_MISSING: i64 = 100;
pub const GAP_LAST_MISSING: i64 = 139;

pub fn lbl(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

pub fn fixture(anchor_ms: i64) -> Vec<FixtureSeries> {
    let requests_total = "http_requests_total";
    let mut series = vec![
        FixtureSeries {
            fp: 1,
            metric: requests_total,
            labels: lbl(&[("status", "200"), ("instance", "a")]),
            samples: vec![
                (anchor_ms - 60_000, 1.0f64.to_bits()),
                (anchor_ms - 30_000, 2.0f64.to_bits()),
                (anchor_ms, 3.0f64.to_bits()),
            ],
            hist_samples: Vec::new(),
        },
        FixtureSeries {
            fp: 2,
            metric: requests_total,
            labels: lbl(&[("status", "200"), ("instance", "b")]),
            samples: vec![
                (anchor_ms - 60_000, 10.0f64.to_bits()),
                (anchor_ms - 30_000, 20.0f64.to_bits()),
                (anchor_ms, 30.5f64.to_bits()),
            ],
            hist_samples: Vec::new(),
        },
        FixtureSeries {
            fp: 3,
            metric: requests_total,
            labels: lbl(&[("status", "500"), ("instance", "a")]),
            samples: vec![
                (anchor_ms - 60_000, 0.1f64.to_bits()),
                (anchor_ms - 30_000, 0.2f64.to_bits()),
                (anchor_ms, 0.3f64.to_bits()),
            ],
            hist_samples: Vec::new(),
        },
        FixtureSeries {
            fp: 4,
            metric: requests_total,
            labels: lbl(&[("status", "500"), ("instance", "b")]),
            samples: vec![
                (anchor_ms - 60_000, (-0.0f64).to_bits()),
                (anchor_ms - 30_000, 0.0f64.to_bits()),
                (anchor_ms, (-0.0f64).to_bits()),
            ],
            hist_samples: Vec::new(),
        },
        // silent for longer than the 5-minute lookback
        FixtureSeries {
            fp: 5,
            metric: requests_total,
            labels: lbl(&[("status", "404"), ("instance", "a")]),
            samples: vec![(anchor_ms - 600_000, 7.0f64.to_bits())],
            hist_samples: Vec::new(),
        },
        // NaN group: one NaN, two numbers
        FixtureSeries {
            fp: 10,
            metric: "gauge_nan",
            labels: lbl(&[("g", "one")]),
            samples: vec![(anchor_ms, NAN_BITS)],
            hist_samples: Vec::new(),
        },
        FixtureSeries {
            fp: 11,
            metric: "gauge_nan",
            labels: lbl(&[("g", "one")]),
            samples: vec![(anchor_ms, 3.0f64.to_bits())],
            hist_samples: Vec::new(),
        },
        FixtureSeries {
            fp: 12,
            metric: "gauge_nan",
            labels: lbl(&[("g", "one")]),
            samples: vec![(anchor_ms, 1.0f64.to_bits())],
            hist_samples: Vec::new(),
        },
        // all-NaN group
        FixtureSeries {
            fp: 13,
            metric: "gauge_nan",
            labels: lbl(&[("g", "two")]),
            samples: vec![(anchor_ms, NAN_BITS)],
            hist_samples: Vec::new(),
        },
        FixtureSeries {
            fp: 14,
            metric: "gauge_nan",
            labels: lbl(&[("g", "two")]),
            samples: vec![(anchor_ms, NAN_BITS)],
            hist_samples: Vec::new(),
        },
        // stale marker as the most recent sample
        FixtureSeries {
            fp: 15,
            metric: "gauge_nan",
            labels: lbl(&[("g", "three")]),
            samples: vec![
                (anchor_ms - 30_000, 5.0f64.to_bits()),
                (anchor_ms, STALE_NAN_BITS),
            ],
            hist_samples: Vec::new(),
        },
        // window bounds
        FixtureSeries {
            fp: 20,
            metric: "edge_probe",
            labels: lbl(&[("edge", "upper")]),
            samples: vec![
                (anchor_ms - 1, 11.0f64.to_bits()),
                (anchor_ms, 22.0f64.to_bits()),
            ],
            hist_samples: Vec::new(),
        },
        FixtureSeries {
            fp: 21,
            metric: "edge_probe",
            labels: lbl(&[("edge", "lower_at")]),
            samples: vec![(anchor_ms - 300_000, 33.0f64.to_bits())],
            hist_samples: Vec::new(),
        },
        FixtureSeries {
            fp: 22,
            metric: "edge_probe",
            labels: lbl(&[("edge", "lower_inside")]),
            samples: vec![(anchor_ms - 300_000 + 1, 44.0f64.to_bits())],
            hist_samples: Vec::new(),
        },
        // second metric, for the multi-metric fan-out
        FixtureSeries {
            fp: 30,
            metric: "http_request_errors_total",
            labels: lbl(&[("status", "500"), ("instance", "a")]),
            samples: vec![(anchor_ms, 9.0f64.to_bits())],
            hist_samples: Vec::new(),
        },
    ];
    // The fan-out's own dual-read member: a histogram sample and a later
    // float sample on one series of the second metric, so the fan-out's
    // histogram fetch is non-empty and its two parts are joined.
    series.push(FixtureSeries {
        fp: 31,
        metric: "http_request_errors_total",
        labels: lbl(&[("status", "500"), ("instance", "c")]),
        samples: vec![(anchor_ms, 2.0f64.to_bits())],
        hist_samples: vec![anchor_ms - 30_000],
    });
    // The anchor probe: three samples one SECOND apart around the anchor
    // the modifier test names, so an `@`/`offset` that resolves even one
    // second early or late selects a different sample. The rest of the
    // fixture is 30 s apart and cannot see an error smaller than that.
    series.push(FixtureSeries {
        fp: 70,
        metric: "anchor_probe",
        labels: lbl(&[("a", "x")]),
        // Written as `30_000 -/+ 1_000` rather than `31_000`/`29_000`:
        // the fixed-port guard
        // (`crates/pulsus-server/tests/live_port_uniqueness.rs`) reads any
        // bare 31000-31999 literal in a live suite as a listener-port
        // declaration, and `31_000` would be one.
        samples: vec![
            (anchor_ms - 30_000 - 1_000, 101.0f64.to_bits()),
            (anchor_ms - 30_000, 102.0f64.to_bits()),
            (anchor_ms - 30_000 + 1_000, 103.0f64.to_bits()),
        ],
        hist_samples: Vec::new(),
    });
    // The scrape-gap metric: four status groups of two series each,
    // scraped every 15 s for an hour (241 samples), with one series of
    // `status="404"` missing a 40-sample (10-minute) run. Over a 241-point
    // range query at the same 15 s step, that series is absent for exactly
    // 21 grid points -- see `GAP_FIRST_ABSENT`/`GAP_LAST_ABSENT`.
    for (index, status) in ["200", "404", "500", "503"].iter().enumerate() {
        for replica in ["a", "b"] {
            let fp = 60 + (index as u64) * 2 + u64::from(replica == "b");
            let gapped = *status == "404" && replica == "b";
            let samples = (0..=GRID_POINTS)
                .filter(|i| !(gapped && (GAP_FIRST_MISSING..=GAP_LAST_MISSING).contains(i)))
                .map(|i| (anchor_ms - HOUR_MS + i * SCRAPE_MS, (i as f64).to_bits()))
                .collect();
            series.push(FixtureSeries {
                fp,
                metric: "scrape_gap",
                labels: lbl(&[("status", status), ("replica", replica)]),
                samples,
                hist_samples: Vec::new(),
            });
        }
    }
    // Two series of one metric sharing a label set: the read path must
    // deliver them as two series (grouped by fingerprint), which the
    // evaluator then refuses to put in one vector.
    series.push(FixtureSeries {
        fp: 50,
        metric: "dup_labels",
        labels: lbl(&[("k", "v")]),
        samples: vec![(anchor_ms, 1.0f64.to_bits())],
        hist_samples: Vec::new(),
    });
    series.push(FixtureSeries {
        fp: 51,
        metric: "dup_labels",
        labels: lbl(&[("k", "v")]),
        samples: vec![(anchor_ms, 2.0f64.to_bits())],
        hist_samples: Vec::new(),
    });
    // The dual-read probe: one native-histogram series under the same
    // metric name as two float series, so the metric's histogram fetch
    // returns a row and every series of that metric goes through the
    // merge path instead of the float-only fast path.
    series.push(FixtureSeries {
        fp: 40,
        metric: "dual_probe",
        labels: lbl(&[("d", "x")]),
        samples: Vec::new(),
        hist_samples: vec![anchor_ms],
    });
    series.push(FixtureSeries {
        fp: 41,
        metric: "dual_probe",
        labels: lbl(&[("d", "y")]),
        samples: vec![
            (anchor_ms - 30_000, 5.0f64.to_bits()),
            (anchor_ms, 5.0f64.to_bits()),
        ],
        hist_samples: Vec::new(),
    });
    series.push(FixtureSeries {
        fp: 42,
        metric: "dual_probe",
        labels: lbl(&[("d", "z")]),
        samples: vec![
            (anchor_ms - 30_000, 7.0f64.to_bits()),
            (anchor_ms, 7.0f64.to_bits()),
        ],
        hist_samples: Vec::new(),
    });
    // 501 series -> two fingerprint chunks (CHUNK_THRESHOLD = 500)
    for i in 0..501u64 {
        series.push(FixtureSeries {
            fp: 1000 + i,
            metric: "chunked_total",
            labels: lbl(&[("shard", &format!("s{i}"))]),
            samples: vec![(anchor_ms, (i as f64).to_bits())],
            hist_samples: Vec::new(),
        });
    }
    series
}

/// The queries the differential covers -- one per cell of the
/// (resolution shape x fetch window x row stream) grid, never a second
/// aggregation form over a fetch already represented. Measured: eight
/// function classes over one selector emit a byte-identical statement, so
/// a second reducer adds evaluator coverage, not read-path coverage.
///
///   resolution:  warm concrete name | chunked | multi-metric fan-out
///                (the cold sub-query shape has its own test, because it
///                needs a second engine)
///   window:      instant | range selector | offset | anchor | range+offset
///                | range+anchor
///   row stream:  float only | float + histogram (dual read)
///
/// Built against the fixture anchor `anchor_ms` so `offset` and `@` carry real
/// timestamps.
pub fn differential_queries(anchor_ms: i64) -> Vec<String> {
    let at_s = (anchor_ms - 30_000) / 1000;
    [
        // warm concrete name, instant, float only -- the bare stream
        "http_requests_total",
        // the same fetch reduced, so the aggregation output shape is compared
        "max by (status) (http_requests_total)",
        // NaN payloads and the stale marker in the stream
        "count by (g) (gauge_nan)",
        // the window-boundary series
        "edge_probe",
        // chunked resolution, 501 fingerprints over two chunks
        "chunked_total",
        // the same chunked fetch as one number, so a lost chunk shows as a count
        "count(chunked_total)",
        // multi-metric fan-out, whose dual-read member forces the merge path
        r#"{__name__=~"http_requests_total|http_request_errors_total",status="500"}"#,
        // range-selector window
        "sum by (status) (rate(http_requests_total[1m]))",
        // dual-read row stream
        "max(dual_probe)",
        // offset window
        "sum(http_requests_total offset 1m)",
        // range + offset
        "sum by (status) (rate(http_requests_total[1m] offset 30s))",
    ]
    .iter()
    .map(|q| (*q).to_string())
    .chain([
        // anchor window
        format!("max by (status) (http_requests_total @ {at_s})"),
        // range + anchor
        format!("sum by (status) (rate(http_requests_total[1m] @ {at_s}))"),
    ])
    .collect()
}
