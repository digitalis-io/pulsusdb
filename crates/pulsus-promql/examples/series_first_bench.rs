// Issue #917 (gate E1): times one query's evaluation in this process over
// a generated fixture with the label shape of G3's metric: 13,961 series of
// 13 to 15 labels, `le` taking 10 values, 3,317 groups without `le`, 30
// samples each, evaluated over 21 steps at 15 s.
//
// ```text
// series_first_bench <query> [evaluations]
// ```
//
// prints `<query>\t<median ms>\t<digest of the answer>`. `<query>` is one of
// the names in [`QUERIES`]. `ci/gates/series_first_bench.sh` runs it at two
// revisions; it uses only the crate's public interface, so it builds at a
// revision older than itself. The evaluator's tests include this file for
// `fixture`, so it holds no inner attribute.

use pulsus_promql::{FetchedSeries, Labels, PlanParams, Sample, SeriesData, evaluate, parse, plan};

/// The fixture's metric.
pub const METRIC: &str = "apiserver_request_duration_seconds_bucket";
/// The last step, and the newest sample.
pub const T_END: i64 = 1_800_000_000_000;
/// Series in the fixture.
pub const SERIES: usize = 13_961;
/// Groups without `le`.
pub const GROUPS: usize = 3_317;
/// Samples per series.
pub const SAMPLES: usize = 30;

/// The ten `le` values, ascending.
const LE: [&str; 10] = [
    "0.005", "0.025", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "+Inf",
];

/// The gate's queries: a name, the query text, and whether it is an
/// instant query at [`T_END`].
pub const QUERIES: [(&str, &str, bool); 7] = [
    (
        "g3",
        "histogram_quantile(0.99, sum by (le) (rate(apiserver_request_duration_seconds_bucket[5m])))",
        false,
    ),
    (
        "sum_by_le",
        "sum by (le) (rate(apiserver_request_duration_seconds_bucket[5m]))",
        false,
    ),
    (
        "rate",
        "rate(apiserver_request_duration_seconds_bucket[5m])",
        false,
    ),
    (
        "sum_without_le",
        "sum without (le) (rate(apiserver_request_duration_seconds_bucket[5m]))",
        false,
    ),
    (
        "rate1m_x2",
        "rate(apiserver_request_duration_seconds_bucket[1m]) * 2",
        false,
    ),
    (
        "topk",
        "topk(5, rate(apiserver_request_duration_seconds_bucket[5m]))",
        false,
    ),
    (
        "instant_sum",
        "sum(rate(apiserver_request_duration_seconds_bucket[5m]))",
        true,
    ),
];

/// The range grid: 21 steps at 15 s ending at [`T_END`], 5-minute lookback.
pub fn range_params() -> PlanParams {
    PlanParams {
        start_ms: T_END - 300_000,
        end_ms: T_END,
        step_ms: 15_000,
        lookback_ms: 300_000,
        experimental_functions: false,
    }
}

/// The instant at [`T_END`].
pub fn instant_params() -> PlanParams {
    PlanParams {
        start_ms: T_END,
        end_ms: T_END,
        step_ms: 0,
        ..range_params()
    }
}

/// The fixture, in fingerprint order. Group `g` holds five `le` values when
/// `g < 693` and four otherwise (3,317 × 4 + 693 = 13,961), starting at
/// `le` index `g % 6`; its own labels number 12, 13 or 14 by `g % 3`. Each
/// series is a counter sampled every 20 s, its slope rising with `le`.
pub fn fixture() -> Vec<FetchedSeries> {
    const VERBS: [&str; 7] = ["GET", "LIST", "WATCH", "POST", "PUT", "PATCH", "DELETE"];
    const SCOPES: [&str; 3] = ["cluster", "namespace", "resource"];
    const VERSIONS: [&str; 3] = ["v1", "v1beta1", "v2"];
    let mut out = Vec::with_capacity(SERIES);
    for g in 0..GROUPS {
        let mut base: Vec<(String, String)> = vec![
            ("component".into(), "apiserver".into()),
            ("dry_run".into(), String::new()),
            ("group".into(), format!("group-{}", g % 13)),
            (
                "instance".into(),
                format!("10.0.{}.{}:6443", g % 3, 10 + g % 3),
            ),
            ("job".into(), "apiserver".into()),
            ("resource".into(), format!("resource-{}", g / 7)),
            ("scope".into(), SCOPES[g % 3].into()),
            ("service".into(), "kubernetes".into()),
            ("subresource".into(), format!("sub-{}", g % 5)),
            ("verb".into(), VERBS[g % 7].into()),
            ("version".into(), VERSIONS[g % 3].into()),
            ("namespace".into(), "default".into()),
        ];
        if g % 3 >= 1 {
            base.push(("cluster".into(), "dev".into()));
        }
        if g % 3 == 2 {
            base.push(("endpoint".into(), "https".into()));
        }
        let buckets = if g < SERIES - GROUPS * 4 { 5 } else { 4 };
        for j in 0..buckets {
            let rank = g % 6 + j;
            let mut pairs = base.clone();
            pairs.push(("le".into(), LE[rank].into()));
            let slope = ((1 + rank) * (1 + g % 5)) as f64;
            let samples = (0..SAMPLES)
                .map(|k| {
                    Sample::float(
                        T_END - 20_000 * (SAMPLES as i64 - 1 - k as i64),
                        k as f64 * slope,
                    )
                })
                .collect();
            out.push(FetchedSeries {
                fingerprint: pulsus_model::Fingerprint::from_raw(out.len() as u128),
                metric_name: Some(METRIC.to_string()),
                labels: Labels::new(pairs),
                samples,
                start_ts: None,
                raw_overlay: None,
            });
        }
    }
    out
}

#[allow(dead_code)]
fn main() {
    let mut args = std::env::args().skip(1);
    let name = args
        .next()
        .expect("usage: series_first_bench <query> [evaluations]");
    let reps: usize = args
        .next()
        .map(|s| s.parse().expect("evaluations"))
        .unwrap_or(5);
    let (_, text, instant) = QUERIES
        .iter()
        .find(|(n, _, _)| *n == name)
        .unwrap_or_else(|| panic!("unknown query {name}"));
    let p = if *instant {
        instant_params()
    } else {
        range_params()
    };
    let planned = plan(&parse(text).expect("parse"), p).expect("plan");
    let mut data = SeriesData::new();
    data.insert(0, fixture());
    let mut times = Vec::with_capacity(reps);
    let mut answer = String::new();
    for _ in 0..reps {
        let start = std::time::Instant::now();
        let r = evaluate(&planned, &data).expect("evaluate");
        times.push(start.elapsed().as_secs_f64() * 1000.0);
        answer = format!("{r:?}");
    }
    times.sort_by(f64::total_cmp);
    let digest = xxhash_rust::xxh64::xxh64(answer.as_bytes(), 0);
    println!("{name}\t{:.3}\t{digest:016x}", times[times.len() / 2]);
}
