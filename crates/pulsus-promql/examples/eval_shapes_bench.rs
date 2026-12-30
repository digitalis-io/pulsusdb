// Issue #964 part 1 gate: the four slow-log query shapes, and three with
// frequent counter resets, over generated data, timed through the crate's
// public interface only, so it builds at a revision older than itself.
//
// ```text
// eval_shapes_bench <shape> [evaluations]
// ```
//
// prints `<shape>\t<median ms>\t<allocations>\t<digest>`. Shapes: q1p q1 q2
// q2b q3 q4p q4 q5 q6 q7, and part 2's q8 q9 q10 q11 q11s. In the `p`
// shapes the aggregates over range functions arrive as pushed nodes, as the
// database answers them. A shape ending in `i` (q3i, q8i, q10i) is the same
// query as an instant query at the range's end, and each of its timed runs
// is 50 evaluations. The median is of the timed runs (default 5); the
// allocations are counted over one further evaluation. The digest is an
// xxh64 over each series' labels, name, name verdict and each point's time,
// value bits and histogram flag, then the annotations' rendered strings; a
// vector is read as one-point series. `BENCH_SLOW_PCT=p` makes each timed
// run p percent slower, for the gate's self-test.
// `ci/gates/eval_shapes_bench.sh` runs it at two revisions.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use pulsus_promql::{
    Annotations, FetchedSeries, InstantSample, Labels, PlanExpr, PlanParams, PushedNode,
    QueryValue, Sample, SeriesData, evaluate, parse, plan,
};

/// The system allocator, counting allocations while [`COUNTING`] is set.
struct Counting;
static COUNTING: AtomicBool = AtomicBool::new(false);
static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);

// SAFETY: delegates to the system allocator; the only side effect is an
// atomic counter.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        if COUNTING.load(Ordering::Relaxed) {
            ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.alloc(l) }
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        if COUNTING.load(Ordering::Relaxed) {
            ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.alloc_zeroed(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        if COUNTING.load(Ordering::Relaxed) {
            ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.realloc(p, l, n) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

const T_END: i64 = 1_800_000_000_000;
const H: i64 = 3_600_000;
const NS: usize = 59;

fn hex(seed: u64, n: usize) -> String {
    let mut s = String::with_capacity(n);
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    while s.len() < n {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        s.push_str(&format!("{:016x}", x));
    }
    s.truncate(n);
    s
}
fn uid(seed: u64) -> String {
    let h = hex(seed, 32);
    format!(
        "{}-{}-{}-{}-{}",
        &h[0..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    )
}
fn ns(i: usize) -> String {
    format!("team-{:02}-apps", i % NS)
}
fn pod_name(p: usize) -> String {
    format!(
        "svc-{p:03}-{}-{}",
        hex(p as u64 + 7, 10),
        hex(p as u64 + 99, 5)
    )
}

/// KSM pods: 200 pods, 33 with two containers = 233 containers; 136 pods
/// owned by a ReplicaSet of 103 deployments.
const PODS: usize = 200;
fn containers() -> Vec<(usize, String)> {
    let mut v = Vec::new();
    for p in 0..PODS {
        v.push((p, "app".to_string()));
        if p < 33 {
            v.push((p, "sidecar".to_string()));
        }
    }
    v
}
fn rs_owner(p: usize) -> Option<String> {
    // pods 0..136 are ReplicaSet-owned; deployment d = p % 103 (pods 103..136 a second replica)
    (p < 136).then(|| format!("deploy-{:03}-{}", p % 103, hex((p % 103) as u64 + 5, 9)))
}
fn containers2() -> Vec<(usize, String)> {
    let mut v = Vec::new();
    for p in 0..2 * PODS {
        v.push((p, "app".to_string()));
        if p < 66 {
            v.push((p, "sidecar".to_string()));
        }
    }
    v
}
fn rs_owner2(p: usize) -> Option<String> {
    (p < 272).then(|| format!("deploy-{:03}-{}", p % 103, hex((p % 103) as u64 + 5, 9)))
}
fn ksm_labels2(p: usize, c: Option<&str>) -> Vec<(String, String)> {
    let mut v = ksm_labels(p, c);
    v[4].1 = ns(if p < 272 { p % 103 } else { p });
    v
}
fn ksm_labels(p: usize, c: Option<&str>) -> Vec<(String, String)> {
    let mut v = vec![
        ("cluster".into(), "dev".into()),
        ("endpoint".into(), "http".into()),
        ("instance".into(), "10.42.3.17:8080".into()),
        ("job".into(), "kube-state-metrics".into()),
        ("namespace".into(), ns(if p < 136 { p % 103 } else { p })),
        ("pod".into(), pod_name(p)),
        ("service".into(), "kube-state-metrics".into()),
        ("uid".into(), uid(p as u64)),
    ];
    if let Some(c) = c {
        v.push(("container".into(), c.into()));
    }
    v
}
fn cadvisor_labels(i: usize, pod: usize) -> Vec<(String, String)> {
    let u = uid(pod as u64 + 1000);
    let cid = hex(i as u64 + 5000, 64);
    vec![
        ("cluster".into(), "dev".into()),
        ("container".into(), format!("ctr-{i}")),
        ("endpoint".into(), "https-metrics".into()),
        (
            "id".into(),
            format!(
                "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod{}.slice/cri-containerd-{cid}.scope",
                u.replace('-', "_")
            ),
        ),
        (
            "image".into(),
            format!("registry.example.com/team/app-{}:v1.{}.3", i % 40, i % 17),
        ),
        ("instance".into(), format!("node-{}", i % 6)),
        ("job".into(), "kubelet".into()),
        ("metrics_path".into(), "/metrics/cadvisor".into()),
        ("name".into(), cid.clone()),
        ("namespace".into(), ns(pod)),
        ("node".into(), format!("node-{}", i % 6)),
        ("pod".into(), pod_name(pod)),
        ("service".into(), "kubelet".into()),
    ]
}
fn series(
    fp: usize,
    name: &str,
    labels: Vec<(String, String)>,
    samples: Vec<Sample>,
) -> FetchedSeries {
    FetchedSeries {
        fingerprint: pulsus_model::Fingerprint::from_raw(fp as u128),
        metric_name: Some(name.to_string()),
        labels: Labels::new(labels),
        samples,
        start_ts: None,
        raw_overlay: None,
    }
}
/// Samples every `every` ms in `(from, T_END]`, values from `f(k)`.
fn samples(from: i64, every: i64, phase: i64, f: impl Fn(usize) -> f64) -> Vec<Sample> {
    let mut v = Vec::new();
    let mut t = T_END - phase;
    let mut ts = Vec::new();
    while t > from {
        ts.push(t);
        t -= every;
    }
    ts.reverse();
    for (k, t) in ts.into_iter().enumerate() {
        v.push(Sample::float(t, f(k)));
    }
    v
}

struct Case {
    text: &'static str,
    params: PlanParams,
    data: HashMap<String, Vec<FetchedSeries>>,
}

fn params(range_ms: i64) -> PlanParams {
    PlanParams {
        start_ms: T_END - range_ms,
        end_ms: T_END,
        step_ms: 15_000,
        lookback_ms: 300_000,
        experimental_functions: false,
    }
}

fn case(q: &str) -> Case {
    let mut data = HashMap::new();
    match q {
        "q1" => {
            let p = params(6 * H);
            let ready_from = p.start_ms - p.lookback_ms;
            let restarts_from = p.start_ms - 6 * H;
            let mut ready = Vec::new();
            let mut restarts = Vec::new();
            for (i, (pod, c)) in containers().into_iter().enumerate() {
                let phase = (i as i64 * 1_237) % 30_000;
                ready.push(series(
                    i,
                    "kube_pod_container_status_ready",
                    ksm_labels(pod, Some(&c)),
                    samples(ready_from, 30_000, phase, |_| 1.0),
                ));
                // Two pods restart inside the last six hours; the rest are flat.
                let base = (i % 4) as f64;
                let restarting = pod == 17 || pod == 150;
                restarts.push(series(
                    10_000 + i,
                    "kube_pod_container_status_restarts_total",
                    ksm_labels(pod, Some(&c)),
                    samples(restarts_from, 30_000, phase, move |k| {
                        if restarting {
                            base + (k / 300) as f64
                        } else {
                            base
                        }
                    }),
                ));
            }
            data.insert("kube_pod_container_status_ready".into(), ready);
            data.insert("kube_pod_container_status_restarts_total".into(), restarts);
            Case {
                text: r#"min by (namespace, pod) (kube_pod_container_status_ready{namespace=~".+", pod=~".+"}) and on (namespace, pod) (sum by (namespace, pod) (increase(kube_pod_container_status_restarts_total{namespace=~".+", pod=~".+"}[6h])) > 0)"#,
                params: p,
                data,
            }
        }
        "q2" => {
            let p = params(H);
            let from = p.start_ms - p.lookback_ms;
            let mut restarts = Vec::new();
            for (i, (pod, c)) in containers().into_iter().enumerate() {
                let phase = (i as i64 * 1_237) % 30_000;
                let base = (i % 4) as f64;
                restarts.push(series(
                    10_000 + i,
                    "kube_pod_container_status_restarts_total",
                    ksm_labels(pod, Some(&c)),
                    samples(from, 30_000, phase, move |_| base),
                ));
            }
            let mut owner = Vec::new();
            for pod in 0..PODS {
                if let Some(o) = rs_owner(pod) {
                    let mut l = ksm_labels(pod, None);
                    l.push(("owner_is_controller".into(), "true".into()));
                    l.push(("owner_kind".into(), "ReplicaSet".into()));
                    l.push(("owner_name".into(), o));
                    let phase = (pod as i64 * 977) % 30_000;
                    owner.push(series(
                        20_000 + pod,
                        "kube_pod_owner",
                        l,
                        samples(from, 30_000, phase, |_| 1.0),
                    ));
                }
            }
            data.insert("kube_pod_container_status_restarts_total".into(), restarts);
            data.insert("kube_pod_owner".into(), owner);
            Case {
                text: r#"sum by (namespace, deployment) (label_replace(kube_pod_container_status_restarts_total{namespace=~".+"} * on (namespace, pod) group_left (owner_name) kube_pod_owner{owner_kind="ReplicaSet", namespace=~".+"}, "deployment", "$1", "owner_name", "(.*)-[a-z0-9]+"))"#,
                params: p,
                data,
            }
        }
        "q2b" => {
            let p = params(H);
            let from = p.start_ms - p.lookback_ms;
            let mut restarts = Vec::new();
            for (i, (pod, c)) in containers2().into_iter().enumerate() {
                let phase = (i as i64 * 1_237) % 60_000;
                let base = (i % 4) as f64;
                restarts.push(series(
                    10_000 + i,
                    "kube_pod_container_status_restarts_total",
                    ksm_labels2(pod, Some(&c)),
                    samples(from, 60_000, phase, move |_| base),
                ));
            }
            let mut owner = Vec::new();
            for pod in 0..2 * PODS {
                if let Some(o) = rs_owner2(pod) {
                    let mut l = ksm_labels2(pod, None);
                    l.push(("owner_is_controller".into(), "true".into()));
                    l.push(("owner_kind".into(), "ReplicaSet".into()));
                    l.push(("owner_name".into(), o));
                    let phase = (pod as i64 * 977) % 60_000;
                    owner.push(series(
                        20_000 + pod,
                        "kube_pod_owner",
                        l,
                        samples(from, 60_000, phase, |_| 1.0),
                    ));
                }
            }
            data.insert("kube_pod_container_status_restarts_total".into(), restarts);
            data.insert("kube_pod_owner".into(), owner);
            Case {
                text: r#"sum by (namespace, deployment) (label_replace(kube_pod_container_status_restarts_total{namespace=~".+"} * on (namespace, pod) group_left (owner_name) kube_pod_owner{owner_kind="ReplicaSet", namespace=~".+"}, "deployment", "$1", "owner_name", "(.*)-[a-z0-9]+"))"#,
                params: p,
                data,
            }
        }
        "q3" => {
            let p = params(6 * H);
            let from = p.start_ms - p.lookback_ms;
            let mut v = Vec::new();
            for i in 0..355 {
                let phase = (i as i64 * 613) % 15_000;
                v.push(series(
                    30_000 + i,
                    "container_memory_working_set_bytes",
                    cadvisor_labels(i, i % PODS + (i / PODS) * 7),
                    samples(from, 15_000, phase, move |k| {
                        (1e8 + (i * 1_000_003 + k * 4096) as f64).floor()
                    }),
                ));
            }
            data.insert("container_memory_working_set_bytes".into(), v);
            Case {
                text: r#"sum by (namespace) (container_memory_working_set_bytes{container!="", container!="POD", namespace=~".+", node=~".+", pod=~".+"})"#,
                params: p,
                data,
            }
        }
        "q8" => {
            let mut c = case("q3");
            c.text = r#"sum by (namespace) (container_memory_working_set_bytes{container!="", namespace=~".+"} / 1048576)"#;
            c
        }
        "q10" => {
            let mut c = case("q3");
            c.text = r#"sum(container_memory_working_set_bytes{container!=""} * 2)"#;
            c
        }
        "q11" => {
            // Pod turnover: 1,200 pods, pod j alive for one hour from
            // 18 s·j into the six-hour range, a sample every 30 s.
            let p = params(6 * H);
            let mut v = Vec::new();
            for j in 0..1_200usize {
                let from = p.start_ms - p.lookback_ms + 18_000 * j as i64;
                let mut s = samples(from, 30_000, (j as i64 * 1_237) % 30_000, |_| 1.0);
                s.retain(|x| x.t_ms <= from + H);
                v.push(series(
                    70_000 + j,
                    "kube_pod_container_status_ready",
                    ksm_labels(j, Some("app")),
                    s,
                ));
            }
            data.insert("kube_pod_container_status_ready".into(), v);
            Case {
                text: r#"count(sum by (namespace, pod) (kube_pod_container_status_ready))"#,
                params: p,
                data,
            }
        }
        "q11s" => {
            let mut c = case("q11");
            c.text = r#"sum by (namespace, pod) (kube_pod_container_status_ready)"#;
            c
        }
        "q9" => {
            let mut c = case("q1");
            c.text =
                r#"count by (namespace) (kube_pod_container_status_ready{namespace=~".+"} == 1)"#;
            c.data.remove("kube_pod_container_status_restarts_total");
            c
        }
        "q4" => {
            let p = params(6 * H);
            let from = p.start_ms - 60_000;
            let mut a = Vec::new();
            let mut b = Vec::new();
            for i in 0..118 {
                let phase = (i as i64 * 613) % 15_000;
                a.push(series(
                    40_000 + i,
                    "container_cpu_cfs_throttled_periods_total",
                    cadvisor_labels(i, i),
                    samples(from, 15_000, phase, move |k| (k * (i % 3)) as f64),
                ));
                b.push(series(
                    50_000 + i,
                    "container_cpu_cfs_periods_total",
                    cadvisor_labels(i, i),
                    samples(from, 15_000, phase, move |k| (k * 150) as f64),
                ));
            }
            data.insert("container_cpu_cfs_throttled_periods_total".into(), a);
            data.insert("container_cpu_cfs_periods_total".into(), b);
            Case {
                text: r#"100 * sum by (namespace, pod) (rate(container_cpu_cfs_throttled_periods_total{container!="", namespace=~".+", pod=~".+"}[1m])) / sum by (namespace, pod) (rate(container_cpu_cfs_periods_total{container!="", namespace=~".+", pod=~".+"}[1m]))"#,
                params: p,
                data,
            }
        }
        "q5" | "q6" | "q7" => {
            // Counters that reset often, some starting negative, some stale-marked.
            let p = params(6 * H);
            let from = p.start_ms - 6 * H;
            let mut v = Vec::new();
            for i in 0..150 {
                let phase = (i as i64 * 613) % 15_000;
                let mut s = samples(from, 15_000, phase, move |k| {
                    let x = (k as u64)
                        .wrapping_mul(2654435761)
                        .wrapping_add(i as u64 * 97);
                    let period = 7 + i % 50;
                    let base = if i % 9 == 0 { -3.5 } else { 0.0 };
                    base + ((k % period) as f64) * (1.0 + (x % 13) as f64 / 7.0)
                        + (k / period) as f64 * 0.1
                });
                if i % 11 == 0 {
                    for j in (100..s.len()).step_by(400) {
                        s[j].v = f64::from_bits(pulsus_model::STALE_NAN_BITS);
                    }
                }
                v.push(series(
                    60_000 + i,
                    "resetting_total",
                    cadvisor_labels(i, i % 40),
                    s,
                ));
            }
            data.insert("resetting_total".into(), v);
            Case {
                text: match q {
                    "q5" => r#"sum by (namespace) (increase(resetting_total[6h]))"#,
                    "q6" => r#"sum by (namespace) (rate(resetting_total[5m]))"#,
                    _ => {
                        r#"max by (namespace, pod) (resetting_total) and on (namespace) (avg by (namespace) (delta(resetting_total[10m])) > -1000)"#
                    }
                },
                params: p,
                data,
            }
        }
        _ => panic!("unknown query"),
    }
}

/// The pushed subtrees of the `p` shapes.
fn pushed_texts(shape: &str) -> &'static [&'static str] {
    match shape {
        "q1p" => &[
            r#"sum by (namespace, pod) (increase(kube_pod_container_status_restarts_total{namespace=~".+", pod=~".+"}[6h]))"#,
        ],
        "q4p" => &[
            r#"sum by (namespace, pod) (rate(container_cpu_cfs_throttled_periods_total{container!="", namespace=~".+", pod=~".+"}[1m]))"#,
            r#"sum by (namespace, pod) (rate(container_cpu_cfs_periods_total{container!="", namespace=~".+", pod=~".+"}[1m]))"#,
        ],
        _ => &[],
    }
}

/// The `self_pos` of every `Aggregate` outside a function argument.
fn aggregate_positions(e: &PlanExpr, out: &mut Vec<usize>) {
    match e {
        PlanExpr::Aggregate { expr, self_pos, .. } => {
            out.push(*self_pos);
            aggregate_positions(expr, out);
        }
        PlanExpr::Binary { lhs, rhs, .. } | PlanExpr::SetOp { lhs, rhs, .. } => {
            aggregate_positions(lhs, out);
            aggregate_positions(rhs, out);
        }
        _ => {}
    }
}

/// The answer's digest: each series' labels, name, name verdict and each
/// point's time, value bits and histogram flag, then the annotations.
fn digest(text: &str, value: &QueryValue, annotations: &Annotations) -> u64 {
    let mut h = xxhash_rust::xxh64::Xxh64::new(0);
    let mut labels = |l: &Labels, name: &Option<String>, drop_name: bool| {
        for (k, v) in l.0.iter() {
            h.update(k.as_bytes());
            h.update(&[0]);
            h.update(v.as_bytes());
            h.update(&[1]);
        }
        h.update(name.as_deref().unwrap_or("\u{0}").as_bytes());
        h.update(&[2, u8::from(drop_name)]);
    };
    let m: Vec<pulsus_promql::RangeSeries> = match value {
        QueryValue::Matrix(m) => m.clone(),
        QueryValue::Vector(v) => v
            .iter()
            .map(|s| pulsus_promql::RangeSeries {
                labels: s.labels.clone(),
                metric_name: s.metric_name.clone(),
                drop_name: s.drop_name,
                points: vec![pulsus_promql::Point {
                    t_ms: s.t_ms,
                    v: s.v,
                    h: s.h.clone(),
                }],
            })
            .collect(),
        _ => panic!("a matrix or a vector"),
    };
    let m = &m;
    let mut points = Vec::new();
    for s in m {
        labels(&s.labels, &s.metric_name, s.drop_name);
        for p in &s.points {
            points.push((p.t_ms, p.v.to_bits(), p.h.is_some()));
        }
        points.push((i64::MIN, 0, false));
    }
    for (t, v, is_h) in points {
        h.update(&t.to_le_bytes());
        h.update(&v.to_le_bytes());
        h.update(&[u8::from(is_h)]);
    }
    let (warnings, infos) = annotations.as_strings(text, 0, 0);
    for a in warnings.iter().chain(&infos) {
        h.update(a.as_bytes());
        h.update(&[3]);
    }
    h.digest()
}

fn main() {
    let mut args = std::env::args().skip(1);
    let shape = args.next().expect("a shape");
    let reps: usize = args
        .next()
        .map(|s| s.parse().expect("a count of evaluations"))
        .unwrap_or(5);
    let instant = shape.ends_with('i');
    let mut c = case(shape.trim_end_matches('p').trim_end_matches('i'));
    if instant {
        c.params.start_ms = c.params.end_ms;
        c.params.step_ms = 0;
    }
    // An instant evaluation is short: each timed run is 50 of them.
    let inner = if instant { 50 } else { 1 };
    let planned = plan(&parse(c.text).expect("parse"), c.params).expect("plan");
    let mut data = SeriesData::new();
    let mut pushed_metrics = Vec::new();
    let mut positions = Vec::new();
    aggregate_positions(&planned.root, &mut positions);
    for sub in pushed_texts(&shape) {
        let pos = c.text.find(sub).expect("the subtree in the query");
        assert!(positions.contains(&pos), "an aggregate at {pos}");
        let sp = plan(&parse(sub).expect("parse"), c.params).expect("plan");
        let mut d = SeriesData::new();
        for sel in &sp.selectors {
            let name = sel.metric_name.clone().expect("a named selector");
            d.insert(sel.id, c.data[&name].clone());
            pushed_metrics.push(name);
        }
        let (QueryValue::Matrix(m), _) = evaluate(&sp, &d).expect("the subtree evaluates") else {
            panic!("a matrix");
        };
        let p = &c.params;
        let n = ((p.end_ms - p.start_ms) / p.step_ms + 1) as usize;
        let mut steps: Vec<Vec<InstantSample>> = vec![Vec::new(); n];
        for s in &m {
            for pt in &s.points {
                steps[((pt.t_ms - p.start_ms) / p.step_ms) as usize].push(InstantSample {
                    labels: s.labels.clone(),
                    metric_name: None,
                    drop_name: true,
                    t_ms: pt.t_ms,
                    v: pt.v,
                    h: None,
                });
            }
        }
        // `aggregate_reduce`'s order within a step: by labels.
        for v in &mut steps {
            v.sort_by(|a, b| a.labels.cmp(&b.labels));
        }
        data.insert_pushed(
            pos,
            PushedNode {
                start_ms: p.start_ms,
                step_ms: p.step_ms,
                answer: pulsus_promql::NodeAnswer::Steps(steps),
                annotations: Default::default(),
            },
        );
    }
    for sel in &planned.selectors {
        let name = sel.metric_name.clone().expect("a named selector");
        if !pushed_metrics.contains(&name) {
            data.insert(sel.id, c.data[&name].clone());
        }
    }
    let slow: f64 = std::env::var("BENCH_SLOW_PCT")
        .ok()
        .map_or(0.0, |v| v.parse().expect("a percentage"));
    let mut times = Vec::with_capacity(reps);
    let mut answer = None;
    for _ in 0..reps {
        let start = std::time::Instant::now();
        for _ in 1..inner {
            drop(evaluate(&planned, &data).expect("evaluate"));
        }
        let (v, a) = evaluate(&planned, &data).expect("evaluate");
        if slow > 0.0 {
            // The gate's self-test: this run made slower by `slow` percent.
            let target = start.elapsed().mul_f64(1.0 + slow / 100.0);
            while start.elapsed() < target {}
        }
        times.push(start.elapsed().as_secs_f64() * 1e3);
        let d = digest(c.text, &v, &a);
        assert!(
            answer.is_none_or(|x| x == d),
            "the answer changed between runs"
        );
        answer = Some(d);
    }
    ALLOCATIONS.store(0, Ordering::Relaxed);
    COUNTING.store(true, Ordering::Relaxed);
    let r = evaluate(&planned, &data).expect("evaluate");
    COUNTING.store(false, Ordering::Relaxed);
    let allocations = ALLOCATIONS.load(Ordering::Relaxed);
    drop(r);
    times.sort_by(f64::total_cmp);
    println!(
        "{shape}\t{:.3}\t{allocations}\t{:016x}",
        times[times.len() / 2],
        answer.expect("at least one evaluation")
    );
}
