// Issue #964 part 1 gate: a shape-A node's rows read into the node, as
// `metrics::grouped::range_node` reads them, over generated rows, through
// the crate's public interface only, so it builds at a revision older than
// itself.
//
// ```text
// range_node_bench <shape> [evaluations]
// ```
//
// prints `<shape>\t<median ms>\t<allocations>\t<digest>`. Shapes: `q1`, one
// node of 200 groups over 1,441 steps; `q4`, two nodes of 118 groups over
// 1,441 steps. Each group's `gid` has two labels, `namespace` and `pod`.
// The rows are permuted by a fixed-seed shuffle, since the statement does
// not order its data rows. The median is of the timed reads (default 5);
// the allocations are counted over one further read. The digest is an
// xxh64 over each step's labels and value bits.
// `ci/gates/eval_shapes_bench.sh` runs it at two revisions when a row of
// `ci/gates/eval_shapes_bench.tsv` names it.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use pulsus_promql::{CancelToken, PushedNode};
use pulsus_read::metrics::grouped::{
    Grid, PushedRangeFn, RangeAggOp, RangeOutcome, RangePush, range_node,
};
use pulsus_read::metrics::grouped_rows::RangeAggRow;

/// The system allocator, counting allocations while [`COUNTING`] is set.
struct Counting;
static COUNTING: AtomicBool = AtomicBool::new(false);
static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);

// SAFETY: delegates to the system allocator; the only side effect is an
// atomic counter.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if COUNTING.load(Ordering::Relaxed) {
            ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if COUNTING.load(Ordering::Relaxed) {
            ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) }
    }
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if COUNTING.load(Ordering::Relaxed) {
            ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        }
        unsafe { System.realloc(pointer, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

const STEPS: u32 = 1_441;
const START_MS: i64 = 1_800_000_000_000 - 6 * 3_600_000;
const STEP_MS: i64 = 15_000;

/// A step of xorshift64.
fn next(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// One node's rows: every group at every step, shuffled with `seed`.
fn rows(groups: usize, seed: u64) -> Vec<RangeAggRow> {
    let mut out = Vec::with_capacity(groups * STEPS as usize);
    for group in 0..groups {
        let gid = vec![
            (
                "namespace".to_string(),
                format!("team-{:02}-apps", group % 59),
            ),
            (
                "pod".to_string(),
                format!("svc-{group:03}-{:010x}-{:05x}", group * 7_919, group * 31),
            ),
        ];
        for gi in 0..STEPS {
            out.push(RangeAggRow {
                gid: gid.clone(),
                gi,
                agg: Some((group as f64) * 0.25 + f64::from(gi) / 7.0),
            });
        }
    }
    let mut state = seed | 1;
    for i in (1..out.len()).rev() {
        let j = (next(&mut state) % (i as u64 + 1)) as usize;
        out.swap(i, j);
    }
    out
}

fn push() -> RangePush {
    RangePush {
        op: RangeAggOp::Sum,
        func: PushedRangeFn::Increase,
        selector: 0,
        metric_name: Some("m".to_string()),
        grouping: None,
        grid: Grid {
            start_ms: START_MS,
            step_ms: STEP_MS,
            points: STEPS,
            lookback_ms: 300_000,
            later_ms: Some(0),
        },
        range_ms: 6 * 3_600_000,
        table: None,
    }
}

/// Each node's steps: labels and value bits.
fn digest(nodes: &[PushedNode]) -> u64 {
    let mut hasher = xxhash_rust::xxh64::Xxh64::new(0);
    for node in nodes {
        for step in &node.vectors() {
            for sample in step {
                for (name, value) in sample.labels.0.iter() {
                    hasher.update(name.as_bytes());
                    hasher.update(&[0]);
                    hasher.update(value.as_bytes());
                    hasher.update(&[1]);
                }
                hasher.update(&sample.t_ms.to_le_bytes());
                hasher.update(&sample.v.to_bits().to_le_bytes());
            }
            hasher.update(&[2]);
        }
        hasher.update(&[3]);
    }
    hasher.digest()
}

fn main() {
    let mut args = std::env::args().skip(1);
    let shape = args.next().expect("a shape");
    let reps: usize = args
        .next()
        .map(|s| s.parse().expect("a count of reads"))
        .unwrap_or(5);
    let inputs: Vec<Vec<RangeAggRow>> = match shape.as_str() {
        "q1" => vec![rows(200, 0x5eed_0001)],
        "q4" => vec![rows(118, 0x5eed_0002), rows(118, 0x5eed_0003)],
        _ => panic!("unknown shape {shape}"),
    };
    let push = push();
    let cancel = CancelToken::never();
    let read = |input: Vec<Vec<RangeAggRow>>| -> Vec<PushedNode> {
        input
            .into_iter()
            .map(
                |rows| match range_node(&push, vec![(0, rows)], true, &cancel) {
                    Ok(RangeOutcome::Node(n)) => n,
                    other => panic!("a node: {other:?}"),
                },
            )
            .collect()
    };
    let mut times = Vec::with_capacity(reps);
    let mut answer = None;
    for _ in 0..reps {
        let input = inputs.clone();
        let start = std::time::Instant::now();
        let nodes = read(input);
        times.push(start.elapsed().as_secs_f64() * 1e3);
        let digested = digest(&nodes);
        assert!(
            answer.is_none_or(|x| x == digested),
            "the answer changed between runs"
        );
        answer = Some(digested);
    }
    let input = inputs.clone();
    ALLOCATIONS.store(0, Ordering::Relaxed);
    COUNTING.store(true, Ordering::Relaxed);
    let nodes = read(input);
    COUNTING.store(false, Ordering::Relaxed);
    let allocations = ALLOCATIONS.load(Ordering::Relaxed);
    drop(nodes);
    times.sort_by(f64::total_cmp);
    println!(
        "range_node_{shape}\t{:.3}\t{allocations}\t{:016x}",
        times[times.len() / 2],
        answer.expect("at least one read")
    );
}
