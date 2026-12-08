#!/usr/bin/env bash
# Issue #964 part 1: the evaluation time and allocations of ten query
# shapes, and of a shape-A node's rows read into the node, at two
# revisions.
#
#   ci/gates/eval_shapes_bench.sh BASE NEW
#
# BASE and NEW are revisions of this repository. Each is extracted into its
# own directory; NEW's crates/pulsus-promql/examples/eval_shapes_bench.rs
# and crates/pulsus-read/examples/range_node_bench.rs are copied into
# BASE's, and both programs are built at each revision into its own build
# directory, in release. Each shape then runs in six pairs of fresh
# processes, the order within a pair alternating. Each process times five
# evaluations, keeps the median, and counts the allocations of one more.
# Every run is written to runs.tsv; none is replaced.
#
# Verdict per shape (plan section 5):
#   factor      median(BASE) / median(NEW), at or above the shape's minimum;
#   allocations NEW's count as a fraction of BASE's, at or below the
#               shape's ceiling;
#   answer      every digest equal across all twelve processes;
#   spread      the median absolute difference between consecutive BASE
#               runs. Above 10 % of median(BASE) the whole run is
#               inconclusive: run the script again and keep both outputs.
#
# Environment: BENCH_WORK, a directory for the extracted trees, the build
# directories and the raw runs (default: a new directory under TMPDIR);
# BENCH_PAIRS (default 6).
#
# Not wired into CI. Exits 0 on a pass, 1 on a fail, 2 when inconclusive.
set -euo pipefail

base_rev="${1:?usage: eval_shapes_bench.sh BASE NEW}"
new_rev="${2:?usage: eval_shapes_bench.sh BASE NEW}"
repo="$(git rev-parse --show-toplevel)"
work="${BENCH_WORK:-$(mktemp -d)}"
pairs="${BENCH_PAIRS:-6}"
mkdir -p "$work"

examples=(
  crates/pulsus-promql/examples/eval_shapes_bench.rs
  crates/pulsus-read/examples/range_node_bench.rs
)
for side in base new; do
  rev="$base_rev"
  [ "$side" = new ] && rev="$new_rev"
  rm -rf "${work:?}/$side"
  mkdir -p "$work/$side"
  git -C "$repo" archive "$rev" | tar -x -C "$work/$side"
done
for f in "${examples[@]}"; do
  mkdir -p "$work/base/$(dirname "$f")"
  cp "$work/new/$f" "$work/base/$f"
done
for side in base new; do
  (cd "$work/$side" &&
    CARGO_TARGET_DIR="$work/target-$side" cargo build --release --quiet \
      -p pulsus-promql --example eval_shapes_bench &&
    CARGO_TARGET_DIR="$work/target-$side" cargo build --release --quiet \
      -p pulsus-read --example range_node_bench)
done

# shape, program, the program's argument
shapes=(
  "q1p eval_shapes_bench q1p"
  "q1 eval_shapes_bench q1"
  "q2 eval_shapes_bench q2"
  "q2b eval_shapes_bench q2b"
  "q3 eval_shapes_bench q3"
  "q4p eval_shapes_bench q4p"
  "q4 eval_shapes_bench q4"
  "q5 eval_shapes_bench q5"
  "q6 eval_shapes_bench q6"
  "q7 eval_shapes_bench q7"
  "range_node_q1 range_node_bench q1"
  "range_node_q4 range_node_bench q4"
)
raw="$work/runs.tsv"
printf 'shape\tpair\tside\tmedian_ms\tallocations\tdigest\n' >"$raw"
run() { # side shape program argument pair
  "$work/target-$1/release/examples/$3" "$4" 5 |
    awk -v side="$1" -v shape="$2" -v pair="$5" -F'\t' \
      '{print shape"\t"pair"\t"side"\t"$2"\t"$3"\t"$4}' >>"$raw"
}
for entry in "${shapes[@]}"; do
  read -r shape program argument <<<"$entry"
  for pair in $(seq 1 "$pairs"); do
    if [ $((pair % 2)) -eq 1 ]; then
      run base "$shape" "$program" "$argument" "$pair"
      run new "$shape" "$program" "$argument" "$pair"
    else
      run new "$shape" "$program" "$argument" "$pair"
      run base "$shape" "$program" "$argument" "$pair"
    fi
  done
done

exec python3 -I - "$raw" <<'PY'
import statistics
import sys

# shape: (minimum factor, allocation ceiling as a fraction of BASE's)
GATE = {
    "q1p": (1.5, 0.45),
    "q1": (2.1, 0.40),
    "q2": (1.2, 0.60),
    "q2b": (1.2, 0.60),
    "q3": (2.1, 0.20),
    "q4p": (1.5, 0.35),
    "q4": (1.8, 0.30),
    "q5": (1.8, 0.90),
    "q6": (1.5, 0.60),
    "q7": (1.9, 0.30),
    "range_node_q1": (1.2, 0.05),
    "range_node_q4": (1.2, 0.05),
}

rows = [l.rstrip("\n").split("\t") for l in open(sys.argv[1])][1:]
by = {}
for shape, pair, side, ms, allocations, digest in rows:
    by.setdefault(shape, {}).setdefault(side, []).append(
        (int(pair), float(ms), int(allocations), digest)
    )

verdict = 0
print(
    "shape\tbase_median_ms\tnew_median_ms\tfactor\tmin_factor\t"
    "base_allocations\tnew_allocations\tfraction\tceiling\tspread_pct\tsame_answer\tresult"
)
for shape, (minimum, ceiling) in GATE.items():
    sides = by[shape]
    base = [ms for _, ms, _, _ in sorted(sides["base"])]
    new = [ms for _, ms, _, _ in sorted(sides["new"])]
    base_allocs = {a for _, _, a, _ in sides["base"]}
    new_allocs = {a for _, _, a, _ in sides["new"]}
    ba, na = max(base_allocs), max(new_allocs)
    same = len({d for _, _, _, d in sides["base"] + sides["new"]}) == 1
    bm, nm = statistics.median(base), statistics.median(new)
    factor = bm / nm
    fraction = na / ba
    spread = statistics.median([abs(base[i + 1] - base[i]) for i in range(len(base) - 1)])
    void = spread > 0.10 * bm
    ok = same and factor >= minimum and fraction <= ceiling
    result = "inconclusive" if void else ("pass" if ok else "fail")
    if result == "fail":
        verdict = 1
    elif result == "inconclusive" and verdict == 0:
        verdict = 2
    print(
        f"{shape}\t{bm:.3f}\t{nm:.3f}\t{factor:.2f}\t{minimum}\t{ba}\t{na}\t"
        f"{fraction:.1%}\t{ceiling:.0%}\t{spread / bm:.1%}\t{same}\t{result}"
    )
print(["pass", "fail", "inconclusive"][verdict])
sys.exit(verdict)
PY
