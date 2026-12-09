#!/usr/bin/env bash
# Issue #964: the evaluation time and allocations of query shapes at two
# revisions, against the thresholds in NEW's ci/gates/eval_shapes_bench.tsv
# (shape, program, argument, minimum factor, allocation ceiling).
#
#   ci/gates/eval_shapes_bench.sh BASE NEW
#
# BASE and NEW are revisions of this repository. Each is extracted into its
# own directory; NEW's example programs are copied into BASE's, and each
# program a row names is built at each revision into its own build
# directory, in release. Each shape then runs in pairs of fresh processes,
# the order within a pair alternating. Each process times five
# evaluations, keeps the median, and counts the allocations of one more.
# Every run is written to runs.tsv; none is replaced.
#
# Verdict per shape. Each pair gives a ratio, BASE's time / NEW's time;
# the factor is their median, and [lo, hi] the distribution-free 95 %
# interval of that median: the k-th smallest and k-th largest ratio,
# k = max(1, floor((n - 1.96 sqrt(n)) / 2)) over n pairs. Every shape
# needs every digest equal and NEW's allocations at most the ceiling times
# BASE's. Then, for a numeric minimum (1.00 or more; a shape whose code
# changes must not be slower):
#   pass          lo >= the minimum;
#   fail          hi < the minimum;
#   inconclusive  otherwise: rerun with more pairs (BENCH_PAIRS).
# For "unchanged" (a shape whose path does not reach the changed code):
# allocations exactly equal, and fail when hi < 1.00, else pass.
#
# Self-test: BENCH_NEW_SLOW_PCT=p makes every NEW run p percent slower
# (the program spins for that share of its own time). Run with BASE = NEW
# to see what the gate does with a slowdown of p percent.
# The run fails when any shape fails; else it is inconclusive when any
# shape is; else it passes. Every output is kept.
#
# Environment: BENCH_WORK, a directory for the extracted trees, the build
# directories and the raw runs (default: a new directory under TMPDIR);
# BENCH_PAIRS (default 20).
#
# Not wired into CI. Exits 0 on a pass, 1 on a fail, 2 when inconclusive.
set -euo pipefail

base_rev="${1:?usage: eval_shapes_bench.sh BASE NEW}"
new_rev="${2:?usage: eval_shapes_bench.sh BASE NEW}"
repo="$(git rev-parse --show-toplevel)"
work="${BENCH_WORK:-$(mktemp -d)}"
pairs="${BENCH_PAIRS:-20}"
mkdir -p "$work"

for side in base new; do
  rev="$base_rev"
  [ "$side" = new ] && rev="$new_rev"
  rm -rf "${work:?}/$side"
  mkdir -p "$work/$side"
  git -C "$repo" archive "$rev" | tar -x -C "$work/$side"
done
gate="$work/new/ci/gates/eval_shapes_bench.tsv"
# program -> crate
crate_of() { case "$1" in eval_shapes_bench) echo pulsus-promql ;; range_node_bench) echo pulsus-read ;; esac; }
programs=$(awk -F'\t' 'NF && $1 !~ /^#/ {print $2}' "$gate" | sort -u)
for program in $programs; do
  f="crates/$(crate_of "$program")/examples/$program.rs"
  mkdir -p "$work/base/$(dirname "$f")"
  cp "$work/new/$f" "$work/base/$f"
  for side in base new; do
    (cd "$work/$side" &&
      CARGO_TARGET_DIR="$work/target-$side" cargo build --release --quiet \
        -p "$(crate_of "$program")" --example "$program")
  done
done

raw="$work/runs.tsv"
printf 'shape\tpair\tside\tmedian_ms\tallocations\tdigest\n' >"$raw"
run() { # side shape program argument pair
  slow=0
  [ "$1" = new ] && slow="${BENCH_NEW_SLOW_PCT:-0}"
  BENCH_SLOW_PCT="$slow" "$work/target-$1/release/examples/$3" "$4" 5 |
    awk -v side="$1" -v shape="$2" -v pair="$5" -F'\t' \
      '{print shape"\t"pair"\t"side"\t"$2"\t"$3"\t"$4}' >>"$raw"
}
while IFS=$'\t' read -r shape program argument _ _; do
  case "$shape" in ''|'#'*) continue ;; esac
  for pair in $(seq 1 "$pairs"); do
    if [ $((pair % 2)) -eq 1 ]; then
      run base "$shape" "$program" "$argument" "$pair"
      run new "$shape" "$program" "$argument" "$pair"
    else
      run new "$shape" "$program" "$argument" "$pair"
      run base "$shape" "$program" "$argument" "$pair"
    fi
  done
done <"$gate"

exec python3 -I - "$raw" "$gate" <<'PY'
import statistics
import sys

gate = {}
for line in open(sys.argv[2]):
    f = line.rstrip("\n").split("\t")
    if f[0] and not f[0].startswith("#"):
        gate[f[0]] = (None if f[3] == "unchanged" else float(f[3]), float(f[4]))

by = {}
for row in [l.rstrip("\n").split("\t") for l in open(sys.argv[1])][1:]:
    shape, pair, side, ms, allocations, digest = row
    by.setdefault(shape, {}).setdefault(side, {})[int(pair)] = (float(ms), int(allocations), digest)

fails = voids = 0
print("shape\tbase_median_ms\tnew_median_ms\tfactor\tlo\thi\tmin_factor\t"
      "base_allocations\tnew_allocations\tfraction\tceiling\tsame_answer\tresult")
for shape, (minimum, ceiling) in gate.items():
    b, n = by[shape]["base"], by[shape]["new"]
    ratios = sorted(b[p][0] / n[p][0] for p in b)
    count = len(ratios)
    k = max(1, int((count - 1.96 * count ** 0.5) / 2))
    factor, lo, hi = statistics.median(ratios), ratios[k - 1], ratios[count - k]
    ba = max(v[1] for v in b.values())
    na = max(v[1] for v in n.values())
    same = len({v[2] for v in list(b.values()) + list(n.values())}) == 1
    if minimum is None:
        result = "fail" if not same or na != ba or hi < 1.0 else "pass"
    elif not same or na / ba > ceiling or hi < minimum:
        result = "fail"
    elif lo >= minimum:
        result = "pass"
    else:
        result = "inconclusive"
    voids += result == "inconclusive"
    fails += result == "fail"
    print(f"{shape}\t{statistics.median(v[0] for v in b.values()):.3f}\t"
          f"{statistics.median(v[0] for v in n.values()):.3f}\t{factor:.3f}\t{lo:.3f}\t{hi:.3f}\t"
          f"{minimum}\t{ba}\t{na}\t{na / ba:.1%}\t{ceiling:.0%}\t{same}\t{result}")
verdict = 1 if fails else (2 if voids else 0)
print(["pass", "fail", "inconclusive"][verdict])
sys.exit(verdict)
PY
