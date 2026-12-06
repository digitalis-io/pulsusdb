#!/usr/bin/env bash
# Issue #917, gate E1: the in-process evaluation time of seven queries over
# a generated fixture with the label shape of G3's metric, at two revisions.
#
#   ci/gates/series_first_bench.sh BASE NEW
#
# BASE and NEW are revisions of this repository. Each is extracted into its
# own directory; NEW's crates/pulsus-promql/examples/series_first_bench.rs is
# copied into BASE's, and the program is built at each revision into its own
# build directory, in release. Each query then runs in six pairs of fresh
# processes, the order within a pair alternating, each process timing five
# evaluations and keeping the median. Every process runs with the allocator
# setting the server sets when the read cache's budget is above 0.
#
# Pass (plan section 7, E1): NEW's median for `g3` and `sum_by_le` at most
# 60 ms, for `rate` at most 200 ms; for `rate1m_x2`, `topk` and
# `instant_sum` the median paired difference NEW - BASE at most
# max(spread, 3 % of BASE's median), where spread is the median absolute
# difference between consecutive BASE runs. For every query, a spread
# above 5 % of BASE's median makes the run inconclusive: run it again.
# `sum_without_le` is reported only. Every query's answer must be the same
# at both revisions.
#
# Environment: BENCH_WORK, a directory for the extracted trees, the build
# directories and the raw runs (default: a new directory under TMPDIR);
# BENCH_PAIRS (default 6).
#
# Exits 0 on a pass, 1 on a fail, 2 when inconclusive.
set -euo pipefail

base_rev="${1:?usage: series_first_bench.sh BASE NEW}"
new_rev="${2:?usage: series_first_bench.sh BASE NEW}"
repo="$(git rev-parse --show-toplevel)"
work="${BENCH_WORK:-$(mktemp -d)}"
pairs="${BENCH_PAIRS:-6}"
mkdir -p "$work"

for side in base new; do
  rev="$base_rev"
  [ "$side" = new ] && rev="$new_rev"
  rm -rf "$work/$side"
  mkdir -p "$work/$side"
  git -C "$repo" archive "$rev" | tar -x -C "$work/$side"
done
mkdir -p "$work/base/crates/pulsus-promql/examples"
cp "$work/new/crates/pulsus-promql/examples/series_first_bench.rs" \
  "$work/base/crates/pulsus-promql/examples/series_first_bench.rs"
for side in base new; do
  (cd "$work/$side" &&
    CARGO_TARGET_DIR="$work/target-$side" cargo build --release --quiet \
      -p pulsus-promql --example series_first_bench)
done

queries=(g3 sum_by_le rate sum_without_le rate1m_x2 topk instant_sum)
raw="$work/runs.tsv"
printf 'query\tpair\tside\tmedian_ms\tdigest\n' >"$raw"
run() { # side query pair
  MALLOC_MMAP_THRESHOLD_=65536 MALLOC_MMAP_MAX_=32765 \
    "$work/target-$1/release/examples/series_first_bench" "$2" 5 |
    awk -v side="$1" -v pair="$3" -F'\t' '{print $1"\t"pair"\t"side"\t"$2"\t"$3}' >>"$raw"
}
for q in "${queries[@]}"; do
  for pair in $(seq 1 "$pairs"); do
    if [ $((pair % 2)) -eq 1 ]; then
      run base "$q" "$pair"
      run new "$q" "$pair"
    else
      run new "$q" "$pair"
      run base "$q" "$pair"
    fi
  done
done

exec python3 -I - "$raw" <<'PY'
import statistics
import sys

rows = [l.rstrip("\n").split("\t") for l in open(sys.argv[1])][1:]
by = {}
for q, pair, side, ms, digest in rows:
    by.setdefault(q, {}).setdefault(side, []).append((int(pair), float(ms), digest))

verdict = 0
print("query\tbase_median_ms\tnew_median_ms\tmedian_diff_ms\tspread_ms\tsame_answer\tcondition\tresult")
for q, sides in by.items():
    base = [ms for _, ms, _ in sorted(sides["base"])]
    new = [ms for _, ms, _ in sorted(sides["new"])]
    same = len({d for _, _, d in sides["base"] + sides["new"]}) == 1
    bm, nm = statistics.median(base), statistics.median(new)
    diff = statistics.median([n - b for n, b in zip(new, base)])
    spread = statistics.median([abs(base[i + 1] - base[i]) for i in range(len(base) - 1)])
    # Every query's run is inconclusive when BASE's spread passes 5 % of
    # its median.
    void = spread > 0.05 * bm
    if q in ("g3", "sum_by_le"):
        cond, ok = "new median <= 60 ms", nm <= 60.0
    elif q == "rate":
        cond, ok = "new median <= 200 ms", nm <= 200.0
    elif q == "sum_without_le":
        cond, ok = "reported", True
    else:
        bound = max(spread, 0.03 * bm)
        cond = f"median diff <= {bound:.3f} ms"
        ok = diff <= bound
    result = "inconclusive" if void else ("pass" if ok and same else "fail")
    if result == "fail":
        verdict = 1
    elif result == "inconclusive" and verdict == 0:
        verdict = 2
    print(f"{q}\t{bm:.3f}\t{nm:.3f}\t{diff:.3f}\t{spread:.3f}\t{same}\t{cond}\t{result}")
print(["pass", "fail", "inconclusive"][verdict])
sys.exit(verdict)
PY
