#!/usr/bin/env bash
# Every test of a suite divided into parts (ci/suites/<suite>.parts) runs in
# exactly one CI job: the parts' own test lists together are the suite's list
# with no name twice, and each part is run by exactly one step of the workflow
# or line of a live suite list, in a job of its own, with no condition and no
# leave to fail. Run from the repo root.
#
#   ci/checks/suite_parts.sh
#
# SUITE_PARTS names another directory of lists, WORKFLOW another workflow.
set -euo pipefail
export LC_ALL=C

lists="${SUITE_PARTS:-ci/suites}"
workflow="${WORKFLOW:-.github/workflows/ci.yml}"
# Listing the tests needs no optimized build.
export CARGO_PROFILE_DEV_OPT_LEVEL=0
scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT
failed=0
bad() { echo "::error::$*"; failed=1; }
names() { sed -n 's/: test$//p' "$scratch/list" | sort; }

# runs: one line a run of a part, `<job> <always|sometimes> <part> -p <package>
# --test <suite>`. A step is a paragraph of the workflow.
{
  awk -v RS= 'match($0, /(^|\n)  [a-z0-9-]+:\n/) { job = substr($0, RSTART, RLENGTH); gsub(/[ :\n]/, "", job) }
    match($0, /\n +run: ci\/suite-part\.sh [^\n]*/) {
      run = substr($0, RSTART, RLENGTH); sub(/.*suite-part\.sh /, "", run)
      print job, (/\n +(if|continue-on-error):/ ? "sometimes" : "always"), run }' "$workflow"
  awk -F'\t' '!/^#/ && $5 ~ /^ci\/suite-part\.sh / {
      job = FILENAME; sub(/.*\//, "", job); sub(/\.tsv$/, "", job); sub(/^[^ ]* /, "", $5)
      print job, ($3 == "all" ? "always" : "sometimes"), $5 }' "$lists"/*.tsv
} >"$scratch/runs"

for list in "$lists"/*.parts; do
  suite="$(basename "$list" .parts)"
  package="$(basename "$(dirname "$(dirname "$(ls crates/*/tests/"$suite.rs")")")")"
  target="-p $package --test $suite"
  # shellcheck disable=SC2086 # the target is four words
  cargo test $target -- --list >"$scratch/list"
  names >"$scratch/suite"
  [ -s "$scratch/suite" ] || bad "$suite lists no test"
  : >"$scratch/all"
  for part in $(awk '!/^#/ && NF && !seen[$1]++ { print $1 }' "$list") rest; do
    # shellcheck disable=SC2086
    ci/suite-part.sh "$part" $target --list >"$scratch/list"
    names >"$scratch/part"
    [ -s "$scratch/part" ] || bad "$suite: part $part has no test"
    cat "$scratch/part" >>"$scratch/all"
    runs=$(grep -c " $part $target\$" "$scratch/runs" || true)
    [ "$runs" -eq 1 ] || bad "$suite: part $part is run $runs times, not once"
    echo "$suite $part: $(wc -l <"$scratch/part") tests, in $(sed -n "s/ .* $part $target\$//p" "$scratch/runs" | paste -sd' ')"
  done
  while read -r name; do bad "$suite: $name runs in more than one part"; done < <(sort "$scratch/all" | uniq -d)
  while read -r name; do bad "$suite: $name runs in no part"; done < <(sort -u "$scratch/all" | comm -23 "$scratch/suite" -)
  while read -r job; do bad "$suite: $job runs more than one part"; done < <(
    sed -n "s/ .* $target\$//p" "$scratch/runs" | sort | uniq -d)
  while read -r job _; do bad "$suite: its part in $job has a condition or may fail"; done < <(
    grep " sometimes .* $target\$" "$scratch/runs" || true)
done
[ "$failed" -eq 0 ] || exit 1
