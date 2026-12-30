#!/usr/bin/env bash
# Runs one part of a test suite that is divided over CI jobs:
#
#   ci/suite-part.sh <part> -p <package> --test <suite> [libtest argument...]
#
# <part> is named in ci/suites/<suite>.parts, or is `rest`. The list has one
# or more lines a part: its name, then the test-name filters it takes,
# separated by spaces; `#` lines are comments. `rest` has no line: it takes
# every test no filter matches, so a new test always has a part. Tests that
# share a loaded database belong in one part. ci/checks/suite_parts.sh checks
# the parts and the jobs. SUITE_PARTS names another directory of lists.
set -euo pipefail

usage="usage: ci/suite-part.sh <part> -p <package> --test <suite> [libtest argument...]"
[ "$#" -ge 5 ] && [ "$2" = -p ] && [ "$4" = --test ] || { echo "::error::$usage"; exit 1; }
part="$1" package="$3" suite="$5"
shift 5
list="${SUITE_PARTS:-$(cd "$(dirname "$0")" && pwd)/suites}/$suite.parts"

filters=()
while read -r name line_filters; do
  case "$name" in '' | '#'*) continue ;; esac
  read -ra words <<<"$line_filters"
  [ "${#words[@]}" -gt 0 ] || { echo "::error::$list: a line of $name has no filter"; exit 1; }
  if [ "$part" = rest ]; then
    for word in "${words[@]}"; do filters+=(--skip "$word"); done
  elif [ "$part" = "$name" ]; then
    filters+=("${words[@]}")
  fi
done <"$list"
[ "${#filters[@]}" -gt 0 ] || { echo "::error::$list has no part '$part'"; exit 1; }

exec cargo test -p "$package" --test "$suite" -- "${filters[@]}" "$@"
