#!/usr/bin/env bash
# Release assets (issue #213): fail unless <dir> holds exactly one .deb, one .rpm and one binary
# archive per release target (.github/release-targets.json, their one owner) and nothing else, then
# write <dir>/SHA256SUMS over all of them.
# Usage: packaging/release-assets.sh <dir>
set -euo pipefail

targets="$(cd "$(dirname "$0")/.." && pwd)/.github/release-targets.json"
cd "${1:?usage: release-assets.sh <dir>}"
suffixes="$(jq -r '.[] | "_\(.arch).deb", ".\(.rpm_arch).rpm", "-linux-\(.arch).tar.gz"' "$targets")"
for s in $suffixes; do
    set -- ./*"$s"
    if [ "$#" -ne 1 ] || [ ! -f "$1" ]; then
        echo "release-assets: FAIL: want one asset ending in $s, found: $*" >&2; exit 1
    fi
done
want="$(wc -w <<< "$suffixes")"
n="$(find . -mindepth 1 -maxdepth 1 | wc -l)"
[ "$n" -eq "$want" ] || { echo "release-assets: FAIL: want $want entries, found $n" >&2; exit 1; }
sha256sum ./*.deb ./*.rpm ./*.tar.gz > SHA256SUMS
