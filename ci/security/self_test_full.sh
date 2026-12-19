#!/usr/bin/env bash
# ci/security/self_test_full.sh : the full scan's own gate (sbom-scan.sh, design §2 #18) on a planted
# input and its twins, with this repository's scripts. Run first in the full scan. Same file in both
# repositories.
set -uo pipefail
repo="$(cd "$(dirname "$0")/../.." && pwd)"; tmp="$(mktemp -d)"; today="$(date -u +%F)"; bad=0
expect() { # expect NAME WANT(fail|pass) PATTERN -- COMMAND...
  local name="$1" want="$2" pat="$3"; shift 4
  out="$("$@" 2>&1)"; rc=$?
  if { [ "$want" = fail ] && [ $rc -ne 0 ] && grep -q -- "$pat" <<<"$out"; } || { [ "$want" = pass ] && [ $rc -eq 0 ]; }
  then echo "ok   $name ($want, exit $rc)"; else echo "FAIL $name: wanted $want${pat:+ with '$pat'}, got exit $rc"; echo "$out" | tail -5; bad=1; fi
}
# copies of this repository's scripts, each with its own accepted file
for c in none all one expired; do
  mkdir -p "$tmp/$c/ci/security" "$tmp/$c/security"; cp "$repo/ci/security/"{sbom-scan.sh,accepted.py,findings.py} "$tmp/$c/ci/security/"
done
printf '# none\n' > "$tmp/none/security/accepted.toml"
acc() { printf '[[accepted]]\nid = "%s"\npackage = "golang.org/x/text"\nreason = "self-test"\nrecorded = %s\nexpires = %s\n\n' "$1" "$2" "$3"; }
soon="$(date -u -d '+30 days' +%F)"
for id in GHSA-69ch-w2m2-3vjp GO-2026-5970 GO-2026-6629; do acc $id "$today" "$soon"; done > "$tmp/all/security/accepted.toml"
acc GHSA-69ch-w2m2-3vjp "$today" "$soon" > "$tmp/one/security/accepted.toml"
for id in GHSA-69ch-w2m2-3vjp GO-2026-5970 GO-2026-6629; do acc $id 2026-01-01 2026-01-02; done > "$tmp/expired/security/accepted.toml"
# planted: a module pinning golang.org/x/text v0.3.7 (GHSA-69ch-w2m2-3vjp, High, fixed in 0.3.8); twin: v0.44.0
for m in vuln:v0.3.7 twin:v0.44.0; do
  mkdir -p "$tmp/${m%%:*}"; printf 'module example.com/planted\n\ngo 1.22\n\nrequire golang.org/x/text %s\n' "${m#*:}" > "$tmp/${m%%:*}/go.mod"
done
scan() { mkdir -p "$tmp/$2" && (cd "$tmp/$2" && "$tmp/$1/ci/security/sbom-scan.sh" planted "dir:$tmp/$3"); }
expect grype-planted fail "High GHSA-69ch-w2m2-3vjp" -- scan none o1 vuln
expect grype-twin pass "" -- scan none o2 twin
expect grype-all-accepted pass "" -- scan all o3 vuln
expect grype-one-accepted fail "High GO-2026-5970" -- scan one o4 vuln
expect grype-accepted-expired fail "High GHSA-69ch-w2m2-3vjp" -- scan expired o5 vuln
rm -rf "$tmp"; exit $bad
