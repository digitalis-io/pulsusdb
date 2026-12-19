#!/usr/bin/env bash
# ci/security/sbom-scan.sh NAME TARGET [SYFT ARGS...] : the SBOM of TARGET (a syft source: dir:, file:,
# registry:, docker-archive:) as out/sbom-NAME.{syft,spdx,cdx}.json, and its grype scan as
# out/grype-NAME.json. Exits 1 if any step fails or grype reports a Critical or High vulnerability with
# a fix that security/accepted.toml does not accept (design §2 #18). Every step runs whatever failed
# before it, so one failure never hides another result. With SBOM_REQUIRE_TYPE set (rust-crate,
# go-module), an SBOM holding no package of that type fails too: the product's own dependencies were
# not seen, so a clean result would mean nothing.
set -uo pipefail
name="$1" target="$2"; shift 2
repo="$(cd "$(dirname "$0")/../.." && pwd)"; mkdir -p out; rc=0
fail() { echo "::error::sbom-scan $name: $*"; rc=1; }
syft "$target" "$@" -q -o "syft-json=out/sbom-$name.syft.json" -o "spdx-json=out/sbom-$name.spdx.json" \
  -o "cyclonedx-json=out/sbom-$name.cdx.json" || fail "syft exited $?"
cfg="$(mktemp --suffix .yaml)"
python3 "$repo/ci/security/accepted.py" grype-config "$repo/security/accepted.toml" > "$cfg" || fail "accepted file unreadable"
grype "sbom:out/sbom-$name.syft.json" -c "$cfg" -q -o json --file "out/grype-$name.json" || fail "grype exited $?"
gating='[.matches[] | select(.vulnerability.severity == "Critical" or .vulnerability.severity == "High")
         | select(.vulnerability.fix.state == "fixed")
         | "\(.vulnerability.severity) \(.vulnerability.id) \(.artifact.name) \(.artifact.version) fixed in \(.vulnerability.fix.versions | join(","))"] | unique[]'
# a readable result: exactly one JSON report whose matches each carry the fields the gate reads, with
# values grype 0.124 uses (an empty fix state, as it reports for busybox, means no known fix)
valid='length == 1 and (.[0].matches | type == "array") and all(.[0].matches[];
       (.vulnerability.id | type == "string" and test("\\S")) and (.artifact.name | type == "string" and test("\\S"))
       and (.vulnerability.severity | IN("Negligible", "Low", "Medium", "High", "Critical", "Unknown"))
       and (.vulnerability.fix.state | IN("fixed", "not-fixed", "wont-fix", "unknown", "")))'
if jq -es "$valid" "out/grype-$name.json" >/dev/null 2>&1 && found="$(jq -r "$gating" "out/grype-$name.json")"; then
  [ -z "$found" ] || { printf '%s\n' "$found"; fail "$(printf '%s\n' "$found" | wc -l) fixable Critical/High finding(s)"; }
else fail "no readable grype result"; fi
if [ -n "${SBOM_REQUIRE_TYPE:-}" ]; then
  n="$(jq --arg t "$SBOM_REQUIRE_TYPE" '[.artifacts[]? | select(.type == $t)] | length' "out/sbom-$name.syft.json" 2>/dev/null || echo 0)"
  [ "${n:-0}" -gt 0 ] || fail "no $SBOM_REQUIRE_TYPE packages in the SBOM, so the product's dependencies were not scanned"
fi
exit $rc
