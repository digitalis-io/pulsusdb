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
# the gate is findings.py's (the release report reads the same rules): a readable result, and no
# fixable Critical/High finding not accepted
found="$(python3 "$repo/ci/security/findings.py" grype-gate "out/grype-$name.json")"; g=$?
case "$g" in
  0) ;;
  1) printf '%s\n' "$found"; fail "$(printf '%s\n' "$found" | wc -l) fixable Critical/High finding(s)";;
  *) fail "no readable grype result";;
esac
if [ -n "${SBOM_REQUIRE_TYPE:-}" ]; then
  python3 "$repo/ci/security/findings.py" sbom-has-type "out/sbom-$name.syft.json" "$SBOM_REQUIRE_TYPE" ||
    fail "no $SBOM_REQUIRE_TYPE packages in the SBOM, so the product's dependencies were not scanned"
fi
exit $rc
