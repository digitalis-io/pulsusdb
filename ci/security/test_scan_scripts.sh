#!/usr/bin/env bash
# ci/security/test_scan_scripts.sh : the full-scan scripts keep going after a failure. Each scanner is
# replaced by a stub that writes its output file; one run per scanner makes that one fail. Every run
# must still produce every other output, name the failed scanner, and exit 1; with no failure, exit 0.
# Same file in both repositories; the scanner list is read from this repository's scan-source.sh.
set -uo pipefail; export LC_ALL=C
repo="$(cd "$(dirname "$0")/../.." && pwd)"; tmp="$(mktemp -d)"; bad=0
mkdir -p "$tmp/bin"
cat > "$tmp/bin/stub" <<'STUB'
#!/usr/bin/env bash
# write each output named in the arguments, then fail if this tool is the planted one
tool="$(basename "$0")"; prev=""
for a in "$@"; do
  case "$prev" in --report-path|--file|-o) [ "${a#*=}" != "$a" ] && f="${a#*=}" || f="$a"; mkdir -p "$(dirname "$f")"; echo '{"matches":[]}' > "$f";;
    --save_path) mkdir -p "$a/example.com/m"; echo "MIT text" > "$a/example.com/m/LICENSE";; esac  # go-licenses save: a directory of texts
  case "$a" in syft-json=*|spdx-json=*|cyclonedx-json=*) f="${a#*=}"; mkdir -p "$(dirname "$f")"; echo '{}' > "$f";; esac
  prev="$a"
done
[ "$tool" = cargo-deny ] && echo '{"type":"summary","fields":{}}' >&2  # a run that ends with its summary
[ "$tool" = go-licenses ] && [ "${1:-}" = report ] && echo "m,u,MIT"
[ "$tool" = govulncheck ] && echo '{"config":{"scanner_name":"govulncheck"}}'
[ "${FAIL_TOOL:-}" = "$tool" ] && { echo "planted failure in $tool"; echo "planted failure in $tool" >&2; exit 3; }
exit 0
STUB
chmod +x "$tmp/bin/stub"
tools="cargo-deny gitleaks cargo-about syft grype govulncheck go-licenses"
for t in $tools; do ln -s stub "$tmp/bin/$t"; done
run() { # run FAIL_TOOL : a fresh copy of the repository's scripts, scanned with the stubs
  rm -rf "$tmp/r"; mkdir -p "$tmp/r"; cp -r "$repo/ci" "$repo/security" "$tmp/r/"
  for f in deny.toml about.toml go.mod Cargo.toml; do [ -e "$repo/$f" ] && cp "$repo/$f" "$tmp/r/"; done
  mkdir -p "$tmp/r/.github"; cp "$repo/.github/release-targets.json" "$tmp/r/.github/"
  printf '#!/bin/sh\nexit 0\n' > "$tmp/r/ci/security/self_test_full.sh"
  (cd "$tmp/r" && FAIL_TOOL="$1" RUNNER_TEMP="$tmp" PATH="$tmp/bin:$PATH" ci/security/scan-source.sh) > "$tmp/log" 2>&1; echo $?
}
base="$(run none)"; [ "$base" = 0 ] || { echo "FAIL no planted failure: exit $base"; tail -5 "$tmp/log"; bad=1; }
expected="$(cd "$tmp/r/out" && find . -type f | sort)"
# the stages agree on names: what the scan writes is what the release report reads (no input of the
# report missing) and what publication lists in its checksum list (each top-level output is one of the
# contract's release assets, ci/security/assets.json, which publication reads)
eco="$("$repo/ci/security/detect.sh" ecosystem)"
mkdir -p "$tmp/in"; cp -r "$tmp/r/out" "$tmp/in/security-source"
"$repo/ci/security/release-report.py" "$tmp/in" "$tmp/rep" --ecosystem "$eco" --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$repo/security/accepted.toml" > /dev/null 2>&1
lost="$(jq -r '.not_scanned[] | select(test("licen|govulncheck|cargo-deny|secrets|gitleaks|grype-source|sbom-source"; "i"))' "$tmp/rep/assets/security-report.json" 2>/dev/null)"
# publication's own matcher: the lines of its step between the "ours" markers, run as they are
yq '.jobs.security-publish.steps[] | select(.name == "Attach to the Release") | .run' "$repo/.github/workflows/release.yml" |
  sed -n '/--- ours: begin/,/--- ours: end/p' > "$tmp/ours.sh"
unlisted="$(cd "$repo" && source "$tmp/ours.sh" && cd "$tmp/r/out" && for f in *; do ours "$f" || echo "$f"; done)"; matcher=$?
if [ -s "$tmp/rep/assets/security-report.json" ] && [ -z "$lost" ] && [ -s "$tmp/ours.sh" ] && [ "$matcher" = 0 ] && [ -z "$unlisted" ]; then echo "ok   the scan's outputs are the report's inputs and publication's names"
else echo "FAIL the stages disagree: report missing [${lost//$'\n'/; }], publication does not list [${unlisted//$'\n'/ }]"; bad=1; fi
for t in $tools; do
  grep -q "$t" "$repo/ci/security/scan-source.sh" "$repo/ci/security/sbom-scan.sh" "$repo/ci/security/go-gates.sh" 2>/dev/null || continue
  [ "$t" = govulncheck ] || [ "$t" = go-licenses ] && [ "$("$repo/ci/security/detect.sh" go)" = false ] && continue
  rc="$(run "$t")"; got="$(cd "$tmp/r/out" && find . -type f | sort)"
  missing="$(comm -23 <(echo "$expected") <(echo "$got") | tr '\n' ' ')"
  # a failed govulncheck leaves no report (a cut-short stream would read as clean); everything else is written
  [ "$t" = govulncheck ] && { [ -z "$(cd "$tmp/r/out" && find . -name 'govulncheck-linux-*.json')" ] || missing="govulncheck report kept"
    missing="$(tr ' ' '\n' <<< "$missing" | grep -v '^\./govulncheck-linux-.*\.json$' | tr '\n' ' ' | sed 's/ *$//')"; }
  if [ "$rc" = 1 ] && grep -q "planted failure in $t" "$tmp/log" && grep -q "::error::" "$tmp/log" && [ -z "$missing" ]; then echo "ok   $t fails: exit 1, every other output written"
  else echo "FAIL $t: exit $rc, missing: ${missing:-none}"; tail -5 "$tmp/log"; bad=1; fi
done
# the full scan's self-test against a stand-in scanner: it passes whatever id the vulnerability data gives
# the planted module's other findings (an advisory's id changes when it gains an alias), and fails on a
# scanner that does not find the planted one, or does not apply the accepted file as written
mkdir -p "$tmp/scanner"
cat > "$tmp/scanner/syft" <<'STUB'
#!/usr/bin/env python3
import os, sys
planted = "x/text v0.3.7" in open(sys.argv[1].removeprefix("dir:") + "/go.mod").read()
for name in (a.split("=", 1)[1] for a in sys.argv if "-json=" in a):
    os.makedirs(os.path.dirname(name), exist_ok=True); open(name, "w").write("planted" if planted else "clean")
STUB
cat > "$tmp/scanner/grype" <<'STUB'
#!/usr/bin/env python3
import json, os, sys
mode, args = os.environ["SCANNER"], sys.argv
accepted = open(args[args.index("-c") + 1]).read()
ids = ["GHSA-69ch-w2m2-3vjp", "GHSA-new-name-0001", "GO-2026-6629"]
if open(args[1].removeprefix("sbom:")).read() != "planted": ids = []
elif mode == "misses-planted": ids = ids[1:]
if mode == "accepts-all-on-one" and "vulnerability:" in accepted: ids = []
if mode != "ignores-accepted": ids = [i for i in ids if f'"{i}"' not in accepted]
json.dump({"matches": [{"vulnerability": {"id": i, "severity": "High", "fix": {"state": "fixed", "versions": ["9"]}},
                        "artifact": {"name": "golang.org/x/text", "version": "v0.3.7"}} for i in ids]}, open(args[args.index("--file") + 1], "w"))
STUB
chmod +x "$tmp/scanner/"*
for case in renamed-finding:0 misses-planted:1 ignores-accepted:1 accepts-all-on-one:1; do
  SCANNER="${case%:*}" PATH="$tmp/scanner:$PATH" "$repo/ci/security/self_test_full.sh" > "$tmp/log" 2>&1; rc=$?
  if [ "$rc" = "${case#*:}" ]; then echo "ok   self-test, scanner ${case%:*}: exit $rc"
  else echo "FAIL self-test, scanner ${case%:*}: exit $rc, wanted ${case#*:}"; cat "$tmp/log"; bad=1; fi
done
rm -rf "$tmp"; exit $bad
