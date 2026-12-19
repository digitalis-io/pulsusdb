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
  case "$prev" in --report-path|--file|-o|--save_path) [ "${a#*=}" != "$a" ] && f="${a#*=}" || f="$a"; mkdir -p "$(dirname "$f")"; echo '{"matches":[]}' > "$f";; esac
  case "$a" in syft-json=*|spdx-json=*|cyclonedx-json=*) f="${a#*=}"; mkdir -p "$(dirname "$f")"; echo '{}' > "$f";; esac
  prev="$a"
done
[ "$tool" = cargo-deny ] && echo '{}' >&2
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
  for f in deny.toml about.toml go.mod; do [ -e "$repo/$f" ] && cp "$repo/$f" "$tmp/r/"; done
  printf '#!/bin/sh\nexit 0\n' > "$tmp/r/ci/security/self_test_full.sh"
  (cd "$tmp/r" && FAIL_TOOL="$1" RUNNER_TEMP="$tmp" PATH="$tmp/bin:$PATH" ci/security/scan-source.sh) > "$tmp/log" 2>&1; echo $?
}
base="$(run none)"; [ "$base" = 0 ] || { echo "FAIL no planted failure: exit $base"; tail -5 "$tmp/log"; bad=1; }
expected="$(cd "$tmp/r/out" && find . -type f | sort)"
for t in $tools; do
  grep -q "$t" "$repo/ci/security/scan-source.sh" "$repo/ci/security/sbom-scan.sh" "$repo/ci/security/go-gates.sh" 2>/dev/null || continue
  [ "$t" = govulncheck ] || [ "$t" = go-licenses ] && [ ! -e "$repo/go.mod" ] && continue
  rc="$(run "$t")"; got="$(cd "$tmp/r/out" && find . -type f | sort)"
  missing="$(comm -23 <(echo "$expected") <(echo "$got") | tr '\n' ' ')"
  # a failed govulncheck leaves no report (a cut-short stream would read as clean); everything else is written
  [ "$t" = govulncheck ] && { [ -z "$(cd "$tmp/r/out" && find . -name 'govulncheck-linux-*.json')" ] || missing="govulncheck report kept"
    missing="$(tr ' ' '\n' <<< "$missing" | grep -v '^\./govulncheck-linux-.*\.json$' | tr '\n' ' ' | sed 's/ *$//')"; }
  if [ "$rc" = 1 ] && grep -q "planted failure in $t" "$tmp/log" && grep -q "::error::" "$tmp/log" && [ -z "$missing" ]; then echo "ok   $t fails: exit 1, every other output written"
  else echo "FAIL $t: exit $rc, missing: ${missing:-none}"; tail -5 "$tmp/log"; bad=1; fi
done
rm -rf "$tmp"; exit $bad
