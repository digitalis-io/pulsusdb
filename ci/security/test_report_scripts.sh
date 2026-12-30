#!/usr/bin/env bash
# ci/security/test_report_scripts.sh : the release report keeps reporting after each
# kind of failure. A stand-in for gh; synthetic inputs made at run time.
# Runs on every PR (no network, about a second).
set -uo pipefail; export LC_ALL=C
repo="$(cd "$(dirname "$0")/../.." && pwd)"; t="$(mktemp -d)"; bad=0
ok() { echo "ok   $1"; }; no() { echo "FAIL $1"; bad=1; }
check() { if eval "$2"; then ok "$1"; else no "$1"; fi; }
mkdir -p "$t/bin"
cat > "$t/bin/gh" <<'GH'
#!/usr/bin/env bash
echo "gh $*" >> "$T/gh.log"
case "$1 $2" in
  "api -X") kind="${*##*/}"; page=1; for x in "$@"; do case "$x" in page=*) page="${x#page=}";; esac; done
     [ "$kind" = analyses ] && { echo '[{"category":"/language:rust","error":"","created_at":"2026-12-18T00:00:00Z"}]'; exit 0; }
     [ "$page" = 2 ] && [ -n "${CQ_FAIL_PAGE2:-}" ] && { echo "HTTP 502" >&2; exit 1; }
     last="${CQ_PAGES:-2}"; [ "$page" -gt "$last" ] && { echo '[]'; exit 0; }
     n=100; [ -n "${CQ_PAGES:-}" ] && [ "$page" = "$last" ] && n=1
     jq -nc --argjson p "$page" --argjson n "$n" '[range(0; $n) | {rule: {id: "rust/r\(.)", security_severity_level: "high"}, html_url: "https://github.com/x/y/security/code-scanning/\($p * 1000 + .)"}]'; exit 0;;
esac; exit 2
GH
chmod +x "$t/bin/gh"
export T="$t" PATH="$t/bin:$PATH"
# release report: with no input at all it still writes the report, names every missing input, exits 1
"$repo/ci/security/release-report.py" "$t/none" "$t/o1" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$repo/security/accepted.toml" >/dev/null; rc=$?
check "report with no inputs: written, exit 1" '[ $rc = 1 ] && grep -q "Not scanned:" "$t/o1/notes-section.md" && [ -s "$t/o1/assets/y-1.0.0.openvex.json" ]'

# release report: an accepted finding matched in the image becomes a not_affected VEX statement on its platform digest
mkdir -p "$t/in/security-image-amd64" "$t/in/digests-amd64"; touch "$t/in/digests-amd64/abc"
echo '{"matches":[],"ignoredMatches":[{"vulnerability":{"id":"CVE-9"},"artifact":{"name":"z"}}]}' > "$t/in/security-image-amd64/grype-image-linux-amd64.json"
printf '[[accepted]]\nid = "CVE-9"\npackage = "z"\nreason = "r"\nrecorded = %s\nexpires = %s\nstatus = "not_affected"\njustification = "vulnerable_code_not_in_execute_path"\n' "$(date -u +%F)" "$(date -u -d '+30 days' +%F)" > "$t/acc.toml"
"$repo/ci/security/release-report.py" "$t/in" "$t/o2" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null
check "VEX statement for the matched acceptance" 'jq -e ".statements[0].vulnerability.name == \"CVE-9\" and .statements[0].status == \"not_affected\" and (.statements[0].products | map(.\"@id\") | index(\"pkg:oci/y@sha256:abc?repository_url=ghcr.io/x/y\") != null)" "$t/o2/assets/y-1.0.0.openvex.json" >/dev/null'

# a source-only match names the release, never the image, even with an index digest known
mkdir -p "$t/src/security-source" "$t/src/digests-amd64"; touch "$t/src/digests-amd64/abc"
echo '{"matches":[],"ignoredMatches":[{"vulnerability":{"id":"CVE-9"},"artifact":{"name":"z"}}]}' > "$t/src/security-source/grype-source.json"
"$repo/ci/security/release-report.py" "$t/src" "$t/o5" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --index-digest sha256:def --accepted "$t/acc.toml" >/dev/null
check "VEX: a source-only match names the release, not the image" 'jq -e ".statements[0].products == [{\"@id\": \"pkg:github/x/y@v1.0.0\"}]" "$t/o5/assets/y-1.0.0.openvex.json" >/dev/null'

# an errored CodeQL analysis is named; an empty licence text is named and not linked
echo '[[{"category":"/language:rust","error":"","created_at":"2026-12-01T00:00:00Z"},{"category":"/language:rust","error":"extraction failed","created_at":"2026-12-18T00:00:00Z"},{"category":"/language:actions","error":"","created_at":"2026-12-18T00:00:00Z"}]]' > "$t/src/codeql-analyses.json"
echo '[[]]' > "$t/src/codeql-alerts.json"; : > "$t/src/security-source/THIRD-PARTY-LICENSES.md"; echo '{"overview":[]}' > "$t/src/security-source/licences.json"
"$repo/ci/security/release-report.py" "$t/src" "$t/o6" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null
check "report: errored analysis and empty licence text named, no dead link" 'grep -q "CodeQL analysis /language:rust" "$t/o6/notes-section.md" && ! grep -q "CodeQL analysis /language:actions" "$t/o6/notes-section.md" && grep -q "licence file THIRD-PARTY-LICENSES.md" "$t/o6/notes-section.md" && ! grep -q "\[texts\]" "$t/o6/notes-section.md"'

# an input that cannot be read: named, every report file still written
echo x > "$t/src/security-source/locked.json"; chmod 000 "$t/src/security-source/locked.json"
"$repo/ci/security/release-report.py" "$t/src" "$t/o7" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null
check "report: an unreadable asset is named, the reports and checksums still written" 'grep -q "asset locked.json not staged" "$t/o7/notes-section.md" && [ -s "$t/o7/assets/security-report.json" ] && [ -s "$t/o7/assets/SECURITY-SHA256SUMS" ]'
chmod 644 "$t/src/security-source/locked.json"

# a digest directory that cannot be read: named, every report file still written
mkdir -p "$t/src/digests-arm64"; chmod 000 "$t/src/digests-arm64"
"$repo/ci/security/release-report.py" "$t/src" "$t/o8" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null
check "report: an unreadable digest directory is named, the reports still written" 'grep -q "image digest linux/arm64" "$t/o8/notes-section.md" && [ -s "$t/o8/assets/security-report.json" ]'
chmod 755 "$t/src/digests-arm64"

# part 3's validity rule per target: a null match, and a High with no fix state, make that target "not
# scanned", never "none"; the other targets, the CodeQL alerts and the VEX still come through
mkdir -p "$t/inv/security-source" "$t/inv/security-image-amd64" "$t/inv/security-binary-amd64"
echo '{"matches":[null]}' > "$t/inv/security-image-amd64/grype-image-linux-amd64.json"
echo '{"matches":[{"vulnerability":{"id":"CVE-2","severity":"High"},"artifact":{"name":"q","version":"1"}}]}' > "$t/inv/security-binary-amd64/grype-binary-linux-amd64.json"
echo '{"matches":[],"ignoredMatches":[{"vulnerability":{"id":"CVE-9"},"artifact":{"name":"z"}}]}' > "$t/inv/security-source/grype-source.json"
echo '[[{"rule":{"id":"rust/x","security_severity_level":"high"},"html_url":"https://github.com/x/y/security/code-scanning/7"}]]' > "$t/inv/codeql-alerts.json"
"$repo/ci/security/release-report.py" "$t/inv" "$t/o16" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null; rc=$?
check "report: invalid scans named not scanned, never none; CodeQL link and VEX still written" '[ $rc = 1 ] && grep -q "vulnerability scan: image-linux-amd64" "$t/o16/notes-section.md" && grep -q "^| binary-linux-amd64 | not scanned" "$t/o16/notes-section.md" && ! grep -q "^| binary-linux-amd64 | 0 | 1 " "$t/o16/notes-section.md" && grep -q "(https://github.com/x/y/security/code-scanning/7)" "$t/o16/notes-section.md" && jq -e ".statements | length == 1" "$t/o16/assets/y-1.0.0.openvex.json" >/dev/null'

# a CodeQL record of an unforeseen shape is named; the scan rows and the VEX still come through
cp -r "$t/inv" "$t/inv2"; echo '[[{"rule":"not an object"}]]' > "$t/inv2/codeql-alerts.json"
"$repo/ci/security/release-report.py" "$t/inv2" "$t/o17" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null; rc=$?
check "report: an unreadable CodeQL record named, the rest written" '[ $rc = 1 ] && grep -q "CodeQL state could not be read" "$t/o17/notes-section.md" && grep -q "^| source |" "$t/o17/notes-section.md" && jq -e ".statements | length == 1" "$t/o17/assets/y-1.0.0.openvex.json" >/dev/null'

# CodeQL: the exact step of release.yml, page 2 of the alerts failing: page 1 kept, marked incomplete,
# a copy in out/assets; the report names it incomplete, the notes show 50 links and count the rest
yq '.jobs.security-report.steps[] | select(.name == "CodeQL state at this tag") | .run' "$repo/.github/workflows/release.yml" > "$t/codeql.sh"
mkdir -p "$t/cq"; (cd "$t/cq" && CQ_FAIL_PAGE2=1 RUNNER_TEMP="$t/cq" GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y bash -e "$t/codeql.sh") > "$t/cq.out" 2>&1; rc=$?
"$repo/ci/security/release-report.py" "$t/cq/in" "$t/o18" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null
check "CodeQL page 2 fails: page 1 kept and attached, named incomplete, the notes cut at 50 with the rest counted" '[ $rc = 1 ] && [ "$(jq "[.[][]] | length" "$t/cq/in/codeql-alerts.json")" = 100 ] && [ -e "$t/cq/in/codeql-alerts.incomplete" ] && [ -s "$t/cq/out/assets/codeql-alerts.json" ] && grep -q "CodeQL open alerts at this tag (incomplete" "$t/o18/notes-section.md" && grep -q "code-scanning/1000)" "$t/o18/notes-section.md" && grep -q "50 more alerts in the" "$t/o18/notes-section.md" && grep -q "code-scanning/1099)" "$t/o18/assets/security-report.md"'
(cd "$t/cq" && rm -rf in out && RUNNER_TEMP="$t/cq" GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y bash -e "$t/codeql.sh") > "$t/cq.out" 2>&1; rc=$?
check "CodeQL, every page read: 200 alerts, complete, exit 0" '[ $rc = 0 ] && [ "$(jq "[.[][]] | length" "$t/cq/in/codeql-alerts.json")" = 200 ] && [ ! -e "$t/cq/in/codeql-alerts.incomplete" ]'

# 5,001 alerts over 51 pages: every one in the full report
(cd "$t/cq" && rm -rf in out && CQ_PAGES=51 RUNNER_TEMP="$t/cq" GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y bash -e "$t/codeql.sh") > "$t/cq.out" 2>&1; rc=$?
"$repo/ci/security/release-report.py" "$t/cq/in" "$t/o19" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null
check "CodeQL, 5,001 alerts: all read, the last one in the full report" '[ $rc = 0 ] && grep -q "code-scanning/51000)" "$t/o19/assets/security-report.md" && grep -q "CodeQL open alerts at this tag: high 5001\." "$t/o19/assets/security-report.md"'

# 6,000 gating findings on a target: the notes form stays within its limit; the full report has them all
mkdir -p "$t/big/security-source"; jq -nc '{matches: [range(0; 6000) | {vulnerability: {id: "CVE-2026-\(.)", severity: "High", fix: {state: "fixed"}}, artifact: {name: "p\(.)", version: "1"}}]}' > "$t/big/security-source/grype-source.json"
"$repo/ci/security/release-report.py" "$t/big" "$t/o20" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null
check "report, 6,000 gating findings: notes within 60,000 bytes, the full report has the last one" '[ "$(wc -c < "$t/o20/notes-section.md")" -le 60000 ] && grep -q "CVE-2026-5999 (p5999)" "$t/o20/assets/security-report.md"'

# a truncated SBOM is named
mkdir -p "$t/src/security-source"; printf '{"spdxVersion":' > "$t/src/security-source/sbom-source.spdx.json"
"$repo/ci/security/release-report.py" "$t/src" "$t/o9" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null
check "report: a truncated SBOM is named, not staged, and expected from its scan artifact" 'grep -q "SBOM sbom-source.spdx.json" "$t/o9/notes-section.md" && [ ! -e "$t/o9/assets/sbom-source.spdx.json" ] && grep -q "/sbom-source.spdx.json$" "$t/o9/upload-list"'

# an output directory that cannot be made: named, and the whole report still printed to the log, exit 1
: > "$t/notadir"; "$repo/ci/security/release-report.py" "$t/in" "$t/notadir/out" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y > "$t/crash.out" 2>&1; rc=$?
check "report: no output directory: named, the report still in the log, exit 1" '[ $rc = 1 ] && grep -q "assets not made" "$t/crash.out" && grep -q "^| image-linux-amd64" "$t/crash.out"'

# a second acceptance of the same CVE for another package was not matched: no statement for it
printf '\n[[accepted]]\nid = "CVE-9"\npackage = "other"\nreason = "r"\nrecorded = %s\nexpires = %s\n' "$(date -u +%F)" "$(date -u -d '+30 days' +%F)" >> "$t/acc.toml"
"$repo/ci/security/release-report.py" "$t/in" "$t/o3" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null
check "VEX: one statement, for the package that matched" 'jq -e ".statements | length == 1" "$t/o3/assets/y-1.0.0.openvex.json" >/dev/null'

# an image match with no digest known: no statement, and the report names it
mv "$t/in/digests-amd64" "$t/digests.off"; "$repo/ci/security/release-report.py" "$t/in" "$t/o4" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null
check "VEX: no product identity is named, not written empty" 'jq -e ".statements | length == 0" "$t/o4/assets/y-1.0.0.openvex.json" >/dev/null && grep -q "no product identity for CVE-9" "$t/o4/notes-section.md"'
mv "$t/digests.off" "$t/in/digests-amd64"

# an image SBOM without the product's own packages is named
echo '{"artifacts":[{"type":"deb","name":"zlib1g"}]}' > "$t/in/security-image-amd64/sbom-image-linux-amd64.syft.json"
"$repo/ci/security/release-report.py" "$t/in" "$t/o10" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null
check "report: an image SBOM with no rust-crate packages is named" 'grep -q "image-linux-amd64: no rust-crate packages" "$t/o10/notes-section.md"'

# an asset whose copy fails is attached from its original
mkdir -p "$t/o11/assets"; : > "$t/o11/assets/grype-image-linux-amd64.json.part"; chmod 000 "$t/o11/assets/grype-image-linux-amd64.json.part"
"$repo/ci/security/release-report.py" "$t/in" "$t/o11" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null
check "report: a failed copy is named and the original listed for upload" 'grep -qx "$t/in/security-image-amd64/grype-image-linux-amd64.json" "$t/o11/upload-list" && grep -q "grype-image-linux-amd64.json not staged" "$t/o11/notes-section.md"'
# the run summary: the short form; without it, the full report only within 500,000 bytes, else a pointer
yq '.jobs.security-report.steps[] | select(.name == "Report in the run summary") | .run' "$repo/.github/workflows/release.yml" > "$t/summary.sh"
mkdir -p "$t/sm/out/assets"; cp "$t/o20/assets/security-report.md" "$t/sm/out/assets/"
(cd "$t/sm" && GITHUB_STEP_SUMMARY="$t/sm/s1" bash -e "$t/summary.sh") > /dev/null 2>&1; rc1=$?
head -c 600000 /dev/zero | tr '\0' x > "$t/sm/pad"; { cat "$t/sm/pad"; cat "$t/o20/assets/security-report.md"; } > "$t/sm/out/assets/security-report.md"
(cd "$t/sm" && GITHUB_STEP_SUMMARY="$t/sm/s2" bash -e "$t/summary.sh") > "$t/sm/o2" 2>&1; rc2=$?
check "run summary without the short form: a full report within 500,000 bytes shown; over it, a pointer, exit 1" '[ $rc1 = 0 ] && head -n -1 "$t/sm/s1" | cmp -s - "$t/o20/assets/security-report.md" && tail -n 1 "$t/sm/s1" | grep -q "^Links here go to this run" && [ $rc2 = 1 ] && [ "$(wc -c < "$t/sm/s2")" -lt 1000 ] && grep -q "security-report artifact" "$t/sm/s2"'
# CodeQL alerts with a rule severity and no security severity keep the rule's
mkdir -p "$t/sev"; echo '[[{"rule":{"id":"rust/a","severity":"warning","security_severity_level":null},"html_url":"https://github.com/x/y/security/code-scanning/41"},{"rule":{"id":"rust/b","severity":"error"},"html_url":"https://github.com/x/y/security/code-scanning/42"}]]' > "$t/sev/codeql-alerts.json"
"$repo/ci/security/release-report.py" "$t/sev" "$t/o24" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null
check "report: CodeQL alerts by rule severity when no security severity: both counted, both linked" 'grep -q "CodeQL open alerts at this tag: error 1, warning 1\." "$t/o24/notes-section.md" && grep -q "code-scanning/41)" "$t/o24/notes-section.md" && grep -q "code-scanning/42)" "$t/o24/notes-section.md"'
# an earlier report bundle among the inputs (a name pattern could find one): nothing of it is taken as a scan result
mkdir -p "$t/rb"; cp -r "$t/src/." "$t/rb/"; mkdir -p "$t/rb/security-report/assets"; echo "No gating findings (earlier)." > "$t/rb/security-report/notes-section.md"; echo x > "$t/rb/security-report/assets/old.json"
"$repo/ci/security/release-report.py" "$t/rb" "$t/orb" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null 2>&1
check "report: an earlier report bundle among the inputs is not taken as a scan result" '[ -d "$t/orb/assets" ] && [ ! -e "$t/orb/assets/notes-section.md" ] && [ ! -e "$t/orb/assets/assets.tar.gz" ] && ! grep -rq "earlier" "$t/orb/assets"'
# the attached Markdown report links no file of the Release (it is attached before the others are known to be
# there); it names them and leaves the links to the notes
check "report: the full report names the files and links none of the Release; the notes link them" '! grep -q "releases/download" "$t/o5/assets/security-report.md" && grep -q "The release notes link each one attached and name any that is not." "$t/o5/assets/security-report.md" && grep -q "download/v1.0.0/security-report.json" "$t/o5/notes-section.md"'
# the bundle's checksum list covers the two reports and the notes section too, so publication can check
# every copy it attaches and the section it puts in the notes
check "report: the checksum list has the JSON and Markdown reports' and the notes section's digests" 'n=0; for f in assets/security-report.json assets/security-report.md notes-section.md; do grep -qx "$(sha256sum < "$t/o5/$f" | cut -d" " -f1)  ${f#assets/}" "$t/o5/assets/SECURITY-SHA256SUMS" && n=$((n + 1)); done; [ $n = 3 ]'
# the Go ecosystem (costql-agent): a called govulncheck finding not accepted is listed, an accepted one is
# not; the go-licenses inventory is counted, its texts attached as one archive; the JSON stream is staged
mkdir -p "$t/go/security-source/licence-texts-linux-amd64/example.com/m" "$t/go/security-binary-amd64"
for a in amd64 arm64; do
  printf '{"config":{"scanner_name":"govulncheck"}}\n{"finding":{"osv":"GO-1","trace":[{"module":"example.com/m","function":"F"}]}}\n{"finding":{"osv":"CVE-9","trace":[{"module":"z","function":"G"}]}}\n{"finding":{"osv":"GO-3","trace":[{"module":"example.com/m"}]}}\n' > "$t/go/security-source/govulncheck-linux-$a.json"
  printf 'example.com/m,https://example.com/m,MIT\ngolang.org/x/text,https://go.dev/x/text,BSD-3-Clause\n' > "$t/go/security-source/licences-linux-$a.csv"
done
echo "MIT text" > "$t/go/security-source/licence-texts-linux-amd64/example.com/m/LICENSE"
mkdir -p "$t/go/security-source/licence-texts-linux-arm64/example.com/m"; echo "MIT text" > "$t/go/security-source/licence-texts-linux-arm64/example.com/m/LICENSE"
echo '{"artifacts":[{"type":"go-module","name":"example.com/m"}]}' > "$t/go/security-binary-amd64/sbom-binary-linux-amd64.syft.json"
"$repo/ci/security/release-report.py" "$t/go" "$t/og" --ecosystem go --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null
check "report, Go: the called finding listed, the accepted and the uncalled not; licences counted; texts attached; the stream staged" 'grep -q "Go vulnerabilities (govulncheck, called, not accepted): GO-1\." "$t/og/notes-section.md" && grep -q "Licences: BSD-3-Clause 1, MIT 1 (\[amd64 texts\](.*licence-texts-linux-amd64.tar.gz), \[arm64 texts\](.*licence-texts-linux-arm64.tar.gz))" "$t/og/notes-section.md" && tar -tzf "$t/og/assets/licence-texts-linux-amd64.tar.gz" | grep -q "example.com/m/LICENSE" && [ -s "$t/og/assets/govulncheck-linux-amd64.json" ] && ! grep -q "binary-linux-amd64: no go-module" "$t/og/notes-section.md" && ! grep -q "cargo-deny" "$t/og/notes-section.md"'
rm -r "$t/go/security-source/licence-texts-linux-arm64"; rm "$t/go/security-source/licences-linux-arm64.csv"; "$repo/ci/security/release-report.py" "$t/go" "$t/og2" --ecosystem go --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null
check "report, Go: a missing licence inventory and missing licence texts are named" 'grep -q "licence file licences-linux-arm64.csv" "$t/og2/notes-section.md" && grep -q "licence inventory" "$t/og2/notes-section.md" && grep -q "licence texts licence-texts-linux-arm64" "$t/og2/notes-section.md"'
# a gate that held the release (the self-verification failed) is named in the report
"$repo/ci/security/release-report.py" "$t/go" "$t/og3" --ecosystem go --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" --held reproduce=success --held publish=failure >/dev/null
check "report: a held release names the job that held it" 'grep -q "release held: publish failure" "$t/og3/notes-section.md" && ! grep -q "release held: reproduce" "$t/og3/notes-section.md"'
# one architecture's govulncheck report lost: the other's findings are still listed, the lost one named
mkdir -p "$t/go2"; cp -r "$t/go/security-source" "$t/go2/"; rm "$t/go2/security-source/govulncheck-linux-arm64.json"
"$repo/ci/security/release-report.py" "$t/go2" "$t/og4" --ecosystem go --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null
check "report, Go: one architecture's govulncheck report lost: the other's finding listed, the lost one named" 'grep -q "Go vulnerabilities (govulncheck, called, not accepted): GO-1\." "$t/og4/notes-section.md" && grep -q "govulncheck linux/arm64" "$t/og4/notes-section.md"'
# only the arm64 licence texts survive: they are linked (and listed in the JSON), the amd64 ones named missing
mkdir -p "$t/go3"; cp -r "$t/go/security-source" "$t/go3/"; rm -r "$t/go3/security-source/licence-texts-linux-amd64"
mkdir -p "$t/go3/security-source/licence-texts-linux-arm64/example.com/m"; echo "MIT text" > "$t/go3/security-source/licence-texts-linux-arm64/example.com/m/LICENSE"
"$repo/ci/security/release-report.py" "$t/go3" "$t/og5" --ecosystem go --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null
check "report, Go: only the arm64 licence texts: linked in the notes, listed in the JSON, the amd64 ones named" 'grep -q "(\[arm64 texts\](https://github.com/x/y/releases/download/v1.0.0/licence-texts-linux-arm64.tar.gz))." "$t/og5/notes-section.md" && [ "$(jq -c .licence_texts "$t/og5/assets/security-report.json")" = "[\"licence-texts-linux-arm64.tar.gz\"]" ] && grep -q "licence texts licence-texts-linux-amd64" "$t/og5/notes-section.md"'
# no licence inventory, the texts there: the texts still linked
mkdir -p "$t/go4"; cp -r "$t/go/security-source" "$t/go4/"; rm "$t/go4/security-source"/licences-linux-*.csv
"$repo/ci/security/release-report.py" "$t/go4" "$t/og6" --ecosystem go --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null
check "report, Go: no licence inventory, the texts there: inventory not available, the texts linked" 'grep -q "^Licences: not available (\[amd64 texts\](https://github.com/x/y/releases/download/v1.0.0/licence-texts-linux-amd64.tar.gz))\.$" "$t/og6/notes-section.md"'
# the run summary's links to the Release's files go to the run (the Release may not have them: a held release)
mkdir -p "$t/sm3/out"; cp "$t/o20/notes-section.md" "$t/sm3/out/"
(cd "$t/sm3" && GITHUB_STEP_SUMMARY="$t/sm3/s" GITHUB_REPOSITORY=x/y GITHUB_REF_NAME=v1.0.0 GITHUB_RUN_ID=77 bash -e "$t/summary.sh") > /dev/null 2>&1
check "run summary: no link to the Release's files, each goes to the run" 'grep -q "releases/download" "$t/o20/notes-section.md" && ! grep -q "releases/download" "$t/sm3/s" && grep -q "(https://github.com/x/y/actions/runs/77)" "$t/sm3/s"'
# a tag with an unusual character: the rewrite still works (matched as text)
(cd "$t/sm3" && GITHUB_STEP_SUMMARY="$t/sm3/s2" GITHUB_REPOSITORY=x/y GITHUB_REF_NAME='v1#x' GITHUB_RUN_ID=77 bash -e "$t/summary.sh") > /dev/null 2>&1; rc=$?
check "run summary, a tag with #: written, exit 0" '[ $rc = 0 ] && grep -q "Security report" "$t/sm3/s2"'
# a job making the scans or their inputs did not succeed: every scan result (and the licence inventory and the
# rebuild comparison, which read the same artifacts) may be an earlier attempt's, so each is shown as not
# confirmed, findings included; with every such job's success they are shown as they are
mkdir -p "$t/src/reproducible"; echo '{"arch":"amd64","built":"aa","rebuilt":"aa","equal":true,"error":null}' > "$t/src/reproducible/reproducible.json"
"$repo/ci/security/release-report.py" "$t/src" "$t/oc1" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --index-digest sha256:def --accepted "$t/acc.toml" --held security=success --held build=failure >/dev/null
"$repo/ci/security/release-report.py" "$t/big" "$t/oc3" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" --held security=success --held packages=failure >/dev/null
"$repo/ci/security/release-report.py" "$t/src" "$t/oc2" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --index-digest sha256:def --accepted "$t/acc.toml" --held security=success >/dev/null
rm -r "$t/src/reproducible"
check "report: a scan-input job failed: every scan result not confirmed, findings too; all succeeded: shown as they are" 'grep -q "| none (not confirmed: a job making the scans" "$t/oc1/notes-section.md" && grep -q "CVE-2026-0 (p0).*(not confirmed: a job making the scans" "$t/oc3/assets/security-report.md" && grep -q "| none (not confirmed: a job making the scans" "$t/oc1/notes-section.md" && [ "$(jq .scan_confirmed "$t/oc1/assets/security-report.json")" = false ] && grep -q "CodeQL open alerts at this tag (not confirmed" "$t/oc1/notes-section.md" && grep -q "^Licences: .*(not confirmed" "$t/oc1/notes-section.md" && grep -q "^Reproducible build .*identical (not confirmed" "$t/oc1/notes-section.md" && grep -q "^Reproducible build .*: identical\.$" "$t/oc2/notes-section.md" && grep -q "CodeQL open alerts at this tag (not confirmed" "$t/oc1/notes-section.md" && [ "$(jq ".statements | length" "$t/oc1/assets/y-1.0.0.openvex.json")" = 0 ] && grep -q "VEX: no statements, as a job making the scans" "$t/oc1/notes-section.md" && ! grep -q "not confirmed" "$t/oc2/notes-section.md" && [ "$(jq .scan_confirmed "$t/oc2/assets/security-report.json")" = true ]'
rm -rf "$t"; exit $bad
