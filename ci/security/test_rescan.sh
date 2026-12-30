#!/usr/bin/env bash
# ci/security/test_rescan.sh : the nightly rescan of supported releases keeps reporting after each kind of
# failure. Stand-ins for gh and grype; synthetic inputs made at run time.
# Runs on every PR (no network, about a second).
set -uo pipefail; export LC_ALL=C
repo="$(cd "$(dirname "$0")/../.." && pwd)"; t="$(mktemp -d)"; bad=0
ok() { echo "ok   $1"; }; no() { echo "FAIL $1"; bad=1; }
check() { if eval "$2"; then ok "$1"; else no "$1"; fi; }
mkdir -p "$t/bin"
cat > "$t/bin/gh" <<'GH'
#!/usr/bin/env bash
echo "gh $*" >> "$T/gh.log"; case " $* " in *" --body-file - "*) cat >> "$T/gh.log";; esac
case "$1 $2" in
  "api --paginate") [ -n "${FAIL_LIST:-}" ] && exit 1
     [ -n "${FAIL_LIST_ONCE:-}" ] && [ ! -e "$T/listed-once" ] && { touch "$T/listed-once"; echo "HTTP 502" >&2; exit 1; }; echo '[[{"tag_name":"v0.2.1"},{"tag_name":"v0.2.0"},{"tag_name":"v0.1.3"},{"tag_name":"v0.3.0-rc.1","prerelease":true}]]'; exit 0;;
  "label create") [ -n "${LABEL_FAIL:-}" ] && { echo "HTTP 503" >&2; exit 1; }
     [ -n "${LABEL_FAIL_ONCE:-}" ] && [ ! -e "$T/label-tried" ] && { touch "$T/label-tried"; echo "HTTP 502" >&2; exit 1; }
     touch "$T/label-made"; exit 0;;
  "issue list") all='[{"number":5,"title":"Security: Critical/High findings in v0.1.3","state":"OPEN"},{"number":6,"title":"Security: Critical/High findings in v0.2.1","state":"CLOSED"}]'
     case " $* " in
       *" --search "*) [ -n "${FAIL_SEARCH:-}" ] && { echo "HTTP 502" >&2; exit 1; }; [ -n "${FAIL_SEARCH_EMPTY:-}" ] && { echo '[]'; exit 0; }
          if [ -n "${SIMILAR:-}" ]; then jq -nc '[range(2000; 2100) | {number: ., title: "Security: Critical/High findings in v0.2.1 (old \(.))", state: "CLOSED"}]'; else echo "$all"; fi;;
       *) [ -n "${FAIL_BULK:-}" ] && { echo "HTTP 502" >&2; exit 1; }
          if [ -n "${MANY:-}" ]; then jq -nc '[range(1000; 1500) | {number: ., title: "Security: Critical/High findings in v9.\(.).0", state: "OPEN"}]'
          else case " $* " in *" --state open "*) echo "$all" | jq -c '[.[] | select(.state == "OPEN")]';; *) echo "$all";; esac; fi;;
     esac; exit 0;;
  "issue create") [ -n "${FAIL_ISSUE:-}" ] && exit 1; [ -e "$T/label-made" ] || { echo "could not add label: 'security-rescan' not found" >&2; exit 1; }; exit 0;;
  "issue comment") [ -n "${FAIL_COMMENT:-}" ] && { echo "HTTP 502" >&2; exit 1; }; exit 0;;
  "issue edit"|"issue close"|"issue reopen") [ -n "${FAIL_ISSUE:-}" ] && exit 1
     [ -n "${FAIL_ISSUE_ONCE:-}" ] && [ ! -e "$T/issue-failed" ] && { touch "$T/issue-failed"; echo "HTTP 502" >&2; exit 1; }; exit 0;;
  "release download") tag="$3"; [ "$tag" = "${FAIL_DOWNLOAD:-@}" ] && exit 1; { [ "$tag" = "${SLOW:-@}" ] || [ "${SLOW:-}" = all ]; } && exec sleep 30
     [ "$tag" = "${NO_ASSETS:-@}" ] && { echo "no assets match the file pattern" >&2; exit 1; }; d=""; while [ $# -gt 0 ]; do [ "$1" = --dir ] && d="$2"; shift; done
     for n in source image-linux-amd64 image-linux-arm64 binary-linux-amd64 binary-linux-arm64; do
       [ -n "${PARTIAL:-}" ] && [ "$n" != source ] && continue; echo '{}' > "$d/sbom-$n.syft.json"; done
     [ "$tag" = "${LOCK_DIR:-@}" ] && chmod 000 "$d"; exit 0;;
  "release view") [ -n "${FAIL_VIEW:-}" ] && exit 1; echo "notes"; exit 0;;
  "release upload") [ -n "${FAIL_UPLOAD:-}" ] || [ -n "${NO_RELEASE:-}" ] && exit 1; exit 0;;
  "release edit") exit 0;;
esac; exit 2
GH
cat > "$t/bin/grype" <<'GR'
#!/usr/bin/env bash
# a High with a fix for every scanned SBOM except under CLEAN; GRYPE_FAIL makes it exit 1
[ -n "${GRYPE_FAIL:-}" ] && exit 1; [ -n "${SLOW_SCAN:-}" ] && exec sleep 30
[ -n "${CLEAN:-}" ] && { echo '{"matches":[]}'; exit 0; }
# MIXED: a Critical with no fix, a High with no fix, a High with a fix and a Medium with a fix
m() { printf '{"vulnerability":{"id":"%s","severity":"%s","fix":{"state":"%s"}},"artifact":{"name":"p","version":"1"}}' "$@"; }
[ -n "${MIXED:-}" ] && { echo "{\"matches\":[$(m CVE-C Critical not-fixed),$(m CVE-U High not-fixed),$(m CVE-F High fixed),$(m CVE-M Medium fixed)]}"; exit 0; }
echo '{"matches":[{"vulnerability":{"id":"CVE-1","severity":"High","fix":{"state":"fixed"}},"artifact":{"name":"p","version":"1"}}]}'
GR
chmod +x "$t/bin/gh" "$t/bin/grype"
export T="$t" PATH="$t/bin:$PATH" GITHUB_STEP_SUMMARY="$t/summary.md"  # never the PR's own summary
# rescan: listing fails -> exit 1, nothing else; a download or grype failure on one release -> the others are still scanned
rs() { : > "$t/gh.log"; (cd "$repo" && "$repo/ci/security/rescan.py" --repo x/y --supported-minors 2 --accepted "$repo/security/accepted.toml") > "$t/rs.out" 2>&1; }
: > "$t/gh.log"; (cd "$repo" && "$repo/ci/security/rescan.py" --repo x/y --supported-minors 0 --accepted "$repo/security/accepted.toml") > "$t/rs.out" 2>&1; rc=$?
check "rescan, SUPPORTED_MINORS 0: named, two minor lines scanned, exit 1" '[ $rc = 1 ] && grep -q "not a positive integer" "$t/rs.out" && [ "$(grep -c "release download" "$t/gh.log")" = 2 ]'
: > "$t/sum.md"; : > "$t/gh.log"; (cd "$repo" && GITHUB_STEP_SUMMARY="$t/sum.md" FAIL_LIST=1 "$repo/ci/security/rescan.py" --repo x/y --retry-wait 0 --accepted "$repo/security/accepted.toml") > "$t/rs.out" 2>&1; rc=$?
check "rescan, listing fails three times: exactly 3 calls, no download, the set named unknown in the run summary, exit 1" '[ $rc = 1 ] && [ "$(grep -c "api --paginate" "$t/gh.log")" = 3 ] && ! grep -q "release download" "$t/gh.log" && grep -q "Supported: unknown" "$t/sum.md" && grep -q "could not be listed" "$t/sum.md"'
rm -f "$t/listed-once"; : > "$t/gh.log"; (cd "$repo" && FAIL_LIST_ONCE=1 "$repo/ci/security/rescan.py" --repo x/y --retry-wait 0 --accepted "$repo/security/accepted.toml") > "$t/rs.out" 2>&1; rc=$?
check "rescan, listing fails once: retried, both releases scanned, the failed attempt named, exit 1" '[ $rc = 1 ] && [ "$(grep -c "api --paginate" "$t/gh.log")" = 2 ] && [ "$(grep -c "release download" "$t/gh.log")" = 2 ] && grep -q "release listing, attempt 1: HTTP 502" "$t/rs.out"'
: > "$t/gh.log"; (cd "$repo" && NO_ASSETS=v0.1.3 "$repo/ci/security/rescan.py" --repo x/y --since=v1.two.0 --accepted "$repo/security/accepted.toml") > "$t/rs.out" 2>&1; rc=$?
check "rescan, SBOM_SINCE v1.two.0 not a tag: named, no release exempted, exit 1" '[ $rc = 1 ] && grep -q "SBOM_SINCE .v1.two.0. is not a release tag" "$t/rs.out" && grep -q "v0.1.3: .*missing from the release" "$t/rs.out"'
: > "$t/gh.log"; (cd "$repo" && NO_ASSETS=v0.1.3 "$repo/ci/security/rescan.py" --repo x/y --since=v01.0.0 --accepted "$repo/security/accepted.toml") > "$t/rs.out" 2>&1; rc=$?
check "rescan, SBOM_SINCE v01.0.0 (a leading zero) not a tag: named, no release exempted, exit 1" '[ $rc = 1 ] && grep -q "SBOM_SINCE .v01.0.0. is not a release tag" "$t/rs.out" && grep -q "v0.1.3: .*missing from the release" "$t/rs.out"'
: > "$t/gh.log"; (cd "$repo" && NO_ASSETS=v0.1.3 "$repo/ci/security/rescan.py" --repo x/y --since=v1.0.0+build. --accepted "$repo/security/accepted.toml") > "$t/rs.out" 2>&1; rc=$?
check "rescan, SBOM_SINCE v1.0.0+build. (empty build identifier) not a tag: named, exit 1" '[ $rc = 1 ] && grep -q "SBOM_SINCE .v1.0.0+build.. is not a release tag" "$t/rs.out" && grep -q "v0.1.3: .*missing from the release" "$t/rs.out"'
printf '[accepted]\n' > "$t/bad.toml"; : > "$t/gh.log"; (cd "$repo" && FAIL_LIST=1 "$repo/ci/security/rescan.py" --repo x/y --budget 4 --accepted "$t/bad.toml") > "$t/rs.out" 2>&1; rc=$?
check "rescan, listing and accepted file both fail: both named" '[ $rc = 1 ] && grep -q "could not be listed" "$t/rs.out" && grep -q "accepted file" "$t/rs.out"'
FAIL_DOWNLOAD=v0.2.1 rs; rc=$?; check "rescan, one download fails: both releases processed, exit 1" '[ $rc = 1 ] && [ "$(grep -c "release download" "$t/gh.log")" = 2 ] && grep -q "issue edit 5" "$t/gh.log"'
rs; rc=$?; check "rescan, findings in a release whose issue was closed: that issue reopened, none created" 'grep -q "issue reopen 6" "$t/gh.log" && grep -q "issue edit 6" "$t/gh.log" && ! grep -q "issue create" "$t/gh.log"'
MIXED=1 rs; rc=$?; check "rescan, every Critical and High tracked, fixed or not; a Medium not" 'grep -q "^- Critical CVE-C p 1 \[" "$t/gh.log" && grep -q "^- High CVE-U p 1 \[" "$t/gh.log" && grep -q "^- High CVE-F p 1 (fix available) \[" "$t/gh.log" && ! grep -q "CVE-M" "$t/gh.log"'
GRYPE_FAIL=1 rs; rc=$?; check "rescan, grype fails: issues updated with the problem, none closed, exit 1" '[ $rc = 1 ] && ! grep -q "issue close" "$t/gh.log" && grep -q "issue edit 5" "$t/gh.log" && grep -q "issue edit 6" "$t/gh.log"'
LOCK_DIR=v0.2.1 rs; rc=$?; check "rescan, one release's download directory unreadable: named, its issue and the next release's both updated, exit 1" '[ $rc = 1 ] && [ "$(grep -c "release download" "$t/gh.log")" = 2 ] && grep -q "v0.2.1: not scanned" "$t/rs.out" && grep -A6 "issue edit 6" "$t/gh.log" | grep -q "not scanned: PermissionError" && grep -q "issue edit 5" "$t/gh.log"'
NO_ASSETS=v0.1.3 rs; rc=$?; check "rescan, a release without SBOMs and no SBOM_SINCE: a failure with an issue, exit 1" '[ $rc = 1 ] && grep -q "issue edit 5" "$t/gh.log" && grep -q "v0.1.3: .*missing from the release" "$t/rs.out"'
: > "$t/gh.log"; (cd "$repo" && NO_ASSETS=v0.1.3 "$repo/ci/security/rescan.py" --repo x/y --supported-minors 2 --since v0.2.0 --accepted "$repo/security/accepted.toml") > "$t/rs.out" 2>&1
check "rescan, the same release older than SBOM_SINCE: listed as such, no issue call for it" 'grep -q "v0.1.3 | no SBOM assets (released before v0.2.0)" "$t/rs.out" && ! grep -q "issue edit 5" "$t/gh.log"'
FAIL_ISSUE=1 rs; rc=$?; check "rescan, issue calls fail: every release still scanned, exit 1" '[ $rc = 1 ] && [ "$(grep -c "release download" "$t/gh.log")" = 2 ]'
CLEAN=1 rs; rc=$?; check "rescan, clean: the open issue is closed, exit 0" '[ $rc = 0 ] && grep -q "issue close 5" "$t/gh.log"'
CLEAN=1 PARTIAL=1 rs; rc=$?; check "rescan, clean but four SBOMs missing: issue kept open with the omission, exit 1" '[ $rc = 1 ] && ! grep -q "issue close" "$t/gh.log" && grep -q "missing from the release" "$t/rs.out"'
mv "$t/bin/grype" "$t/grype.off"; CLEAN=1 rs; rc=$?; mv "$t/grype.off" "$t/bin/grype"
check "rescan, grype absent: both releases still processed and named, exit 1" '[ $rc = 1 ] && [ "$(grep -c "release download" "$t/gh.log")" = 2 ] && grep -q "could not start" "$t/rs.out"'
mkdir -p "$t/sumdir"; GITHUB_STEP_SUMMARY="$t/sumdir" CLEAN=1 rs; rc=$?
check "rescan, run summary unwritable: the report still printed, named, exit 1" '[ $rc = 1 ] && grep -q "^| v0.2.1 |" "$t/rs.out" && grep -q "run summary not written" "$t/rs.out"'
# a stalled download fails that release only: the next is still scanned and the report written
: > "$t/gh.log"; (cd "$repo" && SLOW=v0.2.1 "$repo/ci/security/rescan.py" --repo x/y --timeout 2 --accepted "$repo/security/accepted.toml") > "$t/rs.out" 2>&1; rc=$?
check "rescan, a download stalls: timed out and named, the next release scanned, exit 1" '[ $rc = 1 ] && grep -q "v0.2.1: .*timed out after 2 s" "$t/rs.out" && grep -q "^| v0.1.3 | 5 SBOMs" "$t/rs.out"'
# every download stalling: the budget ends the rescan, the rest is named, and the report is written in time
s0=$SECONDS; : > "$t/gh.log"; (cd "$repo" && SLOW=all "$repo/ci/security/rescan.py" --repo x/y --timeout 20 --budget 2 --accepted "$repo/security/accepted.toml") > "$t/rs.out" 2>&1; rc=$?
check "rescan, every call stalls: stopped by the budget, the last release named, report written, exit 1" '[ $rc = 1 ] && [ $((SECONDS - s0)) -lt 10 ] && grep -q "^| v0.1.3 | not scanned: time budget spent" "$t/rs.out" && grep -q "^| v0.2.1 |" "$t/rs.out"'
# the issue listing fails: each release's issue is found on its own; a listing at its limit is not trusted for absence
FAIL_BULK=1 rs; rc=$?
check "rescan, issue listing fails: each issue looked up and updated, exit 1" '[ $rc = 1 ] && grep -q "issue reopen 6" "$t/gh.log" && grep -q "issue edit 5" "$t/gh.log" && [ "$(grep -c -- "--search" "$t/gh.log")" = 2 ]'
MANY=1 rs; rc=$?
check "rescan, 500 other issues listed: the release's issue still found, none created" 'grep -q "issue reopen 6" "$t/gh.log" && ! grep -q "issue create" "$t/gh.log"'
FAIL_BULK=1 FAIL_SEARCH=1 rs; rc=$?
check "rescan, listing and lookup both fail: each release named, both scanned, exit 1" '[ $rc = 1 ] && [ "$(grep -c "release download" "$t/gh.log")" = 2 ] && grep -q "v0.2.1: issue not updated: issue lookup failed" "$t/rs.out" && grep -q "v0.1.3: issue not updated: issue lookup failed" "$t/rs.out"'
# the issue body stays within its limit, exactly at it and one finding over it
python3 - "$repo/ci/security" > "$t/body.out" <<'PY'
import sys; sys.path.insert(0, sys.argv[1]); import rescan as r
L = r.BODY_LIMIT; line = lambda i: f"High CVE-{i:06d} pkg 1.0 (fix available) [sbom-image-linux-amd64.syft.json]"
n = 600
while n < 1500 and "left out" not in r.issue_body("v1.0.0", [], [line(i) for i in range(n + 1)], "U"): n += 1
f = [line(i) for i in range(n)]  # the most findings that fit; then the last is padded until the body is exactly L
for pad in range(200, -1, -1):
    g = f[:-1] + [f[-1] + "x" * pad]; b = r.issue_body("v1.0.0", [], g, "U")
    if len(b) == L and "left out" not in b: break
else: print("no exact fit"); sys.exit(1)
print("at", len(b) == L, b.count("\n- High") == n, "left out" in b)
b2 = r.issue_body("v1.0.0", [], g + ["High CVE-999999 extra 1.0 [x]"], "U")
shown = b2.count("\n- High"); left = int(b2.rsplit("- … ", 1)[1].split(" ")[0])
print("over", len(b2) <= L, shown + left == n + 1, f"High {n + 1}." in b2)
PY
check "rescan, issue body: exactly at the limit every finding shown; one over, within the limit, the rest counted" 'grep -qx "at True True False" "$t/body.out" && grep -qx "over True True True" "$t/body.out"'
# a scan that stalls: no call starts after the budget; the rest of that release and the next are named
s0=$SECONDS; : > "$t/gh.log"; (cd "$repo" && SLOW_SCAN=1 "$repo/ci/security/rescan.py" --repo x/y --timeout 20 --budget 3 --accepted "$repo/security/accepted.toml") > "$t/rs.out" 2>&1; rc=$?
check "rescan, a scan stalls: stopped by the budget, later calls not started, both releases in the report, exit 1" '[ $rc = 1 ] && [ $((SECONDS - s0)) -lt 10 ] && grep -q "not started: the rescan.s time budget was spent" "$t/rs.out" && grep -q "^| v0.2.1 |" "$t/rs.out" && grep -q "^| v0.1.3 |" "$t/rs.out"'
# a lookup that returns its limit of similar titles without the exact one is inconclusive, never "absent"
FAIL_BULK=1 SIMILAR=1 rs; rc=$?
check "rescan, lookup full of similar titles: named inconclusive, no duplicate issue, exit 1" '[ $rc = 1 ] && grep -q "issue lookup inconclusive" "$t/rs.out" && ! grep -q "issue create" "$t/gh.log"'
# the body goes on stdin (--body-file -): a body of 60,000 multi-byte characters is far over any argument limit
rs
python3 - "$repo/ci/security" > "$t/stdin.out" <<'PY'
import sys; sys.path.insert(0, sys.argv[1]); import rescan as r
rc, out, err = r.run("wc", "-c", stdin="€" * 60000); print(rc, out.strip())
PY
check "rescan, issue text passed on stdin: 180,000 bytes accepted; create and edit both send it so" 'grep -qx "0 180000" "$t/stdin.out" && [ "$(grep -c -- "--body-file\", \"-\", stdin=body" "$repo/ci/security/rescan.py")" = 2 ] && grep -A1 "issue edit 5" "$t/gh.log" | grep -q "Nightly rescan"'
# the run summary stays within its limit; the log keeps the full report
python3 - "$repo/ci/security" "$t/big-sum.md" > "$t/big.out" <<'PY'
import os, sys; sys.path.insert(0, sys.argv[1]); import rescan as r
os.environ["GITHUB_STEP_SUMMARY"] = sys.argv[2]
rows = [f"| v0.{i}.0 | problems: " + "x" * 1000 + " | issue updated |" for i in range(800)]
r.finish([f"v0.{i}.0" for i in range(800)], rows, [])
PY
check "rescan, a run summary over its limit: within 500,000 bytes, the rest counted, the log complete" '[ "$(wc -c < "$t/big-sum.md")" -le 500200 ] && grep -q "more lines left out" "$t/big-sum.md" && grep -q "^| v0.799.0 |" "$t/big.out"'
# the label fails to be made the first time: made again before the first new issue, which is then opened
rm -f "$t/label-made" "$t/label-tried"; : > "$t/gh.log"; (cd "$repo" && LABEL_FAIL_ONCE=1 FAIL_BULK=1 FAIL_SEARCH_EMPTY=1 "$repo/ci/security/rescan.py" --repo x/y --accepted "$repo/security/accepted.toml" --sboms sbom-source.syft.json) > "$t/rs.out" 2>&1; rc=$?
check "rescan, the label fails once: made again, the new issues opened, the failure named, exit 1" '[ $rc = 1 ] && [ "$(grep -c "label create" "$t/gh.log")" = 2 ] && [ "$(grep -c "^gh issue create" "$t/gh.log")" = 2 ] && grep -q "label not created" "$t/rs.out" && ! grep -q "issue creation failed" "$t/rs.out"'
# the label already exists but cannot be written now: new issues are still opened with it
touch "$t/label-made"; : > "$t/gh.log"; (cd "$repo" && LABEL_FAIL=1 FAIL_BULK=1 FAIL_SEARCH_EMPTY=1 "$repo/ci/security/rescan.py" --repo x/y --accepted "$repo/security/accepted.toml" --sboms sbom-source.syft.json) > "$t/rs.out" 2>&1; rc=$?
check "rescan, an existing label cannot be written: the issues still opened, each label failure named with its release, exit 1" '[ $rc = 1 ] && [ "$(grep -c "^gh issue create" "$t/gh.log")" = 2 ] && grep -q "v0.2.1: label not created before this issue" "$t/rs.out" && grep -q "v0.1.3: label not created before this issue" "$t/rs.out" && ! grep -q "issue creation failed" "$t/rs.out"'
# the first issue write fails: that release named, the next release's issue still written
rm -f "$t/issue-failed"; FAIL_ISSUE_ONCE=1 rs; rc=$?
check "rescan, the first issue write (a reopen) fails: named, that issue still edited, the next release's too, exit 1" '[ $rc = 1 ] && grep -q "v0.2.1: issue reopen failed" "$t/rs.out" && grep -q "^gh issue edit 6" "$t/gh.log" && grep -q "^gh issue edit 5" "$t/gh.log" && grep -q "^| v0.1.3 | .* | issue updated |" "$t/rs.out"'
# a clean release whose closing comment fails: the issue is still closed, the comment failure named
CLEAN=1 FAIL_COMMENT=1 rs; rc=$?
check "rescan, clean but the comment fails: the issue still closed, named, the next release processed, exit 1" '[ $rc = 1 ] && grep -q "^gh issue close 5" "$t/gh.log" && grep -q "v0.1.3: issue closed, comment failed" "$t/rs.out" && [ "$(grep -c "release download" "$t/gh.log")" = 2 ]'
# many failed SBOMs and no findings: each problem whole while it fits, the rest counted with the link
python3 - "$repo/ci/security" > "$t/prob.out" <<'PY'
import sys; sys.path.insert(0, sys.argv[1]); import rescan as r
few = [f"sbom-{i:03d}.syft.json not scanned: grype exited 1: " + "e" * 130 for i in range(100)]
b = r.issue_body("v1.0.0", few, [], "U"); print("few", all(f"- {p}" in b for p in few), "left out" in b)
many = [f"sbom-{i:04d}.syft.json not scanned: grype exited 1: " + "e" * 110 for i in range(600)]
b = r.issue_body("v1.0.0", many, [], "U"); shown = sum(1 for p in many if f"- {p}" in b)
print("many", len(b) <= r.BODY_LIMIT, f"{600 - shown} more problems left out; all of them: U" in b, all(l in many for l in [x[2:] for x in b.split("\n") if x.startswith("- sbom")]))
PY
check "rescan, issue body: 100 failed SBOMs (16,000 characters) all named whole; 600, within the limit, the rest counted with the link" 'grep -qx "few True False" "$t/prob.out" && grep -qx "many True True True" "$t/prob.out"'
rm -rf "$t"; exit $bad
