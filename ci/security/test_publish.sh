#!/usr/bin/env bash
# ci/security/test_publish.sh : publication of the security results to the Release keeps going after each
# kind of failure. A stand-in for gh; the report it publishes is built here from synthetic inputs.
# Runs on every PR (no network; about 50 s: nearly every case runs the step itself).
set -uo pipefail; export LC_ALL=C
# nothing of the CI run itself reaches the cases (a PR rerun sets GITHUB_RUN_ATTEMPT, for one): each case gives its own
unset GITHUB_RUN_ID GITHUB_RUN_ATTEMPT GITHUB_SHA GITHUB_REF_NAME GITHUB_REPOSITORY REPORT_ATTEMPT VALIDATED
repo="$(cd "$(dirname "$0")/../.." && pwd)"; t="$(mktemp -d)"; bad=0
ok() { echo "ok   $1"; }; no() { echo "FAIL $1"; bad=1; }
check() { if eval "$2"; then ok "$1"; else no "$1"; fi; }
# publication is the exact "Attach to the Release" step of release.yml, run in a directory holding out/ and in/
yq '.jobs.security-publish.steps[] | select(.name == "Attach to the Release") | .run' "$repo/.github/workflows/release.yml" > "$t/publish.sh"
[ -s "$t/publish.sh" ] || no "the publication step could not be read from release.yml"
# each call publishes to a new Release (no assets) unless KEEP_REMOTE is set (a rerun on the same Release)
sleep() { :; }; export -f sleep  # the retries' waits
pub() { rm -f "$t/viewed" "$t/edit-failed" "$t/created"; mkdir -p "$t/run/ci/security"; cp "${ASSETS:-$repo/ci/security/assets.json}" "$t/run/ci/security/assets.json"; ln -sfn "$1" "$t/run/out"; ln -sfn "$t/in" "$t/run/in"; [ -n "${KEEP_REMOTE:-}" ] || : > "$t/remote"; rm -f "$t/listed"; (cd "$t/run" && bash "$t/publish.sh"); }
# resum DIR FILE...: the bundle's checksum list given each file's new digest (a newer report, not a damaged copy)
resum() { local d="$1" f x; shift; for f in "$@"; do x="$d/assets/$f"; [ -e "$x" ] || x="$d/$f"
  sed -i "/  $f\$/d" "$d/assets/SECURITY-SHA256SUMS"; echo "$(sha256sum < "$x" | cut -d" " -f1)  $f" >> "$d/assets/SECURITY-SHA256SUMS"; done; }
mkdir -p "$t/bin"
cat > "$t/bin/gh" <<'GH'
#!/usr/bin/env bash
# Stand-in gh with the Release's assets in $T/remote ("id name state digest" lines; empty: a new Release).
# FAIL_UPLOAD / FAIL_UPLOAD_OF=<suffix> fail uploads; REMOTE_FAIL every listing, LIST_FAIL_AT="K ..." the
# K-th listing of a run (1: before the uploads, 2: for the checksum list, 3: the last); LOOKUP_FAIL the id
# lookup; ON_MAIN (behind) the tag's place against main, COMPARE_FAIL that call; FAIL_DELETE, FAIL_RENAME the swap (LOST_RENAME: renamed, the response lost); KEEP_BODY: the notes are
# the last edited ones (a rerun).
echo "gh $*" >> "$T/gh.log"; R="$T/remote"; touch "$R"
# MISSING_RELEASE: no Release until "release create" (view, list, upload and edit fail as GitHub's 404)
[ -n "${MISSING_RELEASE:-}" ] && [ ! -e "$T/created" ] && case "$1 $2" in "release create"|"api repos/"*"/compare/"*) ;; *) echo "HTTP 404: Not Found" >&2; exit 1;; esac
case "$1 $2" in
  "api repos/"*"/compare/main..."*) [ -n "${COMPARE_FAIL:-}" ] && { echo "HTTP 502" >&2; exit 1; }; echo "${ON_MAIN:-behind}"; exit 0;;  # the tag on main
  "api repos/x/y/releases/tags/v1.0.0") [ -n "${REMOTE_FAIL:-}" ] && { echo "HTTP 502" >&2; exit 1; }
     q="$4"; case "$q" in
       *'select(.name == "'*) [ -n "${LOOKUP_FAIL:-}" ] && { echo "HTTP 502" >&2; exit 1; }
         n="${q#*select(.name == \"}"; n="${n%%\"*}"; awk -v n="$n" '$2 == n {print $1}' "$R";;
       *) k=$(( $(cat "$T/listed" 2>/dev/null || echo 0) + 1 )); echo "$k" > "$T/listed"  # the k-th listing
         case " ${LIST_FAIL_AT:-} " in *" $k "*) echo "HTTP 502" >&2; exit 1;; esac; cat "$R";;
     esac; exit 0;;
  "api -X") case "$3" in
       DELETE) [ -n "${FAIL_DELETE:-}" ] && { echo "HTTP 502" >&2; exit 1; }; id="${4##*/}"; awk -v i="$id" '$1 != i' "$R" > "$R.t"; mv "$R.t" "$R";;
       PATCH) [ -n "${FAIL_RENAME:-}" ] && { echo "HTTP 502" >&2; exit 1; }; id="${4##*/}"; n="${6#name=}"; awk -v i="$id" -v n="$n" '$1 == i {$2 = n} {print}' "$R" > "$R.t"; mv "$R.t" "$R"
         [ -n "${LOST_RENAME:-}" ] && { echo "HTTP 502" >&2; exit 1; };;  # done, but the response lost
     esac; exit 0;;
  "release view") [ -n "${FAIL_VIEW:-}" ] && exit 1
     case " $* " in *" body "*) [ -n "${FAIL_VIEW_ONCE:-}" ] && [ ! -e "$T/viewed" ] && { touch "$T/viewed"; exit 1; };; esac  # the notes read
     if [ -n "${BIG_BODY:-}" ]; then head -c "$BIG_BODY" /dev/zero | tr '\0' x; echo
       [ -z "${BIG_SECTION:-}" ] || printf '%s\n' '<!-- security-report:begin -->' 'No gating findings.' '<!-- security-report:end -->'
     elif [ -n "${KEEP_BODY:-}" ] && [ -e "$T/edited.md" ]; then cat "$T/edited.md"; else echo "notes"; fi; exit 0;;
  "release upload") n="$(basename "$4")"
     case " $* " in *" --clobber "*) touch "$T/clobber-used"; awk -v n="$n" '$2 != n' "$R" > "$R.t"; mv "$R.t" "$R";; esac  # gh deletes first
     [ -n "${FAIL_UPLOAD:-}" ] || [ -n "${NO_RELEASE:-}" ] && exit 1
     case "$4" in *"${FAIL_UPLOAD_OF:-@none@}") echo "HTTP 502" >&2; exit 1;; esac
     if awk -v n="$n" '$2 == n {f=1} END {exit !f}' "$R"; then echo "asset under the same name already exists" >&2; exit 1; fi
     id=$(( $(cat "$T/next-id" 2>/dev/null || echo 1000) + 1 )); echo "$id" > "$T/next-id"  # unique, increasing
     echo "$id $n uploaded sha256:$(sha256sum < "$4" | cut -d' ' -f1)" >> "$R"; exit 0;;
  "release create") touch "$T/created"; echo "gh $*" >> "$T/created"; exit 0;;
  "release edit") [ -n "${FAIL_EDIT:-}" ] && exit 1; [ -n "${FAIL_EDIT_ONCE:-}" ] && [ ! -e "$T/edit-failed" ] && { touch "$T/edit-failed"; exit 1; }
     while [ $# -gt 0 ]; do [ "$1" = --notes-file ] && cp "$2" "$T/edited.md"; shift; done; exit 0;;
esac; exit 2
GH
chmod +x "$t/bin/gh"
export T="$t" PATH="$t/bin:$PATH"
# the report to publish: one image scan with an accepted match, its VEX, the reports and checksums (o2)
mkdir -p "$t/in/security-image-amd64" "$t/in/digests-amd64"; touch "$t/in/digests-amd64/abc"
echo '{"matches":[],"ignoredMatches":[{"vulnerability":{"id":"CVE-9"},"artifact":{"name":"z"}}]}' > "$t/in/security-image-amd64/grype-image-linux-amd64.json"
printf '[[accepted]]\nid = "CVE-9"\npackage = "z"\nreason = "r"\nrecorded = %s\nexpires = %s\n' "$(date -u +%F)" "$(date -u -d '+30 days' +%F)" > "$t/acc.toml"
"$repo/ci/security/release-report.py" "$t/in" "$t/o2" --ecosystem rust --tag v1.0.0 --repo x/y --image ghcr.io/x/y --accepted "$t/acc.toml" >/dev/null
# then an image SBOM arrives in the scan artifact that o2 did not stage
echo '{"artifacts":[{"type":"deb","name":"zlib1g"}]}' > "$t/in/security-image-amd64/sbom-image-linux-amd64.syft.json"
# a Release body near GitHub's 125,000-character limit: the notes get a link only, never more than fit
: > "$t/gh.log"; rm -f "$t/edited.md"; BIG_BODY=124550 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p21.out" 2>&1; rc=$?
check "publish, a nearly full Release body: a link to the report only, within 125,000 characters, named, exit 1" '[ $rc = 1 ] && grep -q "Too large for these notes" "$t/edited.md" && [ "$(wc -m < "$t/edited.md")" -le 125000 ] && grep -q "hold only a link" "$t/p21.out"'
: > "$t/gh.log"; rm -f "$t/edited.md"; BIG_BODY=124990 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p22.out" 2>&1; rc=$?
check "publish, no room even for the link: notes left unchanged, named, exit 1" '[ $rc = 1 ] && [ ! -e "$t/edited.md" ] && grep -q "no room even for a link" "$t/p22.out"'

# publication with nothing staged: the downloaded scan files are attached as they are
: > "$t/gh.log"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/no-out" >/dev/null 2>&1; rc=$?
check "publish with no staged assets: the scan files attached, exit 1" '[ $rc = 1 ] && grep -q "release upload v1.0.0 in/security-image-amd64/grype-image-linux-amd64.json" "$t/gh.log"'

# publication: a staged asset lost in transfer comes from its scan artifact; one in neither place is named;
# a directory is never uploaded
cp -r "$t/o2" "$t/o12"; rm "$t/o12/assets/grype-image-linux-amd64.json"; echo "$t/in/gone.json" >> "$t/o12/upload-list"; mkdir -p "$t/in/security-binary-amd64/adir"
: > "$t/gh.log"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o12" > "$t/p12.out" 2>&1; rc=$?
check "publish: a lost asset attached from its scan artifact, the missing one named, no directory, exit 1" '[ $rc = 1 ] && grep -q "release upload v1.0.0 in/security-image-amd64/grype-image-linux-amd64.json" "$t/gh.log" && grep -q "not recovered: gone.json" "$t/p12.out" && ! grep -q adir "$t/gh.log" && [ "$(grep -c "grype-image-linux-amd64.json" "$t/gh.log")" = 1 ]'
rmdir "$t/in/security-binary-amd64/adir"

# the five staged files of o2, and the image SBOM written above, which o2 did not stage: each once
want="SECURITY-SHA256SUMS grype-image-linux-amd64.json sbom-image-linux-amd64.syft.json security-report.json security-report.md y-1.0.0.openvex.json"
uploaded() { awk '/release upload/{print $5}' "$t/gh.log" | xargs -n1 basename | LC_ALL=C sort | tr '\n' ' ' | sed 's/ $//'; }

# publication: the notes cannot be read -> every upload still tried, notes left unchanged; failing uploads ->
# every upload tried and the notes still edited
: > "$t/gh.log"; FAIL_VIEW=1 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" >/dev/null 2>&1; rc=$?
check "publish, notes unreadable: every upload tried, notes not edited, exit 1" '[ $rc = 1 ] && [ "$(uploaded)" = "$want" ] && ! grep -q "release edit" "$t/gh.log"'
: > "$t/gh.log"; FAIL_UPLOAD=1 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" >/dev/null 2>&1; rc=$?
check "publish with failing uploads: every upload tried (no checksum list: nothing is on the Release to list), notes edited, exit 1" '[ $rc = 1 ] && [ "$(uploaded)" = "$(echo "$want" | sed "s/SECURITY-SHA256SUMS //")" ] && grep -q "release edit" "$t/gh.log"'

# the notes section empty: the notes say the report is missing (the staged Markdown report has no digest to
# show it is this run's)
cp -r "$t/o2" "$t/o13"; : > "$t/o13/notes-section.md"
: > "$t/gh.log"; GH_NOTES="$t/n13" GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o13" > "$t/p13.out" 2>&1; rc=$?
check "publish, notes section empty: the notes say the report is missing, the staged report not used, exit 1" '[ $rc = 1 ] && grep -q "release edit" "$t/gh.log" && grep -q "no complete security section" "$t/p13.out" && ! grep -q "staged report used" "$t/p13.out"'
: > "$t/o13/assets/security-report.md"
: > "$t/gh.log"; rm -f "$t/edited.md"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o13" > "$t/p13.out" 2>&1; rc=$?
check "publish, no complete section anywhere: the notes say the report is missing and link the run, named, exit 1" '[ $rc = 1 ] && grep -q "release edit" "$t/gh.log" && grep -q "no complete security section" "$t/p13.out"'

# a damaged staged copy gives way to its intact scan artifact; a lost Markdown report is named, and the
# notes link the JSON report instead
cp -r "$t/o2" "$t/o14"; cp "$t/in/security-image-amd64/grype-image-linux-amd64.json" "$t/o14/assets/"
resum "$t/o14" grype-image-linux-amd64.json; printf '{"partial' > "$t/o14/assets/grype-image-linux-amd64.json"
rm "$t/o14/assets/security-report.md"
: > "$t/gh.log"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o14" > "$t/p14.out" 2>&1; rc=$?
check "publish: a damaged copy passed over for the intact one; the lost Markdown report named, the notes link the JSON one, exit 1" '[ $rc = 1 ] && grep -q "release upload v1.0.0 in/security-image-amd64/grype-image-linux-amd64.json" "$t/gh.log" && grep -q "does not match its checksum" "$t/p14.out" && grep -q "not recovered: security-report.md" "$t/p14.out" && ! grep -q "release upload v1.0.0 .*/security-report.md " "$t/gh.log" && grep -q "releases/download/v1.0.0/security-report.json" "$t/edited.md" && ! grep -q "releases/download/v1.0.0/security-report.md" "$t/edited.md"'

# an incomplete Markdown report is passed over and named, never replaced by the shorter notes section
cp -r "$t/o2" "$t/o15"; head -c 40 "$t/o2/assets/security-report.md" > "$t/o15/assets/security-report.md"
: > "$t/gh.log"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o15" > "$t/p15.out" 2>&1; rc=$?
check "publish: an incomplete Markdown report passed over and named, nothing in its place, exit 1" '[ $rc = 1 ] && grep -q "security-report.md is incomplete" "$t/p15.out" && grep -q "not recovered: security-report.md" "$t/p15.out" && ! grep -q "security-report.md " "$t/gh.log"'
# the Markdown report's upload fails on a nearly full body: the link the notes keep is to the JSON report
: > "$t/gh.log"; rm -f "$t/edited.md"; FAIL_UPLOAD_OF=security-report.md BIG_BODY=124400 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p23.out" 2>&1; rc=$?
check "publish, the Markdown report's upload fails, the body nearly full: the link-only notes point at the JSON report, exit 1" '[ $rc = 1 ] && grep -q "Too large for these notes" "$t/edited.md" && grep -q "security-report.json)" "$t/edited.md" && ! grep -q "security-report.md)" "$t/edited.md" && grep -q "not current on the Release: security-report.md" "$t/p23.out"'
# a rerun on the same Release: identical files are left alone; a changed one goes up as NAME.new and is
# swapped in only once it is there; a failed upload, delete or rename never removes the attached copy
: > "$t/gh.log"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1; cp "$t/remote" "$t/remote.first"
: > "$t/gh.log"; KEEP_REMOTE=1 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p30.out" 2>&1; rc=$?
check "publish, rerun with every file identical: nothing uploaded, nothing deleted, exit 0" '[ $rc = 0 ] && ! grep -q "release upload\|-X DELETE" "$t/gh.log" && cmp -s "$t/remote" "$t/remote.first"'
cp -r "$t/o2" "$t/o31"; echo '{"changed": true}' > "$t/o31/assets/security-report.json"; resum "$t/o31" security-report.json
: > "$t/gh.log"; rm -f "$t/edited.md"; KEEP_REMOTE=1 FAIL_UPLOAD_OF=security-report.json.new GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o31" > "$t/p31.out" 2>&1; rc=$?
check "publish, rerun, a changed file whose upload fails: the attached copy kept untouched, the checksum list still that of the attached copies, the notes call it an earlier copy and say where this run's is, named, exit 1" 'grep -q "security-report.json) (an earlier copy; this run.s is in the security-report artifact of" "$t/edited.md" && [ $rc = 1 ] && grep -q "upload failed: security-report.json (what is attached is kept)" "$t/p31.out" && [ "$(grep " security-report.json " "$t/remote")" = "$(grep " security-report.json " "$t/remote.first")" ] && [ "$(grep " SECURITY-SHA256SUMS " "$t/remote")" = "$(grep " SECURITY-SHA256SUMS " "$t/remote.first")" ]'
cp "$t/remote.first" "$t/remote"; : > "$t/gh.log"; KEEP_REMOTE=1 FAIL_DELETE=1 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o31" > "$t/p32.out" 2>&1; rc=$?
check "publish, rerun, the old copy cannot be deleted: both kept (the new as NAME.new), named, exit 1" '[ $rc = 1 ] && grep -q "security-report.json not swapped in" "$t/p32.out" && grep -q " security-report.json uploaded " "$t/remote" && grep -q " security-report.json.new uploaded " "$t/remote"'
cp "$t/remote.first" "$t/remote"; : > "$t/gh.log"; KEEP_REMOTE=1 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o31" > "$t/p33.out" 2>&1; rc=$?
check "publish, rerun, a changed file: uploaded as NAME.new, the old deleted, the new renamed; the others untouched" '[ "$(grep -c " security-report.json " "$t/remote")" = 1 ] && grep -q " security-report.json uploaded sha256:$(sha256sum < "$t/o31/assets/security-report.json" | cut -d" " -f1)$" "$t/remote" && ! grep -q "\.new " "$t/remote" && [ "$(grep -c "release upload" "$t/gh.log")" = 2 ]'
# the attached checksum list is written from the files attached, so each line matches its asset
: > "$t/gh.log"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o14" > /dev/null 2>&1
sums="$t/run/$(awk '/release upload .*SECURITY-SHA256SUMS /{print $5}' "$t/gh.log")"
check "publish: every attached file has its line in the attached checksum list, and each matches" '[ -s "$sums" ] && [ "$(grep -vc " SECURITY-SHA256SUMS " "$t/remote")" = "$(wc -l < "$sums")" ] && while read -r h n; do grep -q " $n uploaded sha256:$h$" "$t/remote" || exit 1; done < "$sums"'
# a file whose upload fails (here the VEX) is not linked from the notes: they name it and point to the run
: > "$t/gh.log"; rm -f "$t/edited.md"; FAIL_UPLOAD_OF=y-1.0.0.openvex.json GITHUB_RUN_ID=77 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p34.out" 2>&1; rc=$?
check "publish, the VEX upload fails: not linked, named with its artifact, not in the checksums; the others stay linked" '[ $rc = 1 ] && ! grep -q "download/v1.0.0/y-1.0.0.openvex.json" "$t/edited.md" && grep -q "y-1.0.0.openvex.json not attached; in the security-report artifact of https://github.com/x/y/actions/runs/77" "$t/edited.md" && grep -q "download/v1.0.0/security-report.json" "$t/edited.md" && [ -s "$t/run/publish-out/SECURITY-SHA256SUMS" ] && ! grep -q " y-1.0.0.openvex.json$" "$t/run/publish-out/SECURITY-SHA256SUMS"'
#
# every listing fails on a new Release: plain uploads only; the notes get the section, every file linked to the run
: > "$t/gh.log"; rm -f "$t/edited.md"; REMOTE_FAIL=1 GITHUB_RUN_ID=77 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p35.out" 2>&1; rc=$?
check "publish, the Release unlisted: named, every file uploaded without replacing, the notes keep their text and get the section with every file linked to the run, the checksum list not rewritten, exit 1" '[ $rc = 1 ] && grep -q "assets could not be listed" "$t/p35.out" && grep -q "release upload v1.0.0 .*security-report.json " "$t/gh.log" && ! grep -q -- "--clobber" "$t/gh.log" && grep -qx "notes" "$t/edited.md" && grep -q "security-report:begin" "$t/edited.md" && ! grep -q "download/v1.0.0/" "$t/edited.md" && grep -q "\[JSON\](https://github.com/x/y/actions/runs/77) (security-report.json: not known to be attached; this run.s is in the security-report artifact of" "$t/edited.md" && grep -q "checksum list is not rewritten" "$t/p35.out"'
# an SBOM (linked only by a wildcard) fails to upload: the notes name it with the artifact that holds it
: > "$t/gh.log"; rm -f "$t/edited.md"; FAIL_UPLOAD_OF=sbom-image-linux-amd64.syft.json GITHUB_RUN_ID=77 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p36.out" 2>&1; rc=$?
check "publish, an SBOM upload fails: the notes name it and its artifact (security-image-amd64), exit 1" '[ $rc = 1 ] && grep -q "Not current on this Release:\*\* sbom-image-linux-amd64.syft.json (not attached; in the security-image-amd64 artifact of https://github.com/x/y/actions/runs/77)" "$t/edited.md"'
# a rerun on a published Release whose report bundle is missing: the checksum list still covers every
# security result on the Release (the earlier report and VEX too), and nothing is named missing that is there
: > "$t/remote"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1
: > "$t/gh.log"; KEEP_REMOTE=1 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/no-out4" > "$t/p37.out" 2>&1
check "publish, a rerun without the bundle: nothing re-uploaded, the checksum list unchanged (it still lists the report and VEX)" '! grep -q "release upload" "$t/gh.log" && ! grep -q "not current on the Release: .*security-report" "$t/p37.out"'
# the checksum list's replacement fails: the attached one is linked as an earlier copy, this run's is in the artifact
cp -r "$t/o2" "$t/o38"; echo '{"changed": 2}' > "$t/o38/assets/security-report.json"; resum "$t/o38" security-report.json
: > "$t/gh.log"; rm -f "$t/edited.md"; KEEP_REMOTE=1 FAIL_UPLOAD_OF=SECURITY-SHA256SUMS.new GITHUB_RUN_ID=77 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o38" > "$t/p38.out" 2>&1; rc=$?
check "publish, the checksum list cannot be replaced: the notes link the attached one as an earlier copy and say where this run's is, exit 1" '[ $rc = 1 ] && grep -q "an earlier copy; this run.s is in the log of https://github.com/x/y/actions/runs/77" "$t/edited.md" && grep -q "security-report.json\$" "$t/run/publish-out/SECURITY-SHA256SUMS"'
# the listing after the uploads fails on a new Release: the checksum list is written from the last listing,
# attached and linked
: > "$t/gh.log"; rm -f "$t/edited.md"; LIST_FAIL_AT=2 GITHUB_RUN_ID=77 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p39.out" 2>&1; rc=$?
check "publish, the first listing after the uploads fails on a new Release: the checksum list written from the last, attached and linked, exit 1" '[ $rc = 1 ] && grep -q " SECURITY-SHA256SUMS uploaded " "$t/remote" && [ "$(wc -l < "$t/run/publish-out/SECURITY-SHA256SUMS")" = 5 ] && grep -q "download/v1.0.0/SECURITY-SHA256SUMS)" "$t/edited.md" && grep -q "download/v1.0.0/security-report.json)" "$t/edited.md"'
# only the last listing fails: the checksum list is written and attached; the notes follow the listing before it
: > "$t/gh.log"; rm -f "$t/edited.md"; LIST_FAIL_AT=3 GITHUB_RUN_ID=77 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p39b.out" 2>&1; rc=$?
check "publish, the last listing fails on a new Release: the checksum list attached, the notes follow the listing before it, exit 1" '[ $rc = 1 ] && grep -q " SECURITY-SHA256SUMS uploaded " "$t/remote" && [ "$(wc -l < "$t/run/publish-out/SECURITY-SHA256SUMS")" = 5 ] && grep -q "download/v1.0.0/security-report.json)" "$t/edited.md" && grep -q "download/v1.0.0/SECURITY-SHA256SUMS)" "$t/edited.md" && ! grep -q "Not current" "$t/edited.md" && grep -q "notes follow the listing before" "$t/p39b.out"'
# a VEX upload fails and the body has room for the link but not the paragraph naming it: the link alone
: > "$t/gh.log"; rm -f "$t/edited.md"; FAIL_UPLOAD_OF=y-1.0.0.openvex.json BIG_BODY=124550 GITHUB_RUN_ID=77 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p40.out" 2>&1; rc=$?
check "publish, room for the link but not for naming the missing file: the link alone, the file named in the log, exit 1" '[ $rc = 1 ] && grep -q "Too large for these notes" "$t/edited.md" && [ "$(wc -m < "$t/edited.md")" -le 125000 ] && grep -q "named in the log only" "$t/p40.out" && grep -q "not current on the Release: y-1.0.0.openvex.json" "$t/p40.out"'
# a rerun of a published Release where the Release cannot be listed at all: each plain upload is refused (each
# file is there); the notes get this run's section, every file linked to the run, the results said unconfirmed
: > "$t/remote"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1
: > "$t/gh.log"; KEEP_REMOTE=1 KEEP_BODY=1 REMOTE_FAIL=1 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p41.out" 2>&1; rc=$?
check "publish, a rerun with the Release unlisted: every plain upload refused and named; the notes rewritten with every file linked to the run and the results said unconfirmed, exit 1" '[ $rc = 1 ] && grep -q "upload failed: security-report.json" "$t/p41.out" && ! grep -q "download/v1.0.0/" "$t/edited.md" && grep -q "results could not be confirmed on the Release" "$t/edited.md" && [ "$(grep -c "security-report:begin" "$t/edited.md")" = 1 ]'
# a rerun without the bundle whose last listing fails: the checksum list is still that of the Release
: > "$t/gh.log"; KEEP_REMOTE=1 LIST_FAIL_AT=3 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/no-out5" > "$t/p42.out" 2>&1
check "publish, a rerun without the bundle and the last listing failing: the checksum list still lists the earlier report and VEX" 'grep -q "  security-report.json$" "$t/run/publish-out/SECURITY-SHA256SUMS" && grep -q "  y-1.0.0.openvex.json$" "$t/run/publish-out/SECURITY-SHA256SUMS"'
# the Release unlisted and the VEX upload failing on a new Release: no download link for it
: > "$t/gh.log"; rm -f "$t/edited.md"; REMOTE_FAIL=1 FAIL_UPLOAD_OF=y-1.0.0.openvex.json GITHUB_RUN_ID=77 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p43.out" 2>&1; rc=$?
check "publish, the Release unlisted and one upload failing: no download link for it, the run linked, exit 1" '[ $rc = 1 ] && ! grep -q "download/v1.0.0/y-1.0.0.openvex.json" "$t/edited.md" && grep -q "(y-1.0.0.openvex.json: not known to be attached; this run.s is in the security-report artifact of" "$t/edited.md"'
# a rerun whose first listing fails, with a changed JSON report: its plain upload is refused, and the
# listing after the uploads shows the attached copy differs, so the notes call it an earlier copy
: > "$t/remote"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1
: > "$t/gh.log"; rm -f "$t/edited.md"; KEEP_REMOTE=1 LIST_FAIL_AT=1 GITHUB_RUN_ID=77 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o31" > "$t/p44.out" 2>&1; rc=$?
check "publish, a rerun whose first listing fails, the JSON report changed: linked as an earlier copy with where this run's is, exit 1" '[ $rc = 1 ] && grep -q "security-report.json) (an earlier copy; this run.s is in the security-report artifact of https://github.com/x/y/actions/runs/77)" "$t/edited.md"'
# a rerun where the changed Markdown report's replacement fails and the changed JSON one is swapped in, on a
# nearly full body: the short form links the JSON report, this run's
cp -r "$t/o2" "$t/o45"; echo '{"changed": 3}' > "$t/o45/assets/security-report.json"; echo "one more line" >> "$t/o45/assets/security-report.md"; resum "$t/o45" security-report.json security-report.md
: > "$t/remote"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1
: > "$t/gh.log"; rm -f "$t/edited.md"; KEEP_REMOTE=1 FAIL_UPLOAD_OF=security-report.md.new BIG_BODY=124550 GITHUB_RUN_ID=77 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o45" > "$t/p45.out" 2>&1; rc=$?
check "publish, a rerun whose Markdown replacement fails, the body nearly full: the short form links this run's JSON report, exit 1" '[ $rc = 1 ] && grep -q "Too large for these notes" "$t/edited.md" && grep -q "download/v1.0.0/security-report.json)" "$t/edited.md" && ! grep -q "security-report.md)" "$t/edited.md"'
# a rerun where each rename fails after its delete: the checksum list is there only as SECURITY-SHA256SUMS.new,
# and the notes link that and say so
: > "$t/remote"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1
: > "$t/gh.log"; rm -f "$t/edited.md"; KEEP_REMOTE=1 FAIL_RENAME=1 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o38" > "$t/p46.out" 2>&1; rc=$?
check "publish, a rerun whose renames fail: the checksum list linked as SECURITY-SHA256SUMS.new and said so, exit 1" '[ $rc = 1 ] && grep -q " SECURITY-SHA256SUMS.new uploaded " "$t/remote" && ! grep -q " SECURITY-SHA256SUMS uploaded " "$t/remote" && grep -q "(https://github.com/x/y/releases/download/v1.0.0/SECURITY-SHA256SUMS.new) (attached as SECURITY-SHA256SUMS.new)" "$t/edited.md"'
# a rerun where the changed VEX is attached only as .new (its rename fails): the checksum list lists it so
cp -r "$t/o2" "$t/o47"; echo '{"changed": 4}' > "$t/o47/assets/y-1.0.0.openvex.json"; sed -i "/ y-1.0.0.openvex.json$/d" "$t/o47/assets/SECURITY-SHA256SUMS"
: > "$t/remote"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1
: > "$t/gh.log"; KEEP_REMOTE=1 FAIL_RENAME=1 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o47" > "$t/p47.out" 2>&1
check "publish, a rerun whose VEX rename fails: the checksum list lists y-1.0.0.openvex.json.new with its digest" 'grep -q "^$(sha256sum < "$t/o47/assets/y-1.0.0.openvex.json" | cut -d" " -f1)  y-1.0.0.openvex.json.new$" "$t/run/publish-out/SECURITY-SHA256SUMS"'
# the Markdown report's upload fails on a new Release: every link to it goes to this run's JSON report
: > "$t/gh.log"; rm -f "$t/edited.md"; FAIL_UPLOAD_OF=security-report.md GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p48.out" 2>&1; rc=$?
check "publish, the Markdown report's upload fails: its links go to the JSON report, exit 1" '[ $rc = 1 ] && ! grep -q "download/v1.0.0/security-report.md" "$t/edited.md" && grep -q "\[report\](https://github.com/x/y/releases/download/v1.0.0/security-report.json)" "$t/edited.md"'
# a rerun whose renames fail, on a body with room for the link only: the link goes to security-report.md.new
: > "$t/remote"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1
: > "$t/gh.log"; rm -f "$t/edited.md"; KEEP_REMOTE=1 FAIL_RENAME=1 BIG_BODY=124550 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o45" > "$t/p49.out" 2>&1; rc=$?
check "publish, a rerun whose renames fail, room for the link only: it goes to security-report.md.new, no paragraph, no earlier copy, exit 1" '[ $rc = 1 ] && grep -q "named in the log only" "$t/p49.out" && grep -q "(https://github.com/x/y/releases/download/v1.0.0/security-report.md.new)" "$t/edited.md" && ! grep -q "earlier copy" "$t/edited.md" && ! grep -q "attached as" "$t/edited.md"'
# a rename that lands but whose response is lost: the last listing shows the names, so the notes link them
: > "$t/remote"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1
: > "$t/gh.log"; rm -f "$t/edited.md"; KEEP_REMOTE=1 LOST_RENAME=1 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o38" > "$t/p50.out" 2>&1; rc=$?
check "publish, a rerun whose rename responses are lost: the notes link the names as renamed, no .new" '[ $rc = 1 ] && grep -q " SECURITY-SHA256SUMS uploaded " "$t/remote" && grep -q "download/v1.0.0/SECURITY-SHA256SUMS)" "$t/edited.md" && ! grep -q "\.new" "$t/edited.md"'
# the id of NAME.new cannot be looked up: the old copy is not deleted
: > "$t/remote"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1
: > "$t/gh.log"; KEEP_REMOTE=1 LOOKUP_FAIL=1 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o31" > "$t/p51.out" 2>&1; rc=$?
check "publish, a rerun whose id lookup fails: nothing deleted, the old copy kept, named, exit 1" '[ $rc = 1 ] && ! grep -q -- "-X DELETE" "$t/gh.log" && grep -q " security-report.json uploaded " "$t/remote" && grep -q "security-report.json not swapped in" "$t/p51.out"'
# a rerun of a published Release, all identical, whose last listing fails: the notes it rewrites keep every link
: > "$t/remote"; rm -f "$t/edited.md"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1; cp "$t/edited.md" "$t/edited.first"
: > "$t/gh.log"; KEEP_REMOTE=1 KEEP_BODY=1 LIST_FAIL_AT=3 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p52.out" 2>&1; rc=$?
check "publish, an identical rerun whose last listing fails: the notes as before, every link kept, exit 1" '[ $rc = 1 ] && cmp -s "$t/edited.md" "$t/edited.first"'
# the last listing fails and so does the checksum list's upload: its link goes to the run, the others kept
: > "$t/gh.log"; rm -f "$t/edited.md"; LIST_FAIL_AT=3 FAIL_UPLOAD_OF=SECURITY-SHA256SUMS GITHUB_RUN_ID=77 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p53.out" 2>&1; rc=$?
check "publish, the last listing and the checksum list's upload fail: its link goes to the run, saying where this run's is, the others kept, exit 1" '[ $rc = 1 ] && grep -q "\](https://github.com/x/y/actions/runs/77) (SECURITY-SHA256SUMS: not known to be attached; this run.s is in the log of https://github.com/x/y/actions/runs/77)" "$t/edited.md" && grep -q "download/v1.0.0/security-report.json)" "$t/edited.md"'
# a rerun with a changed result whose listing after the uploads fails: the checksum list is still rewritten
: > "$t/remote"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1
: > "$t/gh.log"; KEEP_REMOTE=1 LIST_FAIL_AT=2 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o31" > "$t/p54.out" 2>&1; rc=$?
check "publish, a rerun whose listing after the uploads fails: the attached checksum list has the changed file's new digest" 'h="$(awk "\$2 == \"SECURITY-SHA256SUMS\" {print substr(\$4, 8)}" "$t/remote")"; [ "$h" = "$(sha256sum < "$t/run/publish-out/SECURITY-SHA256SUMS" | cut -d" " -f1)" ] && grep -q "^$(sha256sum < "$t/o31/assets/security-report.json" | cut -d" " -f1)  security-report.json$" "$t/run/publish-out/SECURITY-SHA256SUMS"'
# a file the report lists that is in no place (lost from the bundle, in no scan artifact): named as not
# available from this run, its link removed
cp -r "$t/o2" "$t/o55"; rm "$t/o55/assets/security-report.json"
: > "$t/gh.log"; rm -f "$t/edited.md"; GITHUB_RUN_ID=77 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o55" > "$t/p55.out" 2>&1; rc=$?
check "publish, a listed file in no place: its link removed, named not available from this run, exit 1" '[ $rc = 1 ] && ! grep -q "download/v1.0.0/security-report.json" "$t/edited.md" && grep -q "security-report.json not attached; not available from this run (https://github.com/x/y/actions/runs/77)" "$t/edited.md"'
# a rerun adding an SBOM whose first listing fails: the checksum list is attached against the next listing,
# so it replaces the earlier one and lists the new SBOM
: > "$t/remote"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1
echo '{"bomFormat":"CycloneDX"}' > "$t/in/security-image-amd64/sbom-image-linux-amd64.cdx.json"
: > "$t/gh.log"; KEEP_REMOTE=1 LIST_FAIL_AT=1 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p56.out" 2>&1
check "publish, a rerun adding an SBOM whose first listing fails: the attached checksum list replaced, listing the new SBOM" 'h="$(awk "\$2 == \"SECURITY-SHA256SUMS\" {print substr(\$4, 8)}" "$t/remote")"; [ "$h" = "$(sha256sum < "$t/run/publish-out/SECURITY-SHA256SUMS" | cut -d" " -f1)" ] && grep -q "  sbom-image-linux-amd64.cdx.json$" "$t/run/publish-out/SECURITY-SHA256SUMS"'
rm "$t/in/security-image-amd64/sbom-image-linux-amd64.cdx.json"
# a rerun without the report bundle on a Release whose notes have an earlier section: replaced by one saying
# the report is missing (the earlier one may no longer hold)
: > "$t/remote"; rm -f "$t/edited.md"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1
: > "$t/gh.log"; KEEP_REMOTE=1 KEEP_BODY=1 GITHUB_RUN_ID=77 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/no-out" > "$t/p58.out" 2>&1; rc=$?
check "publish, a rerun without the bundle: the earlier section replaced by one saying the report is missing, linking the run, exit 1" '[ $rc = 1 ] && [ "$(grep -c "security-report:begin" "$t/edited.md")" = 1 ] && grep -q "its bundle is missing): see \[the run\](https://github.com/x/y/actions/runs/77)" "$t/edited.md" && ! grep -q "Assets:" "$t/edited.md"'
# a rerun whose notes read, or edit, fails once: tried again, and the notes are written
: > "$t/remote"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1
: > "$t/gh.log"; rm -f "$t/edited.md"; KEEP_REMOTE=1 FAIL_VIEW_ONCE=1 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o38" > "$t/p59.out" 2>&1
check "publish, the notes read fails once: read again, the notes written" '[ "$(grep -c "release view .*body" "$t/gh.log")" = 2 ] && [ "$(grep -c "security-report:begin" "$t/edited.md")" = 1 ]'
: > "$t/gh.log"; rm -f "$t/edited.md"; KEEP_REMOTE=1 FAIL_EDIT_ONCE=1 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o38" > "$t/p60.out" 2>&1
check "publish, the notes edit fails once: edited again, the notes written" '[ "$(grep -c "release edit" "$t/gh.log")" = 2 ] && [ "$(grep -c "security-report:begin" "$t/edited.md")" = 1 ]'
# a retry after a failed delete: the newer copy staged as NAME.new is used as it is, never uploaded over
: > "$t/remote"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1
KEEP_REMOTE=1 FAIL_DELETE=1 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o31" > /dev/null 2>&1
staged="$(grep " security-report.json.new " "$t/remote")"
: > "$t/gh.log"; KEEP_REMOTE=1 FAIL_UPLOAD_OF=security-report.json.new GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o31" > "$t/p61.out" 2>&1
check "publish, a retry after a failed delete: the staged NAME.new used as it is (no upload), the old deleted, renamed" '[ -n "$staged" ] && ! grep -q "release upload .*security-report.json" "$t/gh.log" && grep -q " security-report.json uploaded sha256:$(sha256sum < "$t/o31/assets/security-report.json" | cut -d" " -f1)$" "$t/remote" && ! grep -q " security-report.json.new" "$t/remote"'
# a retry with a still newer copy while NAME.new holds the previous one: it is staged as NAME.new2 and the
# NAME.new copy is left alone
: > "$t/remote"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1
KEEP_REMOTE=1 FAIL_DELETE=1 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o31" > /dev/null 2>&1; staged="$(grep " security-report.json.new " "$t/remote")"
: > "$t/gh.log"; KEEP_REMOTE=1 FAIL_UPLOAD_OF=security-report.json.new2 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o38" > "$t/p62.out" 2>&1
check "publish, a retry with a newer copy whose staging upload fails: NAME.new untouched, the canonical copy kept" '[ -n "$staged" ] && [ "$(grep " security-report.json.new " "$t/remote")" = "$staged" ] && grep -q " security-report.json uploaded " "$t/remote" && grep -q "release upload v1.0.0 .*security-report.json.new2 " "$t/gh.log"'
# every listing fails on a rerun of a Release whose notes have an earlier section: replaced by this run's
cp -r "$t/o2" "$t/o63"; sed -i "s#<!-- security-report:end -->#GATING: CVE-2026-0001 (this run)\n<!-- security-report:end -->#" "$t/o63/notes-section.md"; resum "$t/o63" notes-section.md
: > "$t/remote"; rm -f "$t/edited.md"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1
: > "$t/gh.log"; KEEP_REMOTE=1 KEEP_BODY=1 REMOTE_FAIL=1 GITHUB_RUN_ID=77 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o63" > "$t/p63.out" 2>&1; rc=$?
check "publish, every listing fails on a Release with an earlier section: this run's section replaces it, saying unconfirmed, exit 1" '[ $rc = 1 ] && grep -q "GATING: CVE-2026-0001" "$t/edited.md" && [ "$(grep -c "security-report:begin" "$t/edited.md")" = 1 ] && grep -q "could not be confirmed on the Release.*see \[the run\](https://github.com/x/y/actions/runs/77)" "$t/edited.md"'
# no upload anywhere in this file replaced an attached file (gh's --clobber deletes before it uploads)
check "publish: no upload used --clobber" '[ ! -e "$t/clobber-used" ]'
# a body with an earlier section and no room for even the link once it is removed: the section still goes
: > "$t/gh.log"; rm -f "$t/edited.md"; BIG_BODY=124995 BIG_SECTION=1 GITHUB_RUN_ID=77 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p64.out" 2>&1; rc=$?
check "publish, no room even for the link on a body with an earlier section: that section removed anyway, named, exit 1" '[ $rc = 1 ] && [ -e "$t/edited.md" ] && ! grep -q "No gating findings" "$t/edited.md" && grep -q "earlier section removed" "$t/p64.out" && { [ "$(grep -c "security-report:begin" "$t/edited.md")" = 0 ] || grep -q "every release run for v1.0.0" "$t/edited.md"; }'
# each section says which run made it
: > "$t/gh.log"; rm -f "$t/edited.md"; GITHUB_RUN_ID=77 GITHUB_RUN_ATTEMPT=2 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1
check "publish: the section names the run and attempt that made it, and links every release run for the tag" 'grep -q "^_The results of \[run 77, attempt 2\](https://github.com/x/y/actions/runs/77), as of that run; \[every release run for v1.0.0\](https://github.com/x/y/actions/workflows/release.yml?query=branch%3Av1.0.0) shows any later one\._$" "$t/edited.md"'
# packages-release's create failed: there is no Release; the step creates it, then attaches and writes the notes
: > "$t/remote"; : > "$t/gh.log"; rm -f "$t/edited.md"; MISSING_RELEASE=1 VALIDATED=true GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p65.out" 2>&1; rc=$?
check "publish, no Release yet: created (--verify-tag), every file attached, the notes written" 'grep -q "release create v1.0.0 .*--verify-tag" "$t/gh.log" && grep -q " security-report.json uploaded " "$t/remote" && [ "$(grep -c "security-report:begin" "$t/edited.md")" = 1 ]'
# the staged Markdown report fails its checksum and the notes section is missing: the notes do not take that
# copy (an earlier report's findings); they say the report is missing
cp -r "$t/o2" "$t/o66"; rm "$t/o66/notes-section.md"; echo "No gating findings (an earlier report)." >> "$t/o66/assets/security-report.md"
: > "$t/gh.log"; rm -f "$t/edited.md"; GITHUB_RUN_ID=77 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o66" > "$t/p66.out" 2>&1; rc=$?
check "publish, the staged Markdown report fails its checksum, no notes section: the notes say the report is missing, exit 1" '[ $rc = 1 ] && ! grep -q "an earlier report" "$t/edited.md" && grep -q "its bundle is missing" "$t/edited.md"'
# no Release and the packages did not pass (packages-release failed before its create): none is made, named
: > "$t/remote"; : > "$t/gh.log"; rm -f "$t/edited.md"; MISSING_RELEASE=1 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p67.out" 2>&1; rc=$?
check "publish, no Release and the packages not passed: no Release made, named, exit 1" '[ $rc = 1 ] && ! grep -q "release create" "$t/gh.log" && grep -q "its packages did not pass: none is made here" "$t/p67.out"'
# a damaged Markdown report beside an intact notes section and JSON report, on a nearly full body: the
# damaged copy fails the producer's own checksum, so it is not attached and the link goes to the JSON report
cp -r "$t/o2" "$t/o68"; echo "No gating findings (lost one)." >> "$t/o68/assets/security-report.md"
: > "$t/gh.log"; rm -f "$t/edited.md"; BIG_BODY=124550 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o68" > "$t/p68.out" 2>&1; rc=$?
check "publish, a damaged Markdown report on a nearly full body: passed over by its checksum, the link goes to the JSON report, exit 1" '[ $rc = 1 ] && grep -q "security-report.md does not match its checksum" "$t/p68.out" && grep -q "download/v1.0.0/security-report.json)" "$t/edited.md" && ! grep -q "security-report.md)" "$t/edited.md"'
# the scan gate failed on a rerun of a published tag (packages-release skipped, VALIDATED unset): the existing
# Release's earlier section is replaced by this run's, with the new finding; no Release is made
: > "$t/remote"; rm -f "$t/edited.md"; VALIDATED=true GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1
: > "$t/gh.log"; KEEP_REMOTE=1 KEEP_BODY=1 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o63" > "$t/p69.out" 2>&1
check "publish, the scan gate failed on an existing Release: its section replaced with this run's finding, nothing created" 'grep -q "GATING: CVE-2026-0001" "$t/edited.md" && [ "$(grep -c "security-report:begin" "$t/edited.md")" = 1 ] && ! grep -q "release create" "$t/gh.log"'
# a notes section that is not the one the report wrote (an earlier clean row in it): it fails the bundle's
# checksum list, and the notes say the report is missing instead
cp -r "$t/o2" "$t/o70"; sed -i "s#<!-- security-report:end -->#No gating findings (an earlier row).\n<!-- security-report:end -->#" "$t/o70/notes-section.md"
: > "$t/gh.log"; rm -f "$t/edited.md"; GITHUB_RUN_ID=77 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o70" > "$t/p70.out" 2>&1; rc=$?
check "publish, a notes section that does not match the bundle's checksum list: not used, the notes say the report is missing, exit 1" '[ $rc = 1 ] && ! grep -q "an earlier row" "$t/edited.md" && grep -q "notes-section.md does not match" "$t/p70.out" && grep -q "its bundle is missing" "$t/edited.md"'
# on-main, the read-only job security-publish needs: the event's commit on main, or not, or unreadable
yq '.jobs.on-main.steps[] | select(.name == "The event'"'"'s commit is on main") | .run' "$repo/.github/workflows/release.yml" > "$t/on-main.sh"
for v in "ON_MAIN=behind:0" "ON_MAIN=identical:0" "ON_MAIN=ahead:1" "ON_MAIN=diverged:1" "COMPARE_FAIL=1:1"; do
  : > "$t/gh.log"; env "${v%:*}" GITHUB_REPOSITORY=x/y GITHUB_SHA=abc123 bash -e "$t/on-main.sh" > "$t/p71.out" 2>&1; rc=$?
  check "on-main, ${v%:*}: exit ${v##*:}, the event's commit compared with main" '[ $rc = "${v##*:}" ] && grep -q "api repos/x/y/compare/main...abc123" "$t/gh.log"'
done
# a tag with a character the step does not write: nothing is written, named
: > "$t/remote"; : > "$t/gh.log"; rm -f "$t/edited.md"; GITHUB_REF_NAME='v1#x' GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p73.out" 2>&1; rc=$?
check "publish, a tag with a character the step does not write: nothing written, named, exit 1" '[ $rc = 1 ] && ! grep -q "release upload\|release edit" "$t/gh.log" && grep -q "has characters this step does not write" "$t/p73.out"'
# a tag with a plus (build metadata): the link to every release run encodes it
: > "$t/remote"; : > "$t/gh.log"; rm -f "$t/edited.md"; GITHUB_REF_NAME=v1.2.3+build.1 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p74.out" 2>&1
check "publish, a tag with a plus: the release-runs link encodes it (%2B)" 'grep -q "release.yml?query=branch%3Av1.2.3%2Bbuild.1)" "$t/edited.md"'
# every notes edit fails on a rerun: the earlier section stays, and it says whose results it holds and links
# every release run for the tag, where the later (red) run is
: > "$t/remote"; rm -f "$t/edited.md"; GITHUB_RUN_ID=77 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1; cp "$t/edited.md" "$t/edited.first"
: > "$t/gh.log"; KEEP_REMOTE=1 KEEP_BODY=1 FAIL_EDIT=1 GITHUB_RUN_ID=78 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o63" > "$t/p72.out" 2>&1; rc=$?
check "publish, every notes edit fails: the earlier section stays, naming its run and linking every release run for the tag, exit 1" '[ $rc = 1 ] && cmp -s "$t/edited.md" "$t/edited.first" && grep -q "results of \[run 77, attempt 1\]" "$t/edited.md" && grep -q "every release run for v1.0.0\](https://github.com/x/y/actions/workflows/release.yml?query=branch%3Av1.0.0)" "$t/edited.md" && grep -q "the release notes were not updated" "$t/p72.out"'
# a first publication whose body has room for the pointer but not for the link-only form: the pointer
: > "$t/remote"; : > "$t/gh.log"; rm -f "$t/edited.md"; BIG_BODY=124699 GITHUB_RUN_ID=77 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p75.out" 2>&1; rc=$?
check "publish, room for the pointer only on a first publication: the pointer to the run and every release run, named, exit 1" '[ $rc = 1 ] && grep -q "Security report: see \[the run\](https://github.com/x/y/actions/runs/77); \[every release run for v1.0.0\]" "$t/edited.md" && grep -q "room only for a pointer" "$t/p75.out" && [ "$(wc -m < "$t/edited.md")" -le 125000 ]'
# a publisher-only retry (attempt 2) of attempt 1's report: the section says attempt 1, whose results they are
: > "$t/remote"; : > "$t/gh.log"; rm -f "$t/edited.md"; GITHUB_RUN_ID=77 GITHUB_RUN_ATTEMPT=2 REPORT_ATTEMPT=1 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1
check "publish, a publisher-only retry: the section names the attempt that made the report" 'grep -q "^_The results of \[run 77, attempt 1\]" "$t/edited.md"'
# no report bundle: a licence-text directory in the scan artifact is attached as one archive
mkdir -p "$t/in/security-source/licence-texts-linux-amd64/example.com/m"; echo "MIT text" > "$t/in/security-source/licence-texts-linux-amd64/example.com/m/LICENSE"
: > "$t/gh.log"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/no-out2" > "$t/p25.out" 2>&1; rc=$?
lt="$(awk '/release upload .*licence-texts-linux-amd64.tar.gz /{print $5}' "$t/gh.log")"; ls_="$t/run/$(awk '/release upload .*SECURITY-SHA256SUMS /{print $5}' "$t/gh.log")"
check "publish with no bundle: a licence-text directory attached as one archive, with its line in the attached checksum list, exit 1" '[ $rc = 1 ] && [ -s "$lt" ] && grep -qx "$(sha256sum < "$lt" | cut -d" " -f1)  licence-texts-linux-amd64.tar.gz" "$ls_"'
rm -r "$t/in/security-source/licence-texts-linux-amd64"
# the report's licence-text archive lost, its checksum kept: the scan artifact's directory archived again and
# attached (its bytes differ from the report's archive, so the checksum is not held against it)
mkdir -p "$t/in/security-source/licence-texts-linux-amd64/example.com/m"; echo "MIT text" > "$t/in/security-source/licence-texts-linux-amd64/example.com/m/LICENSE"
cp -r "$t/o2" "$t/o26"; echo "0000000000000000000000000000000000000000000000000000000000000000  licence-texts-linux-amd64.tar.gz" >> "$t/o26/assets/SECURITY-SHA256SUMS"
: > "$t/gh.log"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o26" > "$t/p26.out" 2>&1; rc=$?
lt="$(awk '/release upload .*licence-texts-linux-amd64.tar.gz /{print $5}' "$t/gh.log")"; ls_="$t/run/$(awk '/release upload .*SECURITY-SHA256SUMS /{print $5}' "$t/gh.log")"
check "publish: a lost licence-text archive archived again and attached, with a checksum list that matches it" '[ -s "$lt" ] && grep -q "archived again" "$t/p26.out" && grep -qx "$(sha256sum < "$lt" | cut -d" " -f1)  licence-texts-linux-amd64.tar.gz" "$ls_" && grep -q "  security-report.json$\|  grype-image-linux-amd64.json$" "$ls_"'
rm -r "$t/in/security-source/licence-texts-linux-amd64"
# release files (the agent's verified archives, in in/release-files) take the same path: attached, and a
# changed one replaced by staging, never by an upload over it
mkdir -p "$t/in/release-files"; echo one > "$t/in/release-files/y-1.0.0-linux-amd64.tar.gz"
: > "$t/remote"; GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > /dev/null 2>&1
first="$(grep " y-1.0.0-linux-amd64.tar.gz uploaded " "$t/remote")"
echo two > "$t/in/release-files/y-1.0.0-linux-amd64.tar.gz"; : > "$t/gh.log"
KEEP_REMOTE=1 GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/o2" > "$t/p90.out" 2>&1
check "publish: a release file is attached, and a changed one replaced by staging, not by an upload over it" '[ -n "$first" ] && grep -q "release upload v1.0.0 .*y-1.0.0-linux-amd64.tar.gz.new " "$t/gh.log" && grep -q " y-1.0.0-linux-amd64.tar.gz uploaded sha256:$(echo two | sha256sum | cut -d" " -f1)$" "$t/remote" && ! grep -q "y-1.0.0-linux-amd64.tar.gz.new" "$t/remote"'
rm -r "$t/in/release-files"
# the agent keeps an attached signature bundle that verifies, and one it cannot read (part 4e §4); a
# repository without that step skips these cases
yq '.jobs.security-publish.steps[] | select(.name == "Keep an attached signature bundle that verifies") | .run' "$repo/.github/workflows/release.yml" > "$t/bundle.sh"
if [ -s "$t/bundle.sh" ] && [ "$(cat "$t/bundle.sh")" != null ]; then
  mkdir -p "$t/kb/bin"
  cat > "$t/kb/bin/gh" <<'KB'
#!/usr/bin/env bash
case "$1 $2" in
  "api repos/"*) [ -n "${KB_LIST_FAIL:-}" ] && { echo "HTTP 502" >&2; exit 1; }; printf 'SHA256SUMS\nSHA256SUMS.sigstore.json\n'; exit 0;;
  "release download") [ -n "${KB_DL_FAIL:-}" ] && { echo "HTTP 502" >&2; exit 1; }
     d=""; while [ $# -gt 0 ]; do [ "$1" = --dir ] && d="$2"; shift; done; echo sums > "$d/SHA256SUMS"; echo old > "$d/SHA256SUMS.sigstore.json"; exit 0;;
esac; exit 2
KB
  printf '#!/bin/sh\nexit 0\n' > "$t/kb/bin/cosign"; chmod +x "$t/kb/bin/gh" "$t/kb/bin/cosign"
  kb() { rm -rf "$t/kb/w"; mkdir -p "$t/kb/w/in/release-files"; echo sums > "$t/kb/w/in/release-files/SHA256SUMS"; echo new > "$t/kb/w/in/release-files/SHA256SUMS.sigstore.json"
         (cd "$t/kb/w" && PATH="$t/kb/bin:$PATH" GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y bash "$t/bundle.sh") > "$t/kb/out" 2>&1; }
  KB_DL_FAIL=1 kb; rc=$?
  check "bundle: an attached bundle that cannot be read is kept (this one not attached) and named, exit 1" '[ $rc = 1 ] && [ ! -e "$t/kb/w/in/release-files/SHA256SUMS.sigstore.json" ] && grep -q "could not be read" "$t/kb/out"'
  KB_LIST_FAIL=1 kb; rc=$?
  check "bundle: the Release unlisted: the attached bundle kept and named, exit 1" '[ $rc = 1 ] && [ ! -e "$t/kb/w/in/release-files/SHA256SUMS.sigstore.json" ] && grep -q "could not be listed" "$t/kb/out"'
  kb; rc=$?
  check "bundle: an attached bundle that verifies this SHA256SUMS is kept, exit 0" '[ $rc = 0 ] && [ ! -e "$t/kb/w/in/release-files/SHA256SUMS.sigstore.json" ]'
fi
# publication recognises a result by the contract's own name templates: a template renamed in a copy of
# assets.json still gets its file into the checksum list
jq '.ecosystems.go.licence_inventory = "inventory-linux-{arch}.csv"' "$repo/ci/security/assets.json" > "$t/assets-renamed.json"
echo "m,u,MIT" > "$t/in/security-source/inventory-linux-amd64.csv"
: > "$t/remote"; : > "$t/gh.log"; ASSETS="$t/assets-renamed.json" GITHUB_REF_NAME=v1.0.0 GITHUB_REPOSITORY=x/y pub "$t/no-out3" > "$t/p91.out" 2>&1
ls_="$t/run/$(awk '/release upload .*SECURITY-SHA256SUMS /{print $5}' "$t/gh.log")"
check "publish: a renamed licence template's file is still in the checksum list" '[ -f "$ls_" ] && grep -qx "$(sha256sum < "$t/in/security-source/inventory-linux-amd64.csv" | cut -d" " -f1)  inventory-linux-amd64.csv" "$ls_"'
rm "$t/in/security-source/inventory-linux-amd64.csv"
rm -rf "$t"; exit $bad
