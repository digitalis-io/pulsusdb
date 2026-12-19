#!/usr/bin/env bash
# ci/security/test_workflows.sh : every job gets the inputs of the shared steps it runs.
#   - a job that runs ci/security/detect.sh checks out every file detect.sh reads (detect.sh inputs): a
#     sparse checkout without one gives a wrong answer, not an error;
#   - a job that reads a build pin (a name in ci/pins.env) loads the pins first, through the one shared
#     step (.github/actions/pins), and a sparse checkout before it holds the pins file and the action;
#   - a release's verified files reach the Release only whole: the job that verifies sets its "verified"
#     output after storing them ("files"), and the job that attaches does so only once it has them.
# The workflows are read with yq (on GitHub's Ubuntu runners). Same file in both repositories.
set -uo pipefail
repo="$(cd "$(dirname "$0")/../.." && pwd)"; cd "$repo"; bad=0
# the inputs of the shared steps: each discovered, or the test fails (it never checks against nothing)
inputs="$(ci/security/detect.sh inputs)" && [ -n "$inputs" ] || { echo "FAIL detect.sh inputs gave nothing"; exit 1; }
pins=""
if [ -f ci/pins.env ]; then
  pins="$(grep -v '^#' ci/pins.env | cut -d= -f1 | tr '\n' ' ')"; [ -n "${pins// /}" ] || { echo "FAIL ci/pins.env names no pin"; exit 1; }
fi
for wf in .github/workflows/*.yml; do
  yq -o=json "$wf" > "${TMPDIR:-/tmp}/wf.json" || { echo "FAIL $wf: not read"; bad=1; continue; }
  out="$(INPUTS="$inputs" PINS="$pins" WF="$wf" python3 - "${TMPDIR:-/tmp}/wf.json" <<'PY'
import json, os, sys
wf = json.load(open(sys.argv[1])); name = os.environ["WF"]
inputs = os.environ["INPUTS"].split(); pins = os.environ["PINS"].split()
for job, j in (wf.get("jobs") or {}).items():
    steps = j.get("steps") or []
    def text(s): return json.dumps(s)
    sparse = None; loaded = False
    for s in steps:
        u = s.get("uses", "") or ""
        if u.startswith("actions/checkout@"):
            sp = (s.get("with") or {}).get("sparse-checkout")
            sparse = None if not sp else [x.strip() for x in str(sp).replace("\\n", "\n").split("\n") if x.strip()]
        if "ci/security/detect.sh" in text(s) and sparse is not None:
            lost = [f for f in inputs + ["ci/security"] if not any(f == p or f.startswith(p.rstrip("/") + "/") for p in sparse)]
            if lost: print(f"FAIL {name} {job}: runs detect.sh after a sparse checkout without {', '.join(lost)}")
        if u == "./.github/actions/pins":
            loaded = True
            if sparse is not None:
                lost = [f for f in ("ci/pins.env", ".github/actions/pins") if f not in sparse]
                if lost: print(f"FAIL {name} {job}: loads the pins after a sparse checkout without {', '.join(lost)}")
        reads = [p for p in pins if f"env.{p}" in text(s) or f"${p}" in text(s) or "${" + p in text(s)]
        if reads and not loaded and u != "./.github/actions/pins":
            print(f"FAIL {name} {job}: reads {', '.join(reads)} before loading the pins (.github/actions/pins)")
    ids = [s.get("id") for s in steps]
    outs = j.get("outputs") or {}
    if "verified" in outs:  # the verified files are stored (id files) before verified is set
        if "files" not in ids or "verified" not in ids: print(f"FAIL {name} {job}: outputs verified without a files step and a verified step")
        elif ids.index("verified") < ids.index("files"): print(f"FAIL {name} {job}: sets verified before the verified files are stored")
    handoff = any("release-files" in (jj.get("outputs") or {}) for jj in (wf.get("jobs") or {}).values())
    if handoff and any(s.get("name") == "Attach to the Release" for s in steps):  # attached only once downloaded
        dl = [s for s in steps if s.get("id") == "files" and (s.get("uses") or "").startswith("actions/download-artifact@")]
        if not dl: print(f"FAIL {name} {job}: attaches to the Release with no download of the verified files (id files)")
        for s in steps:
            if s.get("name") == "Attach to the Release" and "steps.files.outcome == 'success'" not in str(s.get("if", "")):
                print(f"FAIL {name} {job}: attaches to the Release without the verified files")
PY
)"
  [ -z "$out" ] || { echo "$out"; bad=1; }
done
# a default the script owns is not given again: the nightly passes SUPPORTED_MINORS through, unset or not
if grep -n 'vars\.SUPPORTED_MINORS *||' .github/workflows/*.yml; then echo "FAIL a workflow gives SUPPORTED_MINORS a default: rescan.py owns it"; bad=1; fi
[ $bad = 0 ] && echo "ok   every job gets the inputs of the shared steps it runs"
exit $bad
