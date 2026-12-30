#!/usr/bin/env python3
"""ci/security/findings.py : which scanner findings count, decided once (design §2 #7, #18, #23). The
scan scripts and the release report both call it, so a policy change reaches them together.

  findings.py grype-gate FILE             print each gating grype finding; exit 1 if there is one, 2 if
                                          FILE is not one readable grype report (never a pass)
  findings.py sbom-has-type FILE TYPE     exit 0 if the syft SBOM FILE lists a package of TYPE (rust-crate,
                                          go-module): the product's own dependencies were seen

Rules:
  - a grype report is readable when it is one JSON object whose matches are each a readable match: a
    non-blank vulnerability id and package name, a severity and a fix state among grype's values
    (ignoredMatches need only the id and the name);
  - a grype finding gates a release when it is Critical or High with a fix (fix state "fixed");
  - the nightly rescan tracks every Critical and High finding, fixed or not;
  - a govulncheck finding counts when it is called (its first frame names a function) and its id is
    not an unexpired acceptance.
Same file in both repositories.
"""
import json, sys

SEVERITIES = ("Critical", "High", "Medium", "Low", "Negligible", "Unknown")  # most severe first
FIX_STATES = ("fixed", "not-fixed", "wont-fix", "unknown", "")

def text(v): return isinstance(v, str) and v.strip() != ""

def valid_match(m, gate=True):
    v, a = (m.get("vulnerability"), m.get("artifact")) if isinstance(m, dict) else (None, None)
    if not (isinstance(v, dict) and isinstance(a, dict) and text(v.get("id")) and text(a.get("name"))): return False
    return not gate or (v.get("severity") in SEVERITIES and isinstance(v.get("fix"), dict) and v["fix"].get("state") in FIX_STATES)

def read_grype(path):
    """The report as a dict, or None if it is not one readable grype report."""
    try:
        with open(path) as f: return parse_grype(f.read())
    except OSError: return None

def parse_grype(text_):
    """The report in text_ (grype -o json) as a dict, or None if it is not one readable grype report."""
    try: d = json.loads(text_)
    except ValueError: return None
    if not (isinstance(d, dict) and isinstance(d.get("matches"), list) and all(valid_match(m) for m in d["matches"])
            and isinstance(d.get("ignoredMatches", []), list) and all(valid_match(m, gate=False) for m in d.get("ignoredMatches", []))):
        return None
    return d

def gating(m):
    """Critical or High with a fix: it holds a release."""
    v = m["vulnerability"]
    return v["severity"] in ("Critical", "High") and v["fix"]["state"] == "fixed"

def tracked(m):
    """Critical or High, fixed or not: the nightly rescan keeps an issue open for it."""
    return m["vulnerability"]["severity"] in ("Critical", "High")

def gate_line(m):
    v, a = m["vulnerability"], m["artifact"]
    return f'{v["severity"]} {v["id"]} {a["name"]} {a.get("version", "")} fixed in {",".join(v["fix"].get("versions") or [])}'

def govulncheck_called(path):
    """The called (symbol-level) findings of one govulncheck -format json report, or None if it is not a
    whole govulncheck report."""
    dec, text_, i, seen, called = json.JSONDecoder(), open(path).read(), 0, False, set()
    while i < len(text_):
        while i < len(text_) and text_[i].isspace(): i += 1
        if i >= len(text_): break
        obj, i = dec.raw_decode(text_, i)
        if not isinstance(obj, dict): return None
        if "config" in obj:
            if not isinstance(obj["config"], dict): return None
            seen = seen or obj["config"].get("scanner_name") == "govulncheck"
        if "finding" in obj:
            f = obj["finding"]; t = f.get("trace") if isinstance(f, dict) else None
            if not (isinstance(f, dict) and text(f.get("osv")) and isinstance(t, list) and t and
                    all(isinstance(x, dict) and text(x.get("module")) and
                        ("function" not in x or isinstance(x["function"], str)) for x in t)): return None
            if text(t[0].get("function")): called.add(f["osv"])
    return called if seen else None

def unaccepted(called, live):
    """The called findings no unexpired acceptance covers."""
    return set(called) - {e["id"] for e in live}

def sbom_has_type(sbom, pkg_type):
    """Whether a syft SBOM (a parsed dict) lists a package of pkg_type."""
    return isinstance(sbom, dict) and any(isinstance(x, dict) and x.get("type") == pkg_type for x in sbom.get("artifacts") or [])

def main(argv):
    if len(argv) == 2 and argv[0] == "grype-gate":
        d = read_grype(argv[1])
        if d is None: print(f"no readable grype result in {argv[1]}"); return 2
        lines = sorted({gate_line(m) for m in d["matches"] if gating(m)})
        for l in lines: print(l)
        return 1 if lines else 0
    if len(argv) == 3 and argv[0] == "sbom-has-type":
        try:
            with open(argv[1]) as f: return 0 if sbom_has_type(json.load(f), argv[2]) else 1
        except (OSError, ValueError): return 1
    print(__doc__, file=sys.stderr); return 2

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
