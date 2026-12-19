#!/usr/bin/env python3
"""ci/security/release-report.py IN OUT --tag T --repo R --image IMG [--index-digest D] [--now TS]

The per-release security report (design §2 #20, #21). IN holds the downloaded artifacts of the full
scan (security-source, security-image-<arch>, security-binary-<arch>, digests-<arch>, reproducible)
and codeql-alerts.json. OUT receives security-report.md, security-report.json, the OpenVEX document and
assets/ (every file to attach to the Release). A missing or unreadable input is a "not scanned" row,
never a stop: the report is always written. Exit 0 when written, 1 if any input was missing.
"""
import argparse, datetime, glob, hashlib, json, os, shutil, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import accepted  # the accepted file's own reader (load, JUSTIFICATIONS)

ARCHS = ("amd64", "arm64")
SEV = ("Critical", "High", "Medium", "Low", "Negligible", "Unknown")

def read_json(path, lines=False):
    try:
        text = open(path).read()
        return [json.loads(l) for l in text.splitlines() if l.strip()] if lines else json.loads(text)
    except (OSError, ValueError):
        return None

def write(path, text):  # written and closed, or False
    try:
        with open(path, "w") as f: f.write(text)
        return True
    except OSError: return False

def size(path):  # 0 for a file that is absent, empty or cannot be examined
    try: return os.path.getsize(path) if os.path.isfile(path) else 0
    except OSError: return 0

SEVERITIES = ("Negligible", "Low", "Medium", "High", "Critical", "Unknown")
FIX_STATES = ("fixed", "not-fixed", "wont-fix", "unknown", "")

def text(v): return isinstance(v, str) and v.strip() != ""

def valid_match(m, gate=True):  # part 3's rule for a readable grype match (sbom-scan.sh, `valid`)
    v, a = (m.get("vulnerability"), m.get("artifact")) if isinstance(m, dict) else (None, None)
    if not (isinstance(v, dict) and isinstance(a, dict) and text(v.get("id")) and text(a.get("name"))): return False
    return not gate or (v.get("severity") in SEVERITIES and isinstance(v.get("fix"), dict) and v["fix"].get("state") in FIX_STATES)

def grype_row(name, path):
    d = read_json(path)
    if not (isinstance(d, dict) and isinstance(d.get("matches"), list) and all(valid_match(m) for m in d["matches"])
            and isinstance(d.get("ignoredMatches", []), list) and all(valid_match(m, gate=False) for m in d.get("ignoredMatches", []))):
        return {"target": name, "scanned": False}, []  # unreadable by part 3's rule: not scanned, never "none"
    counts = {s: 0 for s in SEV}; gating = []
    for m in d["matches"]:
        v = m.get("vulnerability", {}); sev = v.get("severity", "Unknown")
        counts[sev if sev in counts else "Unknown"] += 1
        if sev in ("Critical", "High") and v.get("fix", {}).get("state") == "fixed":
            gating.append((v.get("id"), m.get("artifact", {}).get("name")))
    ignored = [(m.get("vulnerability", {}).get("id"), m.get("artifact", {}).get("name")) for m in d.get("ignoredMatches", [])]
    by = {}
    for vid, pkg in gating: by.setdefault(vid, set()).add(pkg)
    return {"target": name, "scanned": True, "counts": counts, "gating": [f"{k} ({', '.join(sorted(v))})" for k, v in sorted(by.items())],
            "accepted": sorted({i for i, _ in ignored if i})}, ignored

def guarded(fn, fallback, missing, label):  # one section failing in an unforeseen way is named; the rest goes on
    try: return fn()
    except Exception as e:
        missing.append(f"{label} could not be read ({type(e).__name__})"); return fallback

def main():
    try: return report_main()
    except Exception as e:  # never leave a release without at least a named failure in the log and the notes
        msg = f"the security report could not be completed: {type(e).__name__}: {e}"
        print(f"::error::{msg}")
        try: open(os.path.join(sys.argv[2], "notes-section.md"), "w").write(
                 f"<!-- security-report:begin -->\n## Security report\n\n**{msg}.** See the release run's log.\n<!-- security-report:end -->\n")
        except (OSError, IndexError): pass
        return 1

def report_main():
    ap = argparse.ArgumentParser()
    for a in ("in_", "out"): ap.add_argument(a)
    ap.add_argument("--tag", required=True); ap.add_argument("--repo", required=True); ap.add_argument("--image", required=True)
    ap.add_argument("--index-digest", default=""); ap.add_argument("--accepted", default="security/accepted.toml")
    ap.add_argument("--codeql-categories", default="/language:rust,/language:actions")
    ap.add_argument("--require-type", default="", help="package type every image and binary SBOM must list (rust-crate, go-module)")
    ap.add_argument("--now", default=datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
    o = ap.parse_args(); IN, OUT = o.in_, o.out
    missing = []
    try: os.makedirs(os.path.join(OUT, "assets"), exist_ok=True)
    except OSError as e: missing.append(f"output directory {OUT}/assets not made: {e.strerror}")
    version = o.tag[1:] if o.tag.startswith("v") else o.tag
    # vulnerabilities, per target
    targets = [("source", f"{IN}/security-source/grype-source.json")]
    for a in ARCHS:
        targets += [(f"image-linux-{a}", f"{IN}/security-image-{a}/grype-image-linux-{a}.json"),
                    (f"binary-linux-{a}", f"{IN}/security-binary-{a}/grype-binary-linux-{a}.json")]
    rows, matched = [], {}
    for name, path in targets:
        row, ignored = guarded(lambda: grype_row(name, path), ({"target": name, "scanned": False}, []), missing, f"vulnerability scan {name}")
        rows.append(row)
        if not row["scanned"]: missing.append(f"vulnerability scan: {name}")
        for vid, pkg in ignored: matched.setdefault((vid, pkg), set()).add(name)
    # the files every scanned target must have published, and both platform digests
    for name, _ in targets:
        d = "security-source" if name == "source" else f"security-{name.split('-')[0]}-{name.rsplit('-', 1)[1]}"
        for fmt in ("spdx", "cdx", "syft"):
            if not isinstance(read_json(f"{IN}/{d}/sbom-{name}.{fmt}.json"), dict): missing.append(f"SBOM sbom-{name}.{fmt}.json")
        sy = read_json(f"{IN}/{d}/sbom-{name}.syft.json")
        if o.require_type and name != "source" and isinstance(sy, dict) and not any(
                isinstance(x, dict) and x.get("type") == o.require_type for x in sy.get("artifacts", [])):
            missing.append(f"{name}: no {o.require_type} packages in its SBOM, so the product's own dependencies were not scanned")
    for f in ("THIRD-PARTY-LICENSES.md", "licences.json"):
        if size(f"{IN}/security-source/{f}") == 0:
            missing.append(f"licence file {f}")
    # Rust advisories, secrets, licences, CodeQL, reproducibility
    adv = read_json(f"{IN}/security-source/cargo-deny-advisories.json", lines=True)
    pol = read_json(f"{IN}/security-source/cargo-deny-policy.json", lines=True)
    if adv is not None and not any(x.get("type") == "summary" for x in adv): adv = None  # cargo-deny always ends with one
    if pol is not None and not any(x.get("type") == "summary" for x in pol): pol = None
    advisories = None if adv is None else guarded(lambda: sorted({(x["fields"].get("advisory") or {}).get("id", x["fields"].get("code", "?"))
                                                  for x in adv if x.get("type") == "diagnostic" and x["fields"].get("severity") == "error"}), None, missing, "cargo-deny advisories")
    policy = None if pol is None else guarded(lambda: next((x["fields"] for x in pol if x.get("type") == "summary"), None), None, missing, "cargo-deny policy")
    leaks = read_json(f"{IN}/security-source/gitleaks.json")
    lic = read_json(f"{IN}/security-source/licences.json")
    licences = None if not isinstance(lic, dict) else guarded(lambda: sorted(((l.get("id", "?"), l.get("count", 0)) for l in lic.get("overview", [])), key=lambda x: -x[1]), None, missing, "licence inventory")
    def codeql_state():  # open alerts at the tag, and the categories whose latest analysis finished cleanly
        cq = read_json(f"{IN}/codeql-alerts.json")
        if isinstance(cq, list) and all(isinstance(p, list) for p in cq): cq = [a for page in cq for a in page]
        alerts = None if not isinstance(cq, list) else [
            {"severity": (a.get("rule") or {}).get("security_severity_level") or (a.get("rule") or {}).get("severity") or "none",
             "rule": (a.get("rule") or {}).get("id"),
             "url": a.get("html_url")} for a in cq if isinstance(a, dict)]
        an = read_json(f"{IN}/codeql-analyses.json")
        if isinstance(an, list) and all(isinstance(p, list) for p in an): an = [a for page in an for a in page]
        latest = {}  # the latest analysis of each category decides; it counts only if it finished without an error
        for a in (an if isinstance(an, list) else []):
            if isinstance(a, dict) and str(a.get("created_at", "")) >= str(latest.get(a.get("category"), {}).get("created_at", "")):
                latest[a.get("category")] = a
        return alerts, {c for c, a in latest.items() if not a.get("error")}
    codeql, done = guarded(codeql_state, (None, set()), missing, "CodeQL state")
    for kind in ("alerts", "analyses"):
        if os.path.exists(f"{IN}/codeql-{kind}.incomplete"): missing.append(f"CodeQL {kind} incomplete: a later page could not be read")
    for c in o.codeql_categories.split(","):
        if c not in done: missing.append(f"CodeQL analysis {c} at this tag")
    rep = read_json(f"{IN}/reproducible/reproducible.json")
    for label, val in (("cargo-deny advisories", advisories), ("cargo-deny bans, licences, sources", policy),
                       ("secrets (gitleaks)", leaks), ("licence inventory", licences), ("CodeQL state at the tag", codeql),
                       ("reproducibility check", rep)):
        if val is None: missing.append(label)
    # VEX: every unexpired accepted entry that grype matched in this release
    try: errors, live = accepted.load(o.accepted, datetime.date.fromisoformat(o.now[:10]))
    except (OSError, ValueError, TypeError) as e: errors, live = [str(e)], []
    if errors: missing.append("accepted file: " + "; ".join(errors)); live = []
    digests = {}
    for a in ARCHS:
        try: digests[a] = sorted(os.listdir(f"{IN}/digests-{a}"))[0] if os.path.isdir(f"{IN}/digests-{a}") else ""
        except (OSError, IndexError): digests[a] = ""
    for a in ARCHS:
        if not digests[a]: missing.append(f"image digest linux/{a}")
    if not o.index_digest: missing.append("image index digest")
    def oci(d): return f"pkg:oci/{o.image.rsplit('/', 1)[-1]}@sha256:{d}?repository_url={o.image}"
    def vex_statements():
        statements = []
        for e in live:
            where = matched.get((e["id"], e["package"]))
            if not where: continue
            in_image = any(f"image-linux-{a}" in where for a in ARCHS)
            prods = [{"@id": oci(o.index_digest.removeprefix("sha256:"))}] if o.index_digest and in_image else []
            prods += [{"@id": oci(digests[a])} for a in ARCHS if digests[a] and f"image-linux-{a}" in where]
            prods += [{"@id": f"pkg:github/{o.repo}@{o.tag}"}] if where - {f"image-linux-{a}" for a in ARCHS} else []
            if not prods: missing.append(f"VEX: no product identity for {e['id']} ({e['package']})"); continue
            st = {"vulnerability": {"name": e["id"]}, "products": prods, "status": e.get("status", "affected"),
                  "timestamp": f"{e['recorded'].isoformat()}T00:00:00Z"}
            if st["status"] == "not_affected": st.update(justification=e["justification"], impact_statement=e["reason"])
            else: st["action_statement"] = e["reason"]
            statements.append(st)
        return statements
    statements = guarded(vex_statements, [], missing, "VEX statements")
    vex_name = f"{o.repo.split('/')[-1]}-{version}.openvex.json"
    vex = {"@context": "https://openvex.dev/ns/v0.2.0", "@id": f"https://github.com/{o.repo}/releases/download/{o.tag}/{vex_name}",
           "author": "digitalis.io Limited", "timestamp": o.now, "version": 1, "statements": statements}
    staged, uploads = [], []  # uploads: the path to attach for each asset (staged copy, or the original)
    if write(os.path.join(OUT, "assets", vex_name), json.dumps(vex, indent=2)): staged.append(vex_name)
    else: missing.append(f"{vex_name} not written")
    # assets: every SBOM, scan result and licence file there is; one failed copy is named, the rest go on
    # the files the release must carry, by name, then anything else the scans left; each copy on its own
    wanted = [("security-source", f) for f in ("grype-source.json", "licences.json", "THIRD-PARTY-LICENSES.md",
              "cargo-deny-advisories.json", "cargo-deny-policy.json", "gitleaks.json")]
    for name, _ in targets:
        d = "security-source" if name == "source" else f"security-{name.split('-')[0]}-{name.rsplit('-', 1)[1]}"
        wanted += [(d, f"grype-{name}.json")] + [(d, f"sbom-{name}.{fmt}.json") for fmt in ("spdx", "cdx", "syft")]
    try: extra = [(os.path.basename(os.path.dirname(f)), os.path.basename(f)) for f in glob.glob(f"{IN}/security-*/*")
                  if not f.startswith(f"{IN}/security-report/")]  # a report bundle is not a scan result
    except OSError: extra = []
    for d, f in sorted(set(wanted) | set(extra)):
        src = os.path.join(IN, d, f)
        try:
            if os.path.getsize(src) == 0: continue  # an empty file is not published (named above where required)
        except FileNotFoundError: continue  # its absence is already named above
        except OSError: pass  # unknown size: try the copy and let it succeed or be named
        if f.endswith(".json") and read_json(src, lines=f.startswith("cargo-deny-")) is None:
            # damaged here: not staged, so publication takes the scan artifact's own copy
            missing.append(f"asset {f} not staged (unreadable or not valid JSON)"); uploads.append(src); continue
        dst = os.path.join(OUT, "assets", f)
        try: shutil.copy(src, dst + ".part"); os.replace(dst + ".part", dst); staged.append(f)
        except OSError as e: missing.append(f"asset {f} not staged ({e.strerror}): attached from {src}"); uploads.append(src)
    report = {"tag": o.tag, "generated": o.now, "not_scanned": missing, "vulnerabilities": rows,
              "rust_advisories": advisories, "rust_policy": policy, "secrets": None if leaks is None else len(leaks),
              "licences": licences, "licence_texts": "THIRD-PARTY-LICENSES.md" in staged,
              "codeql_open_alerts": codeql, "codeql_incomplete": os.path.exists(f"{IN}/codeql-alerts.incomplete"), "reproducible": rep, "vex": vex_name}
    sums, late = [], []
    for f in sorted(staged):
        try: sums.append(f"{hashlib.sha256(open(os.path.join(OUT, 'assets', f), 'rb').read()).hexdigest()}  {f}\n")
        except OSError as e: late.append(f"{f} not hashed: {e.strerror}")
    missing += late
    md = render(report, o)
    # the two reports and the notes section first, then the checksum list, which covers them too (publication
    # checks each copy, and the section it puts in the notes, against it); one that cannot be written or
    # hashed is named in the log and the exit status
    for name, text in (("security-report.json", json.dumps(report, indent=2)), ("security-report.md", md)):
        if not write(os.path.join(OUT, "assets", name), text): missing.append(f"{name} not written"); continue
        staged.append(name)
        try: sums.append(f"{hashlib.sha256(open(os.path.join(OUT, 'assets', name), 'rb').read()).hexdigest()}  {name}\n")
        except OSError as e: missing.append(f"{name} not hashed: {e.strerror}")
    if write(os.path.join(OUT, "notes-section.md"), render(report, o, short=True)):
        try: sums.append(f"{hashlib.sha256(open(os.path.join(OUT, 'notes-section.md'), 'rb').read()).hexdigest()}  notes-section.md\n")
        except OSError as e: missing.append(f"notes-section.md not hashed: {e.strerror}")
    else: missing.append("notes-section.md not written")
    sums.sort(key=lambda l: l.split("  ", 1)[1])
    if write(os.path.join(OUT, "assets", "SECURITY-SHA256SUMS"), "".join(sums)): staged.append("SECURITY-SHA256SUMS")
    else: missing.append("SECURITY-SHA256SUMS not written")
    uploads += [os.path.join(OUT, "assets", f) for f in sorted(set(staged))]
    if not write(os.path.join(OUT, "upload-list"), "".join(f"{u}\n" for u in uploads)): missing.append("upload-list not written")
    for m in missing: print(f"::error::release report: {m}")
    print(render(report, o))  # the run log always carries the report, whatever could not be written
    return 1 if missing else 0

def policy_text(pol):
    if pol is None: return "not scanned"
    return ", ".join(f"{k} {v.get('errors', 0)} errors" for k, v in pol.items() if isinstance(v, dict))

SHORT = 50             # items of a list shown in the release notes and the run summary; the full report has them all
SHORT_IDS = 10         # finding ids per table cell in that form
SECTION_LIMIT = 60000  # bytes of that form; over it, only the counts and the link to the full report

def render(r, o, short=False):
    """The report in Markdown. short: the release-notes and run-summary form, every list cut at SHORT with
    the rest counted and a link to the full report, so it stays well inside GitHub's size limits."""
    url = f"https://github.com/{o.repo}/releases/download/{o.tag}/"
    def asset(label, name):  # the notes link each file; the full report, attached before the others are known
        return f"[{label}]({url}{name})" if short else f"`{name}`"  # to be there, names them
    def cut(items, what):
        if not short or len(items) <= SHORT: return items
        return items[:SHORT] + [f"… {len(items) - SHORT} more {what} in the [full report]({url}security-report.md)"]
    def ids(xs, n=SHORT_IDS, empty="none"):
        if not short or len(xs) <= n: return ", ".join(xs) or empty
        return ", ".join(xs[:n]) + f", … {len(xs) - n} more"
    L = ["<!-- security-report:begin -->", "## Security report", ""]
    if r["not_scanned"]: L += ["**Not scanned:** " + "; ".join(cut(r["not_scanned"], "items")), ""]
    L += ["| Target | Critical | High | Medium | Low | Gating (fixable Critical/High) | Accepted |", "|---|---|---|---|---|---|---|"]
    for t in r["vulnerabilities"]:
        if not t["scanned"]: L.append(f"| {t['target']} | not scanned | | | | | |"); continue
        c = t["counts"]
        L.append(f"| {t['target']} | {c['Critical']} | {c['High']} | {c['Medium']} | {c['Low']} | {ids(t['gating'])} | {ids(t['accepted'])} |")
    adv = r["rust_advisories"]; pol = r["rust_policy"]
    L += ["", f"Rust advisories (cargo-deny): {'not scanned' if adv is None else ids(adv, SHORT, 'none open')}. "
          f"Bans, licences, sources: {policy_text(pol)}.",
          f"Secrets in the full history (gitleaks): {'not scanned' if r['secrets'] is None else r['secrets']}."]
    cq = r["codeql_open_alerts"]
    if cq is None: L.append("CodeQL state at this tag: not available.")
    else:
        by = {}
        for a in cq: by.setdefault(a["severity"], []).append(a)
        L.append(f"CodeQL open alerts at this tag{' (incomplete: a later page could not be read)' if r.get('codeql_incomplete') else ''}: "
                 + (", ".join(f"{k} {len(v)}" for k, v in sorted(by.items())) or "none") + ".")
        L += cut([f"- {a['severity']}: [{a['rule']}]({a['url']})" for a in cq], "alerts")
    rep = r["reproducible"]
    L.append("Reproducible build (amd64 binary rebuilt and compared): " +
             ("not checked." if not isinstance(rep, dict) else f"not checked ({rep['error']})." if rep.get("error")
              else "identical." if rep.get("equal") else f"differs ({str(rep.get('built'))[:12]} vs {str(rep.get('rebuilt'))[:12]})."))
    lic = r["licences"]
    L.append("Licences: " + ("not available." if lic is None else ids([f"{k} {n}" for k, n in lic], SHORT, "") +
             (f" ({asset('texts', 'THIRD-PARTY-LICENSES.md')})." if r["licence_texts"] else " (licence texts not available).")))
    L += ["", f"Assets: {asset('report', 'security-report.md')}, {asset('JSON', 'security-report.json')}, {asset('VEX', r['vex'])}, "
          f"SBOMs (`sbom-*.spdx.json`, `sbom-*.cdx.json`, `sbom-*.syft.json`), scan results (`grype-*.json`), "
          f"checksums {asset('`SECURITY-SHA256SUMS`', 'SECURITY-SHA256SUMS')}." +
          ("" if short else " The release notes link each one attached and name any that is not."), "<!-- security-report:end -->", ""]
    text = "\n".join(L)
    if short and len(text.encode()) > SECTION_LIMIT:  # the counts alone, and where the rest is
        L = ["<!-- security-report:begin -->", "## Security report", "",
             f"Too large for the release notes: {len(r['not_scanned'])} items not scanned; " +
             "; ".join(f"{t['target']}: " + (f"{t['counts']['Critical']} Critical, {t['counts']['High']} High, {len(t['gating'])} gating" if t["scanned"] else "not scanned")
                       for t in r["vulnerabilities"]) +
             f". The [full report]({url}security-report.md) has everything.", "<!-- security-report:end -->", ""]
        text = "\n".join(L)
    return text

if __name__ == "__main__":
    sys.exit(main())
