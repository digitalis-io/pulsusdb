#!/usr/bin/env python3
"""ci/security/release-report.py IN OUT --ecosystem rust|go --tag T --repo R --image IMG [--index-digest D] [--now TS]

The per-release security report (design §2 #20, #21). IN holds the downloaded artifacts of the full
scan (security-source, security-image-<arch>, security-binary-<arch>, digests-<arch>, reproducible)
and codeql-alerts.json. OUT receives security-report.md, security-report.json, the OpenVEX document and
assets/ (every file to attach to the Release). A missing or unreadable input is a "not scanned" row,
never a stop: the report is always written. Exit 0 when written, 1 if any input was missing.
"""
import argparse, csv, datetime, glob, hashlib, json, os, shutil, sys, tarfile
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import accepted  # the accepted file's own reader (load, JUSTIFICATIONS)
import findings  # which findings count: the same rules as the scan scripts
import release_targets  # the architectures, from .github/release-targets.json

ARCHS = release_targets.archs()
# the result names, from their one contract (ci/security/assets.json), shared with the scans and publication
NAMES = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "assets.json")))["ecosystems"]
def named(eco, kind, arch=""): return NAMES[eco][kind].replace("{arch}", arch)
SEV = findings.SEVERITIES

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

def rust_advisories(IN, live, missing):  # error-level cargo-deny diagnostics; None unless the run ended with its summary
    adv = read_json(f"{IN}/security-source/cargo-deny-advisories.json", lines=True)
    if adv is None or not any(x.get("type") == "summary" for x in adv): return None
    return sorted({(x["fields"].get("advisory") or {}).get("id", x["fields"].get("code", "?"))
                   for x in adv if x.get("type") == "diagnostic" and x["fields"].get("severity") == "error"})

def rust_policy(IN):
    pol = read_json(f"{IN}/security-source/cargo-deny-policy.json", lines=True)
    if pol is None or not any(x.get("type") == "summary" for x in pol): return None
    return next((x["fields"] for x in pol if x.get("type") == "summary"), None)

def rust_licences(IN, missing):
    lic = read_json(f"{IN}/security-source/{named('rust', 'licence_inventory')}")
    return None if not isinstance(lic, dict) else sorted(((l.get("id", "?"), l.get("count", 0)) for l in lic.get("overview", [])), key=lambda x: -x[1])

def go_advisories(IN, live, missing):  # called govulncheck findings not accepted, over the architectures read
    found, read = set(), 0
    for a in ARCHS:
        try: called = findings.govulncheck_called(f"{IN}/security-source/govulncheck-linux-{a}.json")
        except (OSError, ValueError, TypeError, AttributeError): called = None
        if called is None: missing.append(f"govulncheck linux/{a} (the findings shown are the other architecture's)"); continue
        found |= findings.unaccepted(called, live); read += 1
    return sorted(found) if read else None

def go_licences(IN, missing):  # go-licenses report rows (module, url, licence), each module once, over the CSVs read
    mods = {}
    for a in ARCHS:
        try:
            with open(f"{IN}/security-source/{named('go', 'licence_inventory', a)}", newline="") as f:
                for row in csv.reader(f):
                    if len(row) >= 3: mods[row[0]] = row[2]
        except OSError: missing.append(f"licence inventory linux/{a}")
    counts = {}
    for l in mods.values(): counts[l] = counts.get(l, 0) + 1
    return sorted(counts.items(), key=lambda x: (-x[1], x[0])) if mods else None

# Each ecosystem is data: what the source scan leaves, how its findings and licences are read, and what the
# report calls them. A repository picks one with --ecosystem; nothing else in the report differs.
ECOSYSTEMS = {
    "rust": {"package_type": "rust-crate", "codeql": "/language:rust,/language:actions",
             "required": (named("rust", "licence_texts"), named("rust", "licence_inventory")),
             "advisories": ("Rust advisories (cargo-deny)", "cargo-deny advisories", rust_advisories),
             "policy": ("Bans, licences, sources", "cargo-deny bans, licences, sources", rust_policy),
             "licences": rust_licences, "texts": (("texts", named("rust", "licence_texts")),), "scan_jobs": ("security", "build", "packages")},
    "go": {"package_type": "go-module", "codeql": "/language:go,/language:actions",
           "required": tuple(named("go", "licence_inventory", a) for a in ARCHS),
           "advisories": ("Go vulnerabilities (govulncheck, called, not accepted)", "govulncheck", go_advisories),
           "policy": None, "licences": go_licences, "texts": tuple((f"{a} texts", named("go", "licence_texts", a) + ".tar.gz") for a in ARCHS),
           "text_dirs": tuple(named("go", "licence_texts", a) for a in ARCHS), "scan_jobs": ("security", "image", "build")},
}

def readable(path, name):  # a scan file read the way its tool writes it: JSON, JSON lines, or a JSON stream
    try:
        if name.startswith("govulncheck-"): return findings.govulncheck_called(path)
    except (OSError, ValueError, TypeError, AttributeError): return None
    return read_json(path, lines=name.startswith("cargo-deny-"))

def grype_row(name, path):
    d = findings.read_grype(path)
    if d is None: return {"target": name, "scanned": False}, []  # unreadable by the scan's own rule: not scanned, never "none"
    counts = {s: 0 for s in SEV}; by = {}
    for m in d["matches"]:
        counts[m["vulnerability"]["severity"]] += 1
        if findings.gating(m): by.setdefault(m["vulnerability"]["id"], set()).add(m["artifact"]["name"])
    ignored = [(m["vulnerability"]["id"], m["artifact"]["name"]) for m in d.get("ignoredMatches", [])]
    return {"target": name, "scanned": True, "counts": counts, "gating": [f"{k} ({', '.join(sorted(v))})" for k, v in sorted(by.items())],
            "accepted": sorted({i for i, _ in ignored if i})}, ignored

def guarded(fn, fallback, missing, label):  # one section failing in an unforeseen way is named; the rest goes on
    try: return fn()
    except Exception as e:
        missing.append(f"{label} could not be read ({type(e).__name__})"); return fallback

def field_main(argv):
    """release-report.py --field ECOSYSTEM NAME [LANGUAGE] : one value of an ecosystem's row, for a workflow
    that must act on the same decision (the SBOM package type, the CodeQL languages, a language's CodeQL
    category)."""
    eco, name = ECOSYSTEMS[argv[0]], argv[1]
    if name == "codeql-languages": print(json.dumps([c.split(":", 1)[1] for c in eco["codeql"].split(",")]))
    elif name == "codeql-category":  # the category an analysis of language argv[2] uploads under: the one this report expects
        cats = [c for c in eco["codeql"].split(",") if c.split(":", 1)[1] == argv[2]]
        if not cats: print(f"no CodeQL category for {argv[2]} in {argv[0]}", file=sys.stderr); return 1
        print(cats[0])
    else: print(eco[name])
    return 0

def main():
    if sys.argv[1:2] == ["--field"]: return field_main(sys.argv[2:])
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
    ap.add_argument("--ecosystem", required=True, choices=sorted(ECOSYSTEMS))
    ap.add_argument("--held", action="append", default=[], metavar="JOB=RESULT",
                    help="a release job whose result is named unless it is success (the gates that hold a release)")
    ap.add_argument("--now", default=datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
    o = ap.parse_args(); IN, OUT = o.in_, o.out; eco = ECOSYSTEMS[o.ecosystem]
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
        t = eco["package_type"]
        if name != "source" and isinstance(sy, dict) and not findings.sbom_has_type(sy, t):
            missing.append(f"{name}: no {t} packages in its SBOM, so the product's own dependencies were not scanned")
    for f in eco["required"]:
        if size(f"{IN}/security-source/{f}") == 0:
            missing.append(f"licence file {f}")
    for d_ in eco.get("text_dirs", ()):
        try: ok_ = os.path.isdir(f"{IN}/security-source/{d_}") and bool(os.listdir(f"{IN}/security-source/{d_}"))
        except OSError: ok_ = False
        if not ok_: missing.append(f"licence texts {d_}")
    held = dict(h.partition("=")[::2] for h in o.held)
    for job, result in held.items():
        if result != "success": missing.append(f"release held: {job} {result or 'unknown'}")
    # the scans and what they read (the images, the archives) are this attempt's only if every job making
    # them succeeded: otherwise an artifact found by name may be an earlier attempt's, so no scan result,
    # clean or not, is confirmed as this run's
    scan_ok = all(held.get(j, "success") == "success" for j in eco["scan_jobs"])
    # the accepted file (for the advisories and the VEX), advisories, secrets, licences, CodeQL, reproducibility
    try: errors, live = accepted.load(o.accepted, datetime.date.fromisoformat(o.now[:10]))
    except (OSError, ValueError, TypeError) as e: errors, live = [str(e)], []
    if errors: missing.append("accepted file: " + "; ".join(errors)); live = []
    advisories = guarded(lambda: eco["advisories"][2](IN, live, missing), None, missing, eco["advisories"][1])
    policy = guarded(lambda: eco["policy"][2](IN), None, missing, eco["policy"][1]) if eco["policy"] else None
    leaks = read_json(f"{IN}/security-source/gitleaks.json")
    licences = guarded(lambda: eco["licences"](IN, missing), None, missing, "licence inventory")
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
    for c in eco["codeql"].split(","):
        if c not in done: missing.append(f"CodeQL analysis {c} at this tag")
    rep = read_json(f"{IN}/reproducible/reproducible.json")
    checks = [(eco["advisories"][1], advisories)] + ([(eco["policy"][1], policy)] if eco["policy"] else []) + [
              ("secrets (gitleaks)", leaks), ("licence inventory", licences), ("CodeQL state at the tag", codeql),
              ("reproducibility check", rep)]
    for label, val in checks:
        if val is None: missing.append(label)
    # VEX: every unexpired accepted entry that grype matched in this release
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
        if not scan_ok:  # a match that may be an earlier attempt's is not stated for this release's products
            missing.append("VEX: no statements, as a job making the scans or their inputs did not succeed"); return statements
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
    wanted = [("security-source", f) for f in ("grype-source.json", "gitleaks.json") + eco["required"]]
    for name, _ in targets:
        d = "security-source" if name == "source" else f"security-{name.split('-')[0]}-{name.rsplit('-', 1)[1]}"
        wanted += [(d, f"grype-{name}.json")] + [(d, f"sbom-{name}.{fmt}.json") for fmt in ("spdx", "cdx", "syft")]
    try: extra = [(os.path.basename(os.path.dirname(f)), os.path.basename(f)) for f in glob.glob(f"{IN}/security-*/*")
                  if not f.startswith(f"{IN}/security-report/")]  # a report bundle is not a scan result
    except OSError: extra = []
    for d, f in sorted(set(wanted) | set(extra)):
        src = os.path.join(IN, d, f)
        if os.path.isdir(src):  # a directory (the Go licence texts) is attached as one .tar.gz
            try:
                with tarfile.open(os.path.join(OUT, "assets", f + ".tar.gz"), "w:gz") as tf: tf.add(src, arcname=f)
                staged.append(f + ".tar.gz")
            except (OSError, tarfile.TarError) as e: missing.append(f"asset {f}.tar.gz not made: {e}")
            continue
        try:
            if os.path.getsize(src) == 0: continue  # an empty file is not published (named above where required)
        except FileNotFoundError: continue  # its absence is already named above
        except OSError: pass  # unknown size: try the copy and let it succeed or be named
        if f.endswith(".json") and readable(src, f) is None:
            # damaged here: not staged, so publication takes the scan artifact's own copy
            missing.append(f"asset {f} not staged (unreadable or not valid JSON)"); uploads.append(src); continue
        dst = os.path.join(OUT, "assets", f)
        try: shutil.copy(src, dst + ".part"); os.replace(dst + ".part", dst); staged.append(f)
        except OSError as e: missing.append(f"asset {f} not staged ({e.strerror}): attached from {src}"); uploads.append(src)
    report = {"tag": o.tag, "generated": o.now, "not_scanned": missing, "vulnerabilities": rows,
              "ecosystem": o.ecosystem, "advisories": advisories, "policy": policy, "secrets": None if leaks is None else len(leaks),
              "licences": licences, "licence_texts": [n for _, n in eco["texts"] if n in staged],
              "codeql_open_alerts": codeql, "codeql_incomplete": os.path.exists(f"{IN}/codeql-alerts.incomplete"), "reproducible": rep, "vex": vex_name,
              "scan_confirmed": scan_ok}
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
    nc = "" if r.get("scan_confirmed", True) else " (not confirmed: a job making the scans or their inputs did not succeed, so this may be an earlier attempt's)"
    def ids(xs, n=SHORT_IDS, empty="none"):
        if not short or len(xs) <= n: return ", ".join(xs) or empty
        return ", ".join(xs[:n]) + f", … {len(xs) - n} more"
    L = ["<!-- security-report:begin -->", "## Security report", ""]
    if r["not_scanned"]: L += ["**Not scanned:** " + "; ".join(cut(r["not_scanned"], "items")), ""]
    L += ["| Target | Critical | High | Medium | Low | Gating (fixable Critical/High) | Accepted |", "|---|---|---|---|---|---|---|"]
    for t in r["vulnerabilities"]:
        if not t["scanned"]: L.append(f"| {t['target']} | not scanned | | | | | |"); continue
        c = t["counts"]
        L.append(f"| {t['target']} | {c['Critical']} | {c['High']} | {c['Medium']} | {c['Low']} | {ids(t['gating'])}{nc} | {ids(t['accepted'])} |")
    eco = ECOSYSTEMS[r["ecosystem"]]; adv = r["advisories"]
    L += ["", f"{eco['advisories'][0]}: {'not scanned' if adv is None else ids(adv, SHORT, 'none open') + nc}." +
          (f" {eco['policy'][0]}: {policy_text(r['policy'])}{nc if r['policy'] is not None else ''}." if eco["policy"] else ""),
          f"Secrets in the full history (gitleaks): {'not scanned' if r['secrets'] is None else str(r['secrets']) + nc}."]
    cq = r["codeql_open_alerts"]
    if cq is None: L.append("CodeQL state at this tag: not available.")
    else:
        by = {}
        for a in cq: by.setdefault(a["severity"], []).append(a)
        L.append(f"CodeQL open alerts at this tag{nc}{' (incomplete: a later page could not be read)' if r.get('codeql_incomplete') else ''}: "
                 + (", ".join(f"{k} {len(v)}" for k, v in sorted(by.items())) or "none") + ".")
        L += cut([f"- {a['severity']}: [{a['rule']}]({a['url']})" for a in cq], "alerts")
    rep = r["reproducible"]
    L.append("Reproducible build (amd64 binary rebuilt and compared): " +
             ("not checked." if not isinstance(rep, dict) else f"not checked ({rep['error']})." if rep.get("error")
              else ("identical" if rep.get("equal") else f"differs ({str(rep.get('built'))[:12]} vs {str(rep.get('rebuilt'))[:12]})") + nc + "."))
    lic = r["licences"]
    # the inventory and the texts are reported each on its own: either can survive the other's loss
    texts = [asset(lab, n) for lab, n in ECOSYSTEMS[r["ecosystem"]]["texts"] if n in r["licence_texts"]]
    L.append("Licences: " + ("not available" if lic is None else ids([f"{k} {n}" for k, n in lic], SHORT, "") + nc) +
             (f" ({', '.join(texts)})." if texts else " (licence texts not available)."))
    L += ["", f"Assets: {asset('report', 'security-report.md')}, {asset('JSON', 'security-report.json')}, {asset('VEX', r['vex'])}, "
          f"SBOMs (`sbom-*.spdx.json`, `sbom-*.cdx.json`, `sbom-*.syft.json`), scan results (`grype-*.json`), "
          f"checksums {asset('`SECURITY-SHA256SUMS`', 'SECURITY-SHA256SUMS')}." +
          ("" if short else " The release notes link each one attached and name any that is not."), "<!-- security-report:end -->", ""]
    text = "\n".join(L)
    if short and len(text.encode()) > SECTION_LIMIT:  # the counts alone, and where the rest is
        L = ["<!-- security-report:begin -->", "## Security report", "",
             f"Too large for the release notes: {len(r['not_scanned'])} items not scanned; " +
             "; ".join(f"{t['target']}: " + (f"{t['counts']['Critical']} Critical, {t['counts']['High']} High, {len(t['gating'])} gating{nc}" if t["scanned"] else "not scanned")
                       for t in r["vulnerabilities"]) +
             f". The [full report]({url}security-report.md) has everything.", "<!-- security-report:end -->", ""]
        text = "\n".join(L)
    return text

if __name__ == "__main__":
    sys.exit(main())
