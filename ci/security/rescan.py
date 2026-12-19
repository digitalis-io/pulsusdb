#!/usr/bin/env python3
"""ci/security/rescan.py --repo R [--supported-minors N] : the nightly rescan of supported releases
(design §2 #23). Supported = the newest non-prerelease patch of each of the newest N minor lines (D4).
Per release: download its `sbom-*.syft.json` assets, scan each with grype and today's accepted file,
then open, update or close that release's one issue (label security-rescan). Every call is checked;
a failure is recorded on that release and the next release is still processed. Exit 1 if anything
failed; findings alone are tracked in the issues.
"""
import argparse, json, os, re, subprocess, sys, tempfile, time
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import findings  # which findings count: here, every Critical and High (findings.tracked)
import release_targets  # the architectures, whose SBOMs every covered release carries
DEFAULT_MINORS = 2  # D4: the newest patch of each of the newest two minor lines, unless SUPPORTED_MINORS says otherwise
LABEL = "security-rescan"

TIMEOUT = 900    # seconds for any one call; a stalled download or scan fails that release only
END = time.monotonic() + 5400  # the whole rescan's budget, so the report is always written in the job's time

def left(): return END - time.monotonic()

def run(*cmd, stdin=None):
    if left() < 1: return 124, "", f"{cmd[0]} not started: the rescan's time budget was spent"
    limit = max(1, min(TIMEOUT, int(left())))
    try: p = subprocess.run(cmd, input=stdin, capture_output=True, text=True, timeout=limit)
    except OSError as e: return 127, "", f"{cmd[0]} could not start: {e}"
    except subprocess.TimeoutExpired: return 124, "", f"{cmd[0]} timed out after {limit} s"
    return p.returncode, p.stdout, p.stderr

N = r"(0|[1-9][0-9]*)"  # a SemVer number: no leading zero
RELEASE = re.compile(rf"v{N}\.{N}\.{N}(\+[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?")  # a stable release, build metadata allowed

def ver(tag):
    m = RELEASE.fullmatch(tag)
    return tuple(int(x) for x in m.groups()[:3]) if m else (-1,)

def supported(releases, n):
    vers = {}
    for r in releases:
        m = RELEASE.fullmatch(r.get("tag_name", ""))
        if not m or r.get("draft") or r.get("prerelease"): continue
        key = (int(m[1]), int(m[2])); vers[key] = max(vers.get(key, (-1, "")), (int(m[3]), r["tag_name"]))
    return [vers[k][1] for k in sorted(vers, reverse=True)[:n]]

ISSUE_LIMIT = 500      # issues read in one listing; a title not among them is looked up on its own
SEARCH_LIMIT = 100     # results of that lookup; as many without the exact title is inconclusive, not absent
BODY_LIMIT = 60000     # characters of an issue body (GitHub's limit is 65,536)

def issue_body(tag, problems, found, run_url):
    """The issue text, never over BODY_LIMIT: the counts, each problem whole (as many as fit in half the
    body), as many findings as fit after them, and how many of each were left out, with a link to the run
    whose artifact (rescan-results) holds them all."""
    found = sorted(set(found)); sev = {}
    for x in found: sev[x.split(" ", 1)[0]] = sev.get(x.split(" ", 1)[0], 0) + 1
    def fill(body, items, limit, what):  # whole lines while they fit, then the count of the rest
        shown = 0
        for x in items:
            rest = len(items) - shown - 1
            tail = f"\n- … {rest} more {what} left out; all of them: {run_url} (artifact rescan-results)" if rest else ""
            if len(body) + len(x) + 3 + len(tail) > limit: break
            body += f"\n- {x}"; shown += 1
        if shown < len(items): body += f"\n- … {len(items) - shown} more {what} left out; all of them: {run_url} (artifact rescan-results)"
        return body
    body = f"Nightly rescan of the SBOMs published with {tag}, with today's vulnerability data and accepted file.\n"
    body = fill(body + "\n**Not scanned:**", problems, BODY_LIMIT // 2, "problems") if problems else body + "\nAll published SBOMs were scanned."
    body += "\n\n" + (f"Critical and High findings: {', '.join(f'{k} {v}' for k, v in sorted(sev.items()))}. Full list: {run_url} "
                        f"(artifact rescan-results)." if found else "No Critical or High findings.")
    return fill(body, found, BODY_LIMIT, "findings")

def find_issue(repo, title, issues, complete):
    """(number, state) of the release's one issue, or (None, None). From the listing when it is complete or
    holds the title; otherwise a lookup of that title alone. LookupError when that cannot be told."""
    if issues is not None and (title in issues or complete): return issues.get(title, (None, None))
    rc, out, err = run("gh", "issue", "list", "--repo", repo, "--label", LABEL, "--state", "all", "--search",
                       f'"{title}" in:title', "--json", "number,title,state", "--limit", str(SEARCH_LIMIT))
    try:
        if rc != 0: raise ValueError(err.strip()[:200])
        found = json.loads(out); hits = sorted((i["number"], i["state"]) for i in found if i["title"] == title)
    except (ValueError, KeyError, TypeError) as e: raise LookupError(f"issue lookup failed ({e})")
    if not hits and len(found) >= SEARCH_LIMIT: raise LookupError(f"issue lookup inconclusive ({SEARCH_LIMIT} similar titles)")
    return hits[0] if hits else (None, None)

def scan(path, cfg):
    rc, out, err = run("grype", f"sbom:{path}", *(["-c", cfg] if cfg else []), "-q", "-o", "json")
    if rc != 0: raise RuntimeError(f"grype exited {rc}: {err.strip()[:200]}")
    d = findings.parse_grype(out)
    if d is None: raise ValueError("no readable grype result")
    found = []
    for m in d["matches"]:
        if findings.tracked(m):
            v, a = m["vulnerability"], m["artifact"]
            found.append(f'{v["severity"]} {v["id"]} {a["name"]} {a.get("version", "")}' + (" (fix available)" if findings.gating(m) else ""))
    return found

SUMMARY_LIMIT = 500_000  # bytes of the run summary (GitHub's limit is 1 MiB per step)

def finish(tags, summary, failed):
    """The report: printed in full, written to the run summary within SUMMARY_LIMIT, and each failure as an
    error; exit 1 on any. tags None: the releases could not be listed, so which are supported is unknown."""
    report = ["## Nightly rescan of supported releases", "",
              "Supported: unknown (the releases could not be listed)" if tags is None else f"Supported: {', '.join(tags) or 'none'}", "",
              "| Release | Result | Issue |", "|---|---|---|", *summary, ""] + [f"- failed: {f}" for f in failed]
    print("\n".join(report))
    short, size = [], 0
    for i, line in enumerate(report):
        size += len(line.encode()) + 1
        if size > SUMMARY_LIMIT:
            short.append(f"… {len(report) - i} more lines left out; the full report is in the run log and the rescan-results artifact."); break
        short.append(line)
    try:
        if os.environ.get("GITHUB_STEP_SUMMARY"): open(os.environ["GITHUB_STEP_SUMMARY"], "a").write("\n".join(short) + "\n")
    except OSError as e: failed.append(f"run summary not written: {e.strerror}")
    for f in failed: print(f"::error::{f}")
    return 1 if failed else 0

def main():
    global TIMEOUT, END
    ap = argparse.ArgumentParser()
    ap.add_argument("--repo", required=True); ap.add_argument("--supported-minors", default="", help=f"empty: {DEFAULT_MINORS} (D4)")
    ap.add_argument("--accepted", default="security/accepted.toml")
    ap.add_argument("--since", default="", help="the first release published with SBOM assets (repository variable SBOM_SINCE)")
    ap.add_argument("--sboms", default=",".join(["sbom-source.syft.json"] + [f"sbom-{k}-linux-{a}.syft.json" for k in ("image", "binary")
                    for a in release_targets.archs()]), help="the SBOM assets every covered release has (one per release target)")
    ap.add_argument("--timeout", type=int, default=TIMEOUT, help="seconds allowed for any one call")
    ap.add_argument("--budget", type=int, default=5400, help="seconds for the whole rescan; releases left after it are named")
    ap.add_argument("--retry-wait", type=int, default=5, help="seconds before the first retry of the release listing")
    o = ap.parse_args(); failed, summary = [], []
    TIMEOUT, END = o.timeout, time.monotonic() + o.budget
    try: n = int(o.supported_minors) if o.supported_minors.strip() else DEFAULT_MINORS; assert n > 0
    except (ValueError, AssertionError):
        failed.append(f"SUPPORTED_MINORS {o.supported_minors!r} is not a positive integer: {DEFAULT_MINORS} used (D4)"); n = DEFAULT_MINORS
    if o.since and ver(o.since) == (-1,):
        failed.append(f"SBOM_SINCE {o.since!r} is not a release tag: no release exempted"); o.since = ""
    rc, out, err = run(sys.executable, f"{HERE}/accepted.py", "grype-config", o.accepted)
    if rc != 0: failed.append(f"accepted file: {err.strip()} (scanned with no acceptances)")
    try:
        with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as f: f.write(out or "ignore: []\n"); cfg = f.name
    except OSError as e:
        cfg = None; failed.append(f"grype config not written ({e}): scanned with no acceptances")
    for attempt in (1, 2, 3):  # a transient API failure is retried; three failures leave the set unknown
        rc, out, err = run("gh", "api", "--paginate", "--slurp", f"repos/{o.repo}/releases?per_page=100")
        try:
            if rc != 0: raise ValueError(err.strip()[:200])
            releases = [r for page in json.loads(out) for r in page]; break
        except ValueError as e:
            failed.append(f"release listing, attempt {attempt}: {e}")  # a recovered failure still makes the run red
            if attempt == 3: return finish(None, [], ["rescan not run: the releases could not be listed in 3 attempts"] + failed)
            time.sleep(min(o.retry_wait * attempt, max(0, left() - 1)))
    tags = supported(releases, n)
    label = {"made": False}
    def ensure_label():  # the label every issue carries: made once, and tried again before an issue needs it
        if not label["made"]:
            rc, _, err = run("gh", "label", "create", LABEL, "--repo", o.repo, "--color", "B60205", "--force")
            label["made"], label["err"] = rc == 0, err.strip()[:200]
        return label["made"]
    if not ensure_label(): failed.append(f"label not created ({label['err']}): tried again before each new issue")
    # every issue of the label, open or closed, so a release keeps one issue across clean nights
    rc, out, err = run("gh", "issue", "list", "--repo", o.repo, "--label", LABEL, "--state", "all", "--json", "number,title,state", "--limit", str(ISSUE_LIMIT))
    try:
        listed = json.loads(out) if rc == 0 else None
        issues = None if listed is None else {i["title"]: (i["number"], i["state"]) for i in sorted(listed, key=lambda i: i["number"])}
    except (ValueError, KeyError, TypeError): issues = None; err = "unreadable issue list"
    complete = issues is not None and len(listed) < ISSUE_LIMIT
    if issues is None: failed.append(f"issues not listed ({err.strip()[:200]}): each release's issue looked up on its own")
    run_url = f"https://github.com/{o.repo}/actions/runs/{os.environ.get('GITHUB_RUN_ID', '')}"
    try: os.makedirs("out/rescan", exist_ok=True)
    except OSError as e: failed.append(f"out/rescan not made: {e.strerror}")
    for tag in tags:
        if left() < 1:
            failed.append(f"{tag}: not scanned: the rescan's time budget was spent")
            summary.append(f"| {tag} | not scanned: time budget spent | issue not updated |"); continue
        title = f"Security: Critical/High findings in {tag}"; problems, found, sboms = [], [], []
        try:
            d = tempfile.mkdtemp()
            rc, _, err = run("gh", "release", "download", tag, "--repo", o.repo, "--pattern", "sbom-*.syft.json", "--dir", d)
            sboms = sorted(f for f in os.listdir(d) if f.endswith(".syft.json"))
            # the one exemption: a release older than an explicit SBOM_SINCE, published before SBOMs existed
            if rc != 0 and "no assets match" in err.lower() and o.since and ver(tag) < ver(o.since):
                summary.append(f"| {tag} | no SBOM assets (released before {o.since}) | — |"); continue
            if rc != 0: problems.append(f"SBOM download failed: {err.strip()[:200]}")
            problems += [f"{s} missing from the release" for s in o.sboms.split(",") if s not in sboms]
            for s in sboms:
                try: found += [f"{x} [{s}]" for x in scan(os.path.join(d, s), cfg)]
                except (RuntimeError, ValueError, KeyError, TypeError) as e: problems.append(f"{s} not scanned: {e}")
        except Exception as e:  # a local error on one release: named, and its issue still updated
            problems.append(f"not scanned: {type(e).__name__}: {e}")
        if problems: failed.append(f"{tag}: " + "; ".join(problems))
        try:
            with open(f"out/rescan/{tag}.txt", "w") as f: f.write("\n".join(problems + sorted(set(found))) + "\n")
        except OSError as e: failed.append(f"{tag}: full result not written: {e.strerror}")
        try: num, state = find_issue(o.repo, title, issues, complete)
        except LookupError as e: num = state = None; action = f"issue not updated: {e}"
        else:
            body = issue_body(tag, problems, found, run_url)
            if found or problems:
                if num:  # the body is written even when reopening fails; each outcome is reported
                    notes = []
                    if state != "OPEN":
                        rc, _, err = run("gh", "issue", "reopen", str(num), "--repo", o.repo)
                        notes.append("reopened" if rc == 0 else f"reopen failed: {err.strip()[:200]}")
                    rc, _, err = run("gh", "issue", "edit", str(num), "--repo", o.repo, "--body-file", "-", stdin=body)
                    notes.append("updated" if rc == 0 else f"update failed: {err.strip()[:200]}")
                    action = "issue " + ", ".join(notes)
                else:  # tried even when the label could not be made now: it may exist already
                    made = ensure_label()
                    if not made: failed.append(f"{tag}: label not created before this issue ({label['err']})")
                    rc, _, err = run("gh", "issue", "create", "--repo", o.repo, "--title", title, "--label", LABEL, "--body-file", "-", stdin=body)
                    action = "issue opened" if rc == 0 else f"issue creation failed: {err.strip()}" + ("" if made else f" (the label could not be made: {label['err']})")
            elif num and state == "OPEN":
                # close first, then say why: a failed comment never keeps a clean release's issue open
                rc, _, err = run("gh", "issue", "close", str(num), "--repo", o.repo)
                notes = ["closed" if rc == 0 else f"close failed: {err.strip()[:200]}"]
                rc, _, err = run("gh", "issue", "comment", str(num), "--repo", o.repo, "--body", "The nightly rescan found no Critical or High findings.")
                if rc != 0: notes.append(f"comment failed: {err.strip()[:200]}")
                action = "issue " + ", ".join(notes)
            else: action = "clean"
        if "failed" in action or "not updated" in action: failed.append(f"{tag}: {action}")
        summary.append(f"| {tag} | {len(sboms)} SBOMs, {len(set(found))} Critical/High{', problems: ' + '; '.join(problems) if problems else ''} | {action} |")
    return finish(tags, summary, failed)

if __name__ == "__main__":
    sys.exit(main())
