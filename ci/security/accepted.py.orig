#!/usr/bin/env python3
"""The accepted-vulnerability file, security/accepted.toml: one [[accepted]] table per accepted finding.

  accepted.py lint FILE [--today D]                    check every entry; exit 1 on a malformed one
  accepted.py deny-config DENY ACCEPTED [--today D]    print DENY with the unexpired RUSTSEC entries as
                                                       cargo-deny's [advisories] ignore list
  accepted.py govulncheck ACCEPTED JSON... [--today D] exit 1 if a called (symbol-level) finding is not
                                                       an unexpired entry
  accepted.py grype-config ACCEPTED [--today D]        print a grype config ignoring each unexpired entry
                                                       (vulnerability id and package name)

An expired entry is no acceptance: it is left out, so its finding fails the gate again.
"""
import datetime, json, sys, tomllib

FIELDS = {"id": str, "package": str, "reason": str, "recorded": datetime.date, "expires": datetime.date}
# The VEX fields (design §3): status is optional, "affected" (the default) or "not_affected"; not_affected
# needs a justification from the OpenVEX 0.2.0 list.
STATUSES = ("affected", "not_affected")
JUSTIFICATIONS = ("component_not_present", "vulnerable_code_not_present", "vulnerable_code_not_in_execute_path",
                  "vulnerable_code_cannot_be_controlled_by_adversary", "inline_mitigations_already_exist")

def args(argv):
    today = datetime.date.today()
    if "--today" in argv:
        i = argv.index("--today"); today = datetime.date.fromisoformat(argv[i + 1]); argv = argv[:i] + argv[i + 2:]
    return argv, today

def load(path, today):
    with open(path, "rb") as f:
        entries = tomllib.load(f).get("accepted", [])
    if not isinstance(entries, list) or not all(isinstance(e, dict) for e in entries):
        return ["`accepted` must be an array of tables: [[accepted]]"], []
    errors, live = [], []
    for n, e in enumerate(entries, 1):
        # exact types: a TOML date, not a date-time (a datetime is also a date in Python); a non-blank string
        bad = [k for k, t in FIELDS.items() if type(e.get(k)) is not t or (t is str and not e[k].strip())]
        if bad:
            errors.append(f"entry {n} ({e.get('id', '?')}): missing or wrong type: {', '.join(bad)}"); continue
        status = e.get("status", "affected")
        if status not in STATUSES: errors.append(f"entry {n} ({e['id']}): status {status!r} is not one of {', '.join(STATUSES)}")
        elif status == "not_affected" and e.get("justification") not in JUSTIFICATIONS:
            errors.append(f"entry {n} ({e['id']}): not_affected needs a justification: one of {', '.join(JUSTIFICATIONS)}")
        elif e["recorded"] > today: errors.append(f"entry {n} ({e['id']}): recorded {e['recorded']} is after today")
        elif e["recorded"] > e["expires"]: errors.append(f"entry {n} ({e['id']}): recorded after expires")
        elif (e["expires"] - e["recorded"]).days > 365: errors.append(f"entry {n} ({e['id']}): accepted for more than 365 days")
        elif e["expires"] < today: print(f"expired: {e['id']} ({e['package']}) on {e['expires']}: no longer accepted", file=sys.stderr)
        else: live.append(e)
    return errors, live

def main(argv):
    argv, today = args(argv)
    cmd, rest = argv[0], argv[1:]
    try: errors, live = load(rest[0] if cmd == "lint" else rest[1] if cmd == "deny-config" else rest[0], today)
    except (OSError, ValueError, TypeError) as e: errors, live = [f"accepted file unreadable: {e}"], []
    for m in errors: print(m, file=sys.stderr)
    # lint and deny-config stop on a bad file; the scanners' readers go on with no acceptances and fail at the end
    if errors and cmd in ("lint", "deny-config"): return 1
    if errors: live = []
    rc = 1 if errors else 0
    if cmd == "lint":
        print(f"{len(live)} accepted entries in force"); return 0
    if cmd == "deny-config":
        ids = [e for e in live if e["id"].startswith("RUSTSEC-")]
        ignore = "ignore = [" + ", ".join(f'{{ id = {json.dumps(e["id"], ensure_ascii=False)}, reason = {json.dumps(e["reason"], ensure_ascii=False)} }}' for e in ids) + "]"
        out = []
        for line in open(rest[0]):
            out.append(line)
            if line.strip() == "[advisories]": out.append(ignore + "\n")
        try: tomllib.loads("".join(out))  # never hand cargo-deny a file it cannot parse
        except tomllib.TOMLDecodeError as err: print(f"generated deny config invalid: {err}", file=sys.stderr); return 1
        sys.stdout.write("".join(out)); return 0
    if cmd == "grype-config":
        print("ignore:" + ("" if live else " []"))
        for e in live:
            print(f"  - vulnerability: {json.dumps(e['id'], ensure_ascii=False)}\n    package: {{ name: {json.dumps(e['package'], ensure_ascii=False)} }}")
        return rc
    if cmd == "govulncheck":
        ok = {e["id"] for e in live}; open_ = set(); unread = []
        def text_(v): return isinstance(v, str) and v.strip() != ""
        def read(path):  # the called findings of one report, or None if it is not a whole govulncheck report
            dec, text, i, seen, called = json.JSONDecoder(), open(path).read(), 0, False, set()
            while i < len(text):
                while i < len(text) and text[i].isspace(): i += 1
                if i >= len(text): break
                obj, i = dec.raw_decode(text, i)
                if not isinstance(obj, dict): return None
                if "config" in obj:
                    if not isinstance(obj["config"], dict): return None
                    seen = seen or obj["config"].get("scanner_name") == "govulncheck"
                if "finding" in obj:
                    f = obj["finding"]; t = f.get("trace") if isinstance(f, dict) else None
                    if not (isinstance(f, dict) and text_(f.get("osv")) and isinstance(t, list) and t and
                            all(isinstance(x, dict) and text_(x.get("module")) and
                                ("function" not in x or isinstance(x["function"], str)) for x in t)): return None
                    if text_(t[0].get("function")): called.add(f["osv"])
            return called if seen else None
        for path in rest[1:]:
            try: called = read(path)
            except (OSError, ValueError, TypeError, AttributeError): called = None
            if called is None: unread.append(path)
            else: open_ |= called - ok
        for osv in sorted(open_): print(f"called vulnerability not accepted: {osv}")
        for path in unread: print(f"no govulncheck report in {path}")
        return 1 if open_ or unread or rc else 0
    print(__doc__, file=sys.stderr); return 2

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
