#!/usr/bin/env python3
"""The accepted-vulnerability file, security/accepted.toml: one [[accepted]] table per accepted finding.

  accepted.py lint FILE [--today D]                    check every entry; exit 1 on a malformed one
  accepted.py deny-config DENY ACCEPTED [--today D]    print DENY with the unexpired RUSTSEC entries as
                                                       cargo-deny's [advisories] ignore list
  accepted.py govulncheck ACCEPTED JSON... [--today D] exit 1 if a called (symbol-level) finding is not
                                                       an unexpired entry

An expired entry is no acceptance: it is left out, so its finding fails the gate again.
"""
import datetime, json, sys, tomllib

FIELDS = {"id": str, "package": str, "reason": str, "recorded": datetime.date, "expires": datetime.date}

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
        bad = [k for k, t in FIELDS.items() if not isinstance(e.get(k), t) or (t is str and not e[k].strip())]
        if bad:
            errors.append(f"entry {n} ({e.get('id', '?')}): missing or wrong type: {', '.join(bad)}"); continue
        if e["recorded"] > today: errors.append(f"entry {n} ({e['id']}): recorded {e['recorded']} is after today")
        elif e["recorded"] > e["expires"]: errors.append(f"entry {n} ({e['id']}): recorded after expires")
        elif (e["expires"] - e["recorded"]).days > 365: errors.append(f"entry {n} ({e['id']}): accepted for more than 365 days")
        elif e["expires"] < today: print(f"expired: {e['id']} ({e['package']}) on {e['expires']}: no longer accepted", file=sys.stderr)
        else: live.append(e)
    return errors, live

def main(argv):
    argv, today = args(argv)
    cmd, rest = argv[0], argv[1:]
    errors, live = load(rest[0] if cmd == "lint" else rest[1] if cmd == "deny-config" else rest[0], today)
    for m in errors: print(m, file=sys.stderr)
    if errors: return 1
    if cmd == "lint":
        print(f"{len(live)} accepted entries in force"); return 0
    if cmd == "deny-config":
        ids = [e for e in live if e["id"].startswith("RUSTSEC-")]
        ignore = "ignore = [" + ", ".join(f'{{ id = "{e["id"]}", reason = {json.dumps(e["reason"])} }}' for e in ids) + "]"
        out = []
        for line in open(rest[0]):
            out.append(line)
            if line.strip() == "[advisories]": out.append(ignore + "\n")
        sys.stdout.write("".join(out)); return 0
    if cmd == "govulncheck":
        ok = {e["id"] for e in live}; open_ = set()
        for path in rest[1:]:
            dec, text, i = json.JSONDecoder(), open(path).read(), 0
            while i < len(text):
                while i < len(text) and text[i].isspace(): i += 1
                if i >= len(text): break
                obj, i = dec.raw_decode(text, i)
                f = obj.get("finding")
                if f and f.get("trace") and f["trace"][0].get("function") and f["osv"] not in ok:
                    open_.add(f["osv"])
        for osv in sorted(open_): print(f"called vulnerability not accepted: {osv}")
        return 1 if open_ else 0
    print(__doc__, file=sys.stderr); return 2

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
