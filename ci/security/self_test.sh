#!/usr/bin/env bash
# ci/security/self_test.sh : every PR security gate, run with this repository's own configuration on a
# planted bad input (must fail, with the expected message) and on its clean twin (must pass). Inputs are
# made in a temporary directory at run time, so no vulnerable lock, licence or secret is ever committed.
set -uo pipefail
repo="$(cd "$(dirname "$0")/../.." && pwd)"; tmp="$(mktemp -d)"; today="$(date -u +%F)"; bad=0
expect() { # expect NAME WANT(fail|pass) PATTERN -- COMMAND...
  local name="$1" want="$2" pat="$3"; shift 4
  out="$("$@" 2>&1)"; rc=$?
  if { [ "$want" = fail ] && [ $rc -ne 0 ] && grep -q -- "$pat" <<<"$out"; } || { [ "$want" = pass ] && [ $rc -eq 0 ]; }
  then echo "ok   $name ($want, exit $rc)"; else echo "FAIL $name: wanted $want${pat:+ with '$pat'}, got exit $rc"; echo "$out" | tail -5; bad=1; fi
}
crate() { # crate DIR DEPS... : a library crate with the given [dependencies] lines and a lock file
  mkdir -p "$1/src"; : > "$1/src/lib.rs"
  printf '[package]\nname = "planted"\nversion = "0.1.0"\nedition = "2021"\nlicense = "MIT"\npublish = false\n[dependencies]\n' > "$1/Cargo.toml"
  local d; for d in "${@:2}"; do echo "$d" >> "$1/Cargo.toml"; done
  (cd "$1" && cargo generate-lockfile -q)
}
deny() { # deny DIR ACCEPTED CHECK : cargo-deny with this repository's policy and the accepted list
  python3 "$repo/ci/security/accepted.py" deny-config "$repo/deny.toml" "$2" --today "$today" > "$1/deny.toml" &&
    cargo-deny --manifest-path "$1/Cargo.toml" --config "$1/deny.toml" check "$3"
}
# Rust advisories: a known-vulnerable crate; then the same crate accepted, then accepted but expired
crate "$tmp/vuln" 'url = "=2.5.8"'; crate "$tmp/fixed" 'url = "=2.5.9"'
acc() { printf '[[accepted]]\nid = "RUSTSEC-2026-0592"\npackage = "url"\nreason = "self-test"\nrecorded = %s\nexpires = %s\n' "$1" "$2" > "$tmp/$3"; }
acc "$today" "$(date -u -d "+30 days" +%F)" live.toml; acc 2026-01-01 2026-01-02 expired.toml
expect advisory-planted fail RUSTSEC-2026-0592 -- deny "$tmp/vuln" "$repo/security/accepted.toml" advisories
expect advisory-twin pass "" -- deny "$tmp/fixed" "$repo/security/accepted.toml" advisories
expect accepted-in-force pass "" -- deny "$tmp/vuln" "$tmp/live.toml" advisories
expect accepted-expired fail "ID: RUSTSEC-2026-0592" -- deny "$tmp/vuln" "$tmp/expired.toml" advisories
# Rust licences: a path dependency under GPL-2.0-only
mkdir -p "$tmp/gpl/src"; : > "$tmp/gpl/src/lib.rs"
printf '[package]\nname = "gpl"\nversion = "0.1.0"\nedition = "2021"\nlicense = "GPL-2.0-only"\npublish = false\n' > "$tmp/gpl/Cargo.toml"
crate "$tmp/lic" 'gpl = { path = "../gpl" }'; crate "$tmp/lic-twin"
expect licence-planted fail "GPL-2.0-only" -- deny "$tmp/lic" "$repo/security/accepted.toml" licenses
expect licence-twin pass "" -- deny "$tmp/lic-twin" "$repo/security/accepted.toml" licenses
# Secrets: a key-shaped string committed in a scratch repository, with this repository's ignore file
# (from here to the end, the file is the same in both repositories)
for c in sec sec-twin; do
  git init -q "$tmp/$c"; cp "$repo/.gitleaksignore" "$tmp/$c/"
  if [ $c = sec ]; then echo "aws_access_key_id = AKIA$(printf 'QX7RTM2K4BVN6PLW')" > "$tmp/$c/c.txt"; else echo ok > "$tmp/$c/c.txt"; fi
  git -C "$tmp/$c" add -A && git -C "$tmp/$c" -c user.name=t -c user.email=t@t commit -qm x
done
expect secret-planted fail aws-access-token -- gitleaks git "$tmp/sec" --no-banner --redact -v
expect secret-twin pass "" -- gitleaks git "$tmp/sec-twin" --no-banner --redact
# Workflows: an unpinned action (zizmor) and an undefined expression (actionlint)
for c in wf wf-twin; do mkdir -p "$tmp/$c/.github/workflows"; done
pin=actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
wf() { printf 'name: t\non: push\npermissions: {}\njobs:\n  j:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: %s\n        with: { persist-credentials: false }\n      - run: echo "%s"\n' "$1" "$2"; }
wf actions/checkout@v4 '${{ github.nosuch }}' > "$tmp/wf/.github/workflows/t.yml"; wf "$pin # v7.0.1" ok > "$tmp/wf-twin/.github/workflows/t.yml"
expect pin-planted fail unpinned-uses -- zizmor --offline --min-severity low --config "$repo/.github/zizmor.yml" "$tmp/wf/.github/workflows"
expect pin-twin pass "" -- zizmor --offline --min-severity low --config "$repo/.github/zizmor.yml" "$tmp/wf-twin/.github/workflows"
expect actionlint-planted fail nosuch -- actionlint -shellcheck= -pyflakes= "$tmp/wf/.github/workflows/t.yml"
expect actionlint-twin pass "" -- actionlint -shellcheck= -pyflakes= "$tmp/wf-twin/.github/workflows/t.yml"
# Dockerfile: an untagged base image
printf 'FROM debian\n' > "$tmp/Dockerfile.bad"; printf 'FROM debian:bookworm-slim@sha256:%064d\n' 0 > "$tmp/Dockerfile.ok"
expect dockerfile-planted fail DL3006 -- hadolint --config "$repo/.hadolint.yaml" "$tmp/Dockerfile.bad"
expect dockerfile-twin pass "" -- hadolint --config "$repo/.hadolint.yaml" "$tmp/Dockerfile.ok"
# Accepted file: an entry without a reason, and one accepted for longer than a year
printf '[[accepted]]\nid = "X-1"\npackage = "p"\nrecorded = 2026-01-01\nexpires = 2026-06-01\n' > "$tmp/noreason.toml"
printf '[[accepted]]\nid = "X-1"\npackage = "p"\nreason = "r"\nrecorded = 2026-01-01\nexpires = 2027-06-01\n' > "$tmp/long.toml"
expect accepted-no-reason fail "reason" -- python3 "$repo/ci/security/accepted.py" lint "$tmp/noreason.toml" --today 2026-02-01
expect accepted-too-long fail "365 days" -- python3 "$repo/ci/security/accepted.py" lint "$tmp/long.toml" --today 2026-02-01
expect accepted-file pass "" -- python3 "$repo/ci/security/accepted.py" lint "$repo/security/accepted.toml"
rm -rf "$tmp"; exit $bad
