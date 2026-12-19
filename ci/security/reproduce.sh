#!/usr/bin/env bash
# ci/security/reproduce.sh : rebuild the amd64 release binary with packaging/build-binary.sh (same tag and
# commit) and compare it with the binary in the shipped archive (in/packages-amd64). Writes
# out/reproducible.json for the release report. A difference is reported, not fatal (design §2); exit 1
# only when the comparison could not be made.
set -uo pipefail
mkdir -p out; built="" rebuilt="" err=""
a="$(ls in/packages-amd64/pulsusdb-*-linux-amd64.tar.gz 2>/dev/null | head -n1)"
if [ -z "$a" ]; then err="no amd64 archive"
else d="$(mktemp -d)"
  if tar -xzf "$a" -C "$d" && h="$(sha256sum "$d/$(basename "$a" .tar.gz)/pulsusdb")"; then built="${h%% *}"
  else err="cannot hash pulsusdb from $(basename "$a")"; fi
fi
if ! packaging/build-binary.sh; then err="${err:+$err; }the rebuild failed"
elif h="$(sha256sum dist/pulsusdb)"; then rebuilt="${h%% *}"
else err="${err:+$err; }cannot hash the rebuilt binary"; fi
jq -n --arg b "$built" --arg r "$rebuilt" --arg e "$err" \
  '{arch: "amd64", built: $b, rebuilt: $r, equal: ($e == "" and $b == $r), error: (if $e == "" then null else $e end)}' > out/reproducible.json
cat out/reproducible.json
[ -z "$err" ]
