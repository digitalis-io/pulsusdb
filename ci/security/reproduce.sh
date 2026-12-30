#!/usr/bin/env bash
# ci/security/reproduce.sh ARCHIVE MEMBER REBUILT BUILD... : run BUILD (same tag and commit) and compare the
# executable it leaves at REBUILT with the one named MEMBER in the shipped archive (the first file matching
# the pattern ARCHIVE). Writes out/reproducible.json for the release report and any gate on it. Exit 1 only
# when the comparison could not be made; a difference is recorded as equal: false.
set -uo pipefail
pattern="$1" member="$2" rebuilt_at="$3"; shift 3
mkdir -p out; built="" rebuilt="" err=""
a="$(compgen -G "$pattern" | head -n1)"
if [ -z "$a" ]; then err="no archive matching $pattern"
else d="$(mktemp -d)"; e="$(tar -tzf "$a" 2>/dev/null | grep -E "(^|/)$member\$" | head -n1)"
  if [ -n "$e" ] && tar -xzf "$a" -C "$d" "$e" && h="$(sha256sum "$d/$e")"; then built="${h%% *}"
  else err="cannot hash $member from $(basename "$a")"; fi
fi
if ! "$@"; then err="${err:+$err; }the rebuild failed"
elif h="$(sha256sum "$rebuilt_at")"; then rebuilt="${h%% *}"
else err="${err:+$err; }cannot hash the rebuilt binary"; fi
jq -n --arg b "$built" --arg r "$rebuilt" --arg e "$err" \
  '{arch: "amd64", built: $b, rebuilt: $r, equal: ($e == "" and $b == $r), error: (if $e == "" then null else $e end)}' > out/reproducible.json
cat out/reproducible.json
[ -z "$err" ]
