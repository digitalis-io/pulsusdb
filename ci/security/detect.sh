#!/usr/bin/env bash
# ci/security/detect.sh [WHAT] : what this repository holds that decides which checks run, decided here
# only. WHAT is one of:
#   go         true when there is a Go module
#   docker     true when there is an image recipe
#   ecosystem  rust when there is a Cargo workspace, else go: the release report's ECOSYSTEMS row
#   inputs     the files the answers read, one per line: a checkout that runs this script needs them
# Without WHAT, prints go=..., docker=... and ecosystem=... lines, for $GITHUB_OUTPUT, from the same
# answers. Same file in both repositories.
set -euo pipefail
cd "$(dirname "$0")/../.."
GO=go.mod DOCKER=Dockerfile RUST=Cargo.toml  # the files each answer reads, named once
has() { if [ -f "$1" ]; then echo true; else echo false; fi; }
answer() {
  case "$1" in
    go) has "$GO" ;;
    docker) has "$DOCKER" ;;
    ecosystem) if [ "$(has "$RUST")" = true ]; then echo rust; else echo go; fi ;;
    inputs) printf '%s\n' "$GO" "$DOCKER" "$RUST" ;;
    *) echo "detect.sh: unknown $1" >&2; exit 2 ;;
  esac
}
if [ -n "${1:-}" ]; then answer "$1"
else for w in go docker ecosystem; do echo "$w=$(answer "$w")"; done; fi
