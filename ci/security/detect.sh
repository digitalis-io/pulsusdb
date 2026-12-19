#!/usr/bin/env bash
# ci/security/detect.sh [WHAT] : what this repository holds that decides which checks run, decided here
# only: go (a Go module, go.mod), docker (a Dockerfile) and ecosystem (rust with a Cargo.toml, else go: the
# release report's ECOSYSTEMS row). With WHAT, prints its value; without, prints go=..., docker=... and
# ecosystem=... lines, for $GITHUB_OUTPUT. Same file in both repositories.
set -euo pipefail
cd "$(dirname "$0")/../.."
has() { if [ -f "$1" ]; then echo true; else echo false; fi; }
case "${1:-}" in
  go) has go.mod ;;
  docker) has Dockerfile ;;
  ecosystem) if [ -f Cargo.toml ]; then echo rust; else echo go; fi ;;
  "") echo "go=$(has go.mod)"; echo "docker=$(has Dockerfile)"; echo "ecosystem=$("$0" ecosystem)" ;;
  *) echo "detect.sh: unknown $1" >&2; exit 2 ;;
esac
