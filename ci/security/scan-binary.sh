#!/usr/bin/env bash
# ci/security/scan-binary.sh ARCHIVE MEMBER NAME TYPE : unpack the release archive ARCHIVE (.tar.gz) and run
# sbom-scan.sh NAME on its executable MEMBER (path inside the archive). A missing archive or member, or an
# SBOM with no package of TYPE (rust-crate, go-module: what the binary must embed), is a failure, never a
# clean result. Same file in both repositories.
set -uo pipefail
archive="$1" member="$2" name="$3" type="$4"; dir="$(mktemp -d)"
tar -xzf "$archive" -C "$dir" || { echo "::error::scan-binary $name: cannot unpack $archive"; exit 1; }
[ -f "$dir/$member" ] && [ -x "$dir/$member" ] || { echo "::error::scan-binary $name: no executable $member in $archive"; exit 1; }
SBOM_REQUIRE_TYPE="$type" exec "$(dirname "$0")/sbom-scan.sh" "$name" "file:$dir/$member"
