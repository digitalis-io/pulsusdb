#!/usr/bin/env bash
# Release names for one architecture (issue #213), derived from GITHUB_REF_NAME.
# Prints three KEY=VALUE lines for "$GITHUB_ENV":
#   PKG_VERSION   the ref without its leading `v`, every `-` rewritten to `~`
#                 (legal in an rpm Version; sorts below the release in deb and rpm)
#   PKG_ARCH      a release target's arch (nfpm maps it to the rpm name)
#   ARCHIVE_NAME  pulsusdb-<the ref without its leading v>-linux-<arch>
# In both names a `/` in the ref becomes `-`.
# Usage: packaging/release-env.sh <arch>
set -euo pipefail

ARCH="${1:?usage: release-env.sh <arch of .github/release-targets.json>}"
# the architectures are the release targets' (.github/release-targets.json, their one owner)
jq -e --arg a "$ARCH" 'any(.[]; .arch == $a)' "$(dirname "$0")/../.github/release-targets.json" > /dev/null ||
    { echo "release-env: unsupported arch: $ARCH" >&2; exit 1; }
REF="${GITHUB_REF_NAME:?release-env: GITHUB_REF_NAME is unset}"
[ -n "${REF#v}" ] || { echo "release-env: ref name '$REF' cannot name a release file" >&2; exit 1; }
# A branch name may hold `/` (workflow_dispatch); a file name may not.
V="$(printf '%s' "${REF#v}" | sed 's#/#-#g')"

# sed, not ${V//-/~}: bash tilde-expands a `~` in that replacement to $HOME.
printf 'PKG_VERSION=%s\n' "$(printf '%s' "$V" | sed 's/-/~/g')"
printf 'PKG_ARCH=%s\n' "$ARCH"
printf 'ARCHIVE_NAME=pulsusdb-%s-linux-%s\n' "$V" "$ARCH"
