#!/usr/bin/env bash
# ci/security/install-tools.sh TOOL... : install each named tool (linux x86_64) at its pinned version into
# $RUNNER_TEMP/bin after checking the release asset's sha256, and add that directory to GITHUB_PATH.
# Dependabot does not see these pins; a version bump is a change to the table below. The same file is
# kept in both repositories (pulsusdb, costql-agent), changed in step by hand.
set -euo pipefail
bin="${RUNNER_TEMP:?}/bin"; mkdir -p "$bin"
want=" $* "
while read -r name sha strip member url; do
  case "$want" in *" $name "*) ;; *) continue;; esac
  curl -sSfL --retry 3 -o "$RUNNER_TEMP/$name.dl" "$url"
  echo "$sha  $RUNNER_TEMP/$name.dl" | sha256sum -c --quiet -
  if [ "$member" = - ]; then install -m 0755 "$RUNNER_TEMP/$name.dl" "$bin/$name"
  else tar -xzf "$RUNNER_TEMP/$name.dl" -C "$bin" --strip-components="$strip" "$member"; fi
  want="${want/ $name / }"
done <<'TOOLS'
cargo-deny f035cdae94653ba549241b4ef9e442b35649e9f7f5c1ee462381571763a9ff8c 1 cargo-deny-0.22.3-x86_64-unknown-linux-musl/cargo-deny https://github.com/EmbarkStudios/cargo-deny/releases/download/0.22.3/cargo-deny-0.22.3-x86_64-unknown-linux-musl.tar.gz
gitleaks 551f6fc83ea457d62a0d98237cbad105af8d557003051f41f3e7ca7b3f2470eb 0 gitleaks https://github.com/gitleaks/gitleaks/releases/download/v8.30.1/gitleaks_8.30.1_linux_x64.tar.gz
zizmor 3e6a301c7a820a2501915f5a9de8c0486da82bdec7965f068477538a98743d43 0 zizmor https://github.com/zizmorcore/zizmor/releases/download/v1.33.1/zizmor-x86_64-unknown-linux-gnu.tar.gz
actionlint 8aca8db96f1b94770f1b0d72b6dddcb1ebb8123cb3712530b08cc387b349a3d8 0 actionlint https://github.com/rhysd/actionlint/releases/download/v1.7.12/actionlint_1.7.12_linux_amd64.tar.gz
hadolint a61d39d96e6567f80066a978f37374116392ebae7024f1e09130eb1c96402244 0 - https://github.com/hadolint/hadolint/releases/download/v2.16.1/hadolint-linux-x86_64
golangci-lint 9bb2f6f4a1d527a30f4dbf185efcb6435e86578f3bef62eb0a476467ca15e758 1 golangci-lint-2.16.0-linux-amd64/golangci-lint https://github.com/golangci/golangci-lint/releases/download/v2.16.0/golangci-lint-2.16.0-linux-amd64.tar.gz
TOOLS
[ -z "${want// /}" ] || { echo "install-tools: unknown tool(s):$want" >&2; exit 1; }
echo "$bin" >> "${GITHUB_PATH:?}"
