#!/usr/bin/env bash
# ci/security/install-tools.sh TOOL... : install each named tool, for this runner's architecture, at its
# pinned version into $RUNNER_TEMP/bin after checking the release asset's sha256, and add that directory
# to GITHUB_PATH. A Go tool that publishes no binary (arch "any", sha "go") is built with go install at its
# pinned module version, which the Go checksum database verifies. A tool that fails to install is named and skipped; the others still install, and the
# script exits 1 at the end. Dependabot does not see these pins; a version bump is a change to the table
# below. The same file is kept in both repositories (pulsusdb, costql-agent), changed in step by hand.
set -uo pipefail
bin="${RUNNER_TEMP:?}/bin"; mkdir -p "$bin"; echo "$bin" >> "${GITHUB_PATH:?}"
arch="$(uname -m)"; want=" $* "; rc=0
while read -r name a sha strip member url; do
  [ "$a" = "$arch" ] || [ "$a" = any ] || continue
  case "$want" in *" $name "*) ;; *) continue;; esac
  want="${want/ $name / }"
  if [ "$sha" = go ]; then GOBIN="$bin" go install "$member" || { echo "::error::install-tools: $name failed to install"; rc=1; }; continue; fi
  if curl -sSfL --retry 3 -o "$RUNNER_TEMP/$name.dl" "$url" &&
     echo "$sha  $RUNNER_TEMP/$name.dl" | sha256sum -c --quiet - &&
     if [ "$member" = - ]; then install -m 0755 "$RUNNER_TEMP/$name.dl" "$bin/$name"
     else tar -xzf "$RUNNER_TEMP/$name.dl" -C "$bin" --strip-components="$strip" "$member"; fi
  then :; else echo "::error::install-tools: $name failed to install"; rc=1; fi
done <<'TOOLS'
cargo-deny x86_64 f035cdae94653ba549241b4ef9e442b35649e9f7f5c1ee462381571763a9ff8c 1 cargo-deny-0.22.3-x86_64-unknown-linux-musl/cargo-deny https://github.com/EmbarkStudios/cargo-deny/releases/download/0.22.3/cargo-deny-0.22.3-x86_64-unknown-linux-musl.tar.gz
gitleaks x86_64 551f6fc83ea457d62a0d98237cbad105af8d557003051f41f3e7ca7b3f2470eb 0 gitleaks https://github.com/gitleaks/gitleaks/releases/download/v8.30.1/gitleaks_8.30.1_linux_x64.tar.gz
zizmor x86_64 3e6a301c7a820a2501915f5a9de8c0486da82bdec7965f068477538a98743d43 0 zizmor https://github.com/zizmorcore/zizmor/releases/download/v1.33.1/zizmor-x86_64-unknown-linux-gnu.tar.gz
actionlint x86_64 8aca8db96f1b94770f1b0d72b6dddcb1ebb8123cb3712530b08cc387b349a3d8 0 actionlint https://github.com/rhysd/actionlint/releases/download/v1.7.12/actionlint_1.7.12_linux_amd64.tar.gz
hadolint x86_64 a61d39d96e6567f80066a978f37374116392ebae7024f1e09130eb1c96402244 0 - https://github.com/hadolint/hadolint/releases/download/v2.16.1/hadolint-linux-x86_64
golangci-lint x86_64 9bb2f6f4a1d527a30f4dbf185efcb6435e86578f3bef62eb0a476467ca15e758 1 golangci-lint-2.16.0-linux-amd64/golangci-lint https://github.com/golangci/golangci-lint/releases/download/v2.16.0/golangci-lint-2.16.0-linux-amd64.tar.gz
syft x86_64 8bf6b1b9f1cd0b9eaca595f8f4b45f5d2815850a5b0f78d31fac0023772d24e8 0 syft https://github.com/anchore/syft/releases/download/v1.58.0/syft_1.58.0_linux_amd64.tar.gz
grype x86_64 eac3d7bfde660dcf286c32da3e470e1dd957fe5fe31bf4b32967587b35fb28fe 0 grype https://github.com/anchore/grype/releases/download/v0.124.0/grype_0.124.0_linux_amd64.tar.gz
cargo-about x86_64 3ad1e94ea1e63d69d1961f4fb15ccbbe9575d906111f96d2cb4dce6df48f71b4 1 cargo-about-0.9.3-x86_64-unknown-linux-musl/cargo-about https://github.com/EmbarkStudios/cargo-about/releases/download/0.9.3/cargo-about-0.9.3-x86_64-unknown-linux-musl.tar.gz
syft aarch64 3d9c44f7ce58599d3bd81461dfec1db79d0df5590485376831b079896448b1e2 0 syft https://github.com/anchore/syft/releases/download/v1.58.0/syft_1.58.0_linux_arm64.tar.gz
grype aarch64 aa47fcf12b17facbb55c7d620ce2eb819e2bc4a2fd3f1b5a67c416532cb5f145 0 grype https://github.com/anchore/grype/releases/download/v0.124.0/grype_0.124.0_linux_arm64.tar.gz
govulncheck any go - golang.org/x/vuln/cmd/govulncheck@v1.11.0 -
go-licenses any go - github.com/google/go-licenses/v2@v2.0.1 -
TOOLS
[ -z "${want// /}" ] || { echo "::error::install-tools: no $arch build listed for:$want"; rc=1; }
exit $rc
