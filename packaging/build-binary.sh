#!/usr/bin/env bash
# packaging/build-binary.sh : the release binary, built against the glibc floor (bullseye) with its
# dependency list embedded by cargo-auditable (so a binary SBOM lists its crates), into dist/pulsusdb.
# The image's minor release is rust-toolchain.toml's; cargo in it installs the exact patch the file names.
set -euo pipefail
set -a; . ci/pins.env; set +a  # CARGO_AUDITABLE_VERSION, from its one owner
rust_minor="$(sed -n 's/^channel = "\([0-9]*\.[0-9]*\)\..*"$/\1/p' rust-toolchain.toml)"
mkdir -p dist
docker run --rm -v "$PWD":/src -w /src \
  -e PULSUS_BUILD_VERSION="${GITHUB_REF_NAME}" \
  -e PULSUS_BUILD_REVISION="${GITHUB_SHA}" \
  -e CARGO_AUDITABLE_VERSION \
  "docker.io/library/rust:${rust_minor:?}-bullseye" \
  sh -c 'cargo install cargo-auditable --locked --version "$CARGO_AUDITABLE_VERSION" && cargo auditable build --release -p pulsus-server --bin pulsusdb'
cp target/release/pulsusdb dist/pulsusdb
