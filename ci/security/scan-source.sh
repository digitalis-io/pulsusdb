#!/usr/bin/env bash
# ci/security/scan-source.sh : the full scan of the source tree (design §2), results in out/. Every
# scan runs even if one before it failed; exit 1 if any failed or found a gating finding.
set -uo pipefail
cd "$(dirname "$0")/../.."; mkdir -p out; rc=0
run() { echo "::group::$1"; "${@:2}" || { echo "::error::$1 failed"; rc=1; }; echo "::endgroup::"; }
# An unreadable accepted file fails this step, and cargo-deny still runs, with no acceptances.
deny() { local cfg="$RUNNER_TEMP/deny.toml" rc=0
         ci/security/accepted.py deny-config deny.toml security/accepted.toml > "$cfg" || { rc=1; cfg=deny.toml; }
         # advisories need the advisory database; bans, licences and sources do not, so one failing
         # cannot take the others' results with it
         cargo-deny --locked --config "$cfg" --format json check advisories 2> out/cargo-deny-advisories.json || rc=1
         cargo-deny --locked --config "$cfg" --format json check bans licenses sources 2> out/cargo-deny-policy.json || rc=1
         return $rc; }
# cargo-about's accepted licences are deny.toml's allow list, written into its config at run time so
# the list has one owner
about() { python3 -c 'import sys, tomllib, json
allow = tomllib.load(open("deny.toml", "rb"))["licenses"]["allow"]
print("accepted = " + json.dumps(allow))
print("ignore-dev-dependencies = true\nignore-build-dependencies = false\nignore-transitive-dependencies = false")' > "$RUNNER_TEMP/about.toml" &&
          cargo-about generate --config "$RUNNER_TEMP/about.toml" --manifest-path crates/pulsus-server/Cargo.toml "$@"; }
run "gates fail on planted input" ci/security/self_test_full.sh
run "accepted file" ci/security/accepted.py lint security/accepted.toml
run "cargo-deny" deny
run "secrets, full history" gitleaks git . --no-banner --redact --report-format json --report-path out/gitleaks.json
# the file names are the contract's (ci/security/assets.json), which the report and publication read too
name() { jq -r --arg k "$1" '.ecosystems.rust[$k]' ci/security/assets.json; }
run "licence texts" about ci/security/about.md.hbs -o "out/$(name licence_texts)"
run "licence inventory" about --format json -o "out/$(name licence_inventory)"
run "source SBOM and scan" ci/security/sbom-scan.sh source dir:. --exclude './vendor/*/Cargo.lock' \
  --exclude './out/**' --exclude './target/**'
exit $rc
