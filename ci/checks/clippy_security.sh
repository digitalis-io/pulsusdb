#!/usr/bin/env bash
# The security lints, denied on library and binary targets of the workspace members (shipped code;
# tests may use them). `--self-test` first runs them on one planted crate per lint, each of which
# must be refused naming that lint, and on a clean twin, which must pass.
# Usage: ci/checks/clippy_security.sh [--self-test] [cargo clippy options]
set -euo pipefail
lints=(-D warnings -D clippy::undocumented_unsafe_blocks -D clippy::multiple_unsafe_ops_per_block
       -D clippy::dbg_macro -D clippy::todo -D clippy::unimplemented -D clippy::exit)
if [ "${1:-}" = --self-test ]; then
  shift; tmp="$(mktemp -d)"; mkdir -p "$tmp/src"
  printf '[package]\nname = "planted"\nversion = "0.1.0"\nedition = "2021"\n' > "$tmp/Cargo.toml"
  lint() { printf '%b\n' "$1" > "$tmp/src/lib.rs"; cargo clippy -q --manifest-path "$tmp/Cargo.toml" --lib -- "${lints[@]}" 2>&1; }
  # One planted body per lint in the list above: LINT|SOURCE, with \n for a line break.
  while IFS='|' read -r name src; do
    if out="$(lint "$src")" || ! grep -q "index.html#$name$" <<<"$out"; then
      echo "clippy_security self-test: the planted $name case was not refused"; echo "$out" | tail -5; exit 1; fi
  done <<'PLANTED'
undocumented_unsafe_blocks|pub fn f(x: &u8) -> u8 { let p: *const u8 = x; unsafe { *p } }
multiple_unsafe_ops_per_block|pub fn f(x: &u8, y: &u8) -> u8 {\n    let (p, q): (*const u8, *const u8) = (x, y);\n    // SAFETY: both come from live references.\n    unsafe { *p + *q }\n}
dbg_macro|pub fn f(x: u8) -> u8 { dbg!(x) }
todo|pub fn f() -> u8 { todo!() }
unimplemented|pub fn f() -> u8 { unimplemented!() }
exit|pub fn f() { std::process::exit(1) }
PLANTED
  twin='pub fn f(x: &u8) -> u8 {\n    let p: *const u8 = x;\n    // SAFETY: p comes from a live reference.\n    unsafe { *p }\n}'
  out="$(lint "$twin")" || { echo "clippy_security self-test: the clean twin was refused"; echo "$out" | tail -5; exit 1; }
  rm -rf "$tmp"; echo "clippy_security self-test: each of the 6 planted cases refused, the clean twin passed"
fi
exec cargo clippy --workspace --lib --bins "$@" -- "${lints[@]}"
