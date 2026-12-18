#!/usr/bin/env bash
# The security lints, denied on library and binary targets of the workspace members (shipped code;
# tests may use them). `--self-test` first runs them on a planted crate that must fail.
# Usage: ci/checks/clippy_security.sh [--self-test] [cargo clippy options]
set -euo pipefail
lints=(-D warnings -D clippy::undocumented_unsafe_blocks -D clippy::multiple_unsafe_ops_per_block
       -D clippy::dbg_macro -D clippy::todo -D clippy::unimplemented -D clippy::exit)
if [ "${1:-}" = --self-test ]; then
  shift; tmp="$(mktemp -d)"; mkdir -p "$tmp/src"
  printf '[package]\nname = "planted"\nversion = "0.1.0"\nedition = "2021"\n' > "$tmp/Cargo.toml"
  lint() { cargo clippy -q --manifest-path "$tmp/Cargo.toml" --lib -- "${lints[@]}" 2>&1; }
  printf 'pub fn f(x: &u8) -> u8 {\n    let p: *const u8 = x;\n    unsafe { *p }\n}\n' > "$tmp/src/lib.rs"
  if out="$(lint)" || ! grep -q undocumented_unsafe_blocks <<<"$out"; then
    echo "clippy_security self-test: the planted undocumented unsafe block was not refused"; echo "$out" | tail -5; exit 1; fi
  printf 'pub fn f(x: &u8) -> u8 {\n    let p: *const u8 = x;\n    // SAFETY: p comes from a live reference.\n    unsafe { *p }\n}\n' > "$tmp/src/lib.rs"
  out="$(lint)" || { echo "clippy_security self-test: the documented twin was refused"; echo "$out" | tail -5; exit 1; }
  rm -rf "$tmp"; echo "clippy_security self-test: planted crate refused, its twin passed"
fi
exec cargo clippy --workspace --lib --bins "$@" -- "${lints[@]}"
