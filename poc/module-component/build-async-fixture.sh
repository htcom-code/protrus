#!/usr/bin/env sh
set -eu

cd "$(dirname "$0")"

# `debug` builds the dev profile, whose DWARF the interactive debug tests read.
if [ "${1:-}" = "debug" ]; then
  cargo build --target wasm32-unknown-unknown
  wasm-tools component new \
    target/wasm32-unknown-unknown/debug/protrus_module_component.wasm \
    -o target/protrus-async-fixture-debug.wasm
  exit 0
fi

cargo build --release --target wasm32-unknown-unknown
wasm-tools component new \
  target/wasm32-unknown-unknown/release/protrus_module_component.wasm \
  -o target/protrus-async-fixture.wasm
