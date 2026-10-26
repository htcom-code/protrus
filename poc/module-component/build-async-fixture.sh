#!/usr/bin/env sh
set -eu

cd "$(dirname "$0")"

cargo build --release --target wasm32-unknown-unknown
wasm-tools component new \
  target/wasm32-unknown-unknown/release/protrus_module_component.wasm \
  -o target/protrus-async-fixture.wasm
