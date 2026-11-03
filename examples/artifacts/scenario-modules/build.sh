#!/usr/bin/env sh
# Builds one component per module into target/<module>.wasm.
set -eu

cd "$(dirname "$0")"
for module in wk-calc wk-calc-v2 ip-echo; do
  cargo build --release --target wasm32-unknown-unknown --no-default-features --features "$module"
  wasm-tools component new \
    target/wasm32-unknown-unknown/release/protrus_scenario_modules.wasm \
    -o "target/$module.wasm"
done
