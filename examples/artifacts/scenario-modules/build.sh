#!/usr/bin/env sh
# Builds one component per module or shared lib into target/<name>.wasm.
set -eu

cd "$(dirname "$0")"
for module in wk-calc wk-calc-v2 wk-gatefail ip-echo price-only acme-pricing acme-pricing-v2 acme-pricing-incompatible; do
  cargo build --release --target wasm32-unknown-unknown --no-default-features --features "$module"
  wasm-tools component new \
    target/wasm32-unknown-unknown/release/protrus_scenario_modules.wasm \
    -o "target/$module.wasm"
done
