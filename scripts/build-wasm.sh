#!/bin/sh
# Rebuild the WASM transforms in a container (no local Rust toolchain needed).
set -eu
cd "$(dirname "$0")/.."
docker run --rm -v "$PWD/transforms:/src" -v exectable-cargo:/usr/local/cargo/registry \
  -e CARGO_TARGET_DIR=/tmp/target -w /src rust:1-slim sh -ec '
    rustup target add wasm32-wasip1 >/dev/null 2>&1
    for t in anomaly_detector ops_dashboard; do
      cargo build --quiet --release --target wasm32-wasip1 --manifest-path $t/Cargo.toml
      cp /tmp/target/wasm32-wasip1/release/$t.wasm $t/transform.wasm
      ls -l $t/transform.wasm
    done'
