#!/bin/sh
set -eu

project_dir=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)

# Enforce line-limits.toml via standalone std-only build.rs
tmp_checker=$(mktemp "${TMPDIR:-/tmp}/line_limits_check.XXXXXX")
trap 'rm -f "$tmp_checker"' EXIT
rustc --edition 2021 "$project_dir/build.rs" -o "$tmp_checker"
CARGO_MANIFEST_DIR="$project_dir" "$tmp_checker" >/dev/null

cargo build \
    --manifest-path "$project_dir/extensions/mcp_base/Cargo.toml" \
    --target wasm32-wasip2 \
    --release

wasm_path="$project_dir/extensions/mcp_base/target/wasm32-wasip2/release/ragent_mcp_base_extension.wasm"
echo "$wasm_path"
