#!/usr/bin/env bash
set -euo pipefail
repo_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
build_python=${SDK_BUILD_PYTHON:-python3}
wheel_dir=${1:-"$repo_dir/dist/sdk-wheelhouse"}
mkdir -p "$wheel_dir"
wheel_dir=$(cd "$wheel_dir" && pwd)
# Do not accidentally sign/checksum leftovers from a different build.
if compgen -G "$wheel_dir/*.whl" >/dev/null; then
  echo 'wheel output must be empty; use a new output directory' >&2
  exit 1
fi
export RUSTUP_TOOLCHAIN=1.98.1
"$build_python" -m maturin build --release --locked \
  --manifest-path "$repo_dir/packages/arp-sdk/rust/crates/robot-sdk-py/Cargo.toml" \
  --interpreter "$build_python" --compatibility manylinux_2_34 --out "$wheel_dir"
for sdk_wheel in "$wheel_dir"/*.whl; do
  "$build_python" -m auditwheel show "$sdk_wheel" > "$sdk_wheel.audit.txt"
done
"$build_python" "$repo_dir/tools/sdk/verify_wheel.py" --wheelhouse "$wheel_dir" --write-manifest
