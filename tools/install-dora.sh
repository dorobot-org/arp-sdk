#!/usr/bin/env bash
# Install dora-rs from the open-robot-stack fleet release.
#
# Upstream publishes no cp310 wheel: every dora 1.x release on PyPI declares
# Requires-Python >=3.11 because the Cargo floor is abi3-py311. ROS 2 Humble is
# Python 3.10, so on a Humble host the PyPI wheel cannot be installed at all.
# This release is upstream 1.0.1 rebuilt with the floor lowered to abi3-py310.
#
# Installs BOTH the wheel and the matching CLI. They must come from the same
# build: a version-skewed CLI fails at runtime as
#   ConnectionResetError: [Errno 104] Connection reset by peer
# with nothing pointing at the skew as the cause.
#
# The release is public: no GitHub credentials, no `gh`, no token.
#
# Usage:
#   tools/install-dora.sh                 # into the active Python env
#   BIN_DIR=/usr/local/bin tools/install-dora.sh
set -euo pipefail

REPO=${DORA_RELEASE_REPO:-open-robot-stack/dora}
TAG=${DORA_RELEASE_TAG:-v1.0.1-fleet-py310}
WHEEL=dora_rs-1.0.1-cp310-abi3-manylinux_2_34_x86_64.whl
CLI=dora-cli-1.0.1-fleet-py310-x86_64-linux
BIN_DIR=${BIN_DIR:-$HOME/.local/bin}
PYTHON=${PYTHON:-python3}

die() { printf 'install-dora: %s\n' "$*" >&2; exit 1; }

# These artifacts are x86_64-only. Fail here rather than after a 27MB download
# with a confusing "not a supported wheel on this platform".
arch=$(uname -m)
[ "$arch" = x86_64 ] || die "release is x86_64-only, this host is $arch.
Build from source instead: clone $REPO at $TAG and run
  maturin build --release -m apis/python/node/Cargo.toml"

# glibc >= 2.34. Ubuntu 22.04 (Jammy, what Humble targets) ships 2.35.
if have=$(ldd --version 2>/dev/null | head -1 | grep -oE '[0-9]+\.[0-9]+$'); then
  if [ "$(printf '%s\n2.34\n' "$have" | sort -V | head -1)" != 2.34 ]; then
    die "glibc $have is below the 2.34 floor these artifacts need"
  fi
fi

tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT

echo "==> downloading $TAG from $REPO"
base="https://github.com/$REPO/releases/download/$TAG"
for name in "$WHEEL" "$CLI" SHA256SUMS; do
  curl -fsSL --retry 3 --retry-delay 2 -o "$tmp/$name" "$base/$name" \
    || die "could not download $name from $base"
done

echo "==> verifying checksums"
( cd "$tmp" && sha256sum -c SHA256SUMS ) || die "checksum mismatch; refusing to install"

echo "==> installing wheel into $("$PYTHON" -c 'import sys;print(sys.prefix)')"
# Two steps, deliberately. A bare `--force-reinstall` also force-reinstalls the
# dependency tree, which re-resolves numpy/pyarrow and can downgrade a working
# environment out from under the stack. So: resolve deps only if they are
# actually missing, then force just this wheel to guarantee the binary on disk
# is the one we downloaded.
"$PYTHON" -m pip install "$tmp/$WHEEL"
"$PYTHON" -m pip install --force-reinstall --no-deps "$tmp/$WHEEL"

echo "==> installing CLI to $BIN_DIR/dora"
mkdir -p "$BIN_DIR"
install -m755 "$tmp/$CLI" "$BIN_DIR/dora"

echo "==> verifying"
lib=$("$PYTHON" -c 'import dora;print(dora.__version__)' 2>/dev/null || echo unknown)
cli=$("$BIN_DIR/dora" --version 2>/dev/null | grep -oE '[0-9]+\.[0-9]+\.[0-9]+' || echo unknown)
printf '    library: %s\n    cli:     %s\n' "$lib" "$cli"
[ "$lib" = "$cli" ] || die "library/CLI version skew ($lib vs $cli) -- this is the
state that surfaces later as ConnectionResetError [Errno 104]"

case ":$PATH:" in
  *":$BIN_DIR:"*) ;;
  *) echo "    note: $BIN_DIR is not on PATH; 'dora' will not resolve until it is" ;;
esac
echo "==> dora $lib installed"
