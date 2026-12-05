#!/bin/sh
# Installs a pinned rustup-init with no default toolchain.
#
# .github/actions/ensure-rustup and scripts/telemetry-conformance-setup.sh
# both run this script. So the rustup-init version and its sha256 are written
# once, here.
#
# The script installs unconditionally. Each caller first checks that rustup
# is missing. The script is executed, not sourced, so it cannot change the
# caller's PATH. Each caller therefore adds $HOME/.cargo/bin to PATH itself.

set -eu

RUSTUP_INIT_VERSION=1.29.1
RUSTUP_INIT_SHA256=dda7234360b7f578ca8b0ddcb80145646fa61a67c1720a5abc7051b35c9fcb71

if [ "$(uname -m)" != "x86_64" ]; then
    echo "install-rustup only pins the x86_64 rustup-init; this machine is $(uname -m)" >&2
    exit 1
fi

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
curl -fsSL --proto '=https' --tlsv1.2 \
    "https://static.rust-lang.org/rustup/archive/${RUSTUP_INIT_VERSION}/x86_64-unknown-linux-gnu/rustup-init" \
    -o "$tmp/rustup-init"
echo "${RUSTUP_INIT_SHA256}  $tmp/rustup-init" | sha256sum -c -
chmod +x "$tmp/rustup-init"
"$tmp/rustup-init" -y --no-modify-path --profile minimal --default-toolchain none
