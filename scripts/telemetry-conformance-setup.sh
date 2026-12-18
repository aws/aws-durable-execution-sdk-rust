#!/bin/sh
# Installs the Rust build tools of the telemetry conformance handlers.
#
# The shared telemetry-suite workflow of aws-durable-execution-conformance-tests
# runs this script through its setup_command input. That input runs in the
# same shell as the prepare_command input. So this script is sourced, and the
# PATH it sets reaches the build.
#
# The CodeBuild runner image has no rustup. So the script runs
# scripts/install-rustup.sh when rustup is missing. That script holds the
# rustup-init pin. It is executed, so it cannot change this shell's PATH. So
# this script adds $HOME/.cargo/bin to PATH after the install. It then
# installs the stable toolchain and cargo-lambda.
#
# scripts/tools.sh holds the cargo-lambda pin. This script is a shell script,
# so it reads CARGO_LAMBDA_VERSION from that file and keeps no second copy.

. "$SDK_CHECKOUT/scripts/tools.sh"

if ! command -v rustup > /dev/null 2>&1; then
    sh "$SDK_CHECKOUT/scripts/install-rustup.sh" || { return 1 2> /dev/null || exit 1; }
    PATH="$HOME/.cargo/bin:$PATH"
    export PATH
fi

rustup toolchain install stable --profile minimal
rustup default stable
rustup show active-toolchain
python -m pip install "cargo-lambda==${CARGO_LAMBDA_VERSION}"
