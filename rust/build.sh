#!/bin/bash

set -xeuo pipefail

# Builds a static rust binary for the host architecture (aarch64 or amd64)
# Intended for building Linux binries from Mac OS host in a docker container.
# Usage: (from root directory of numaflow repo)
# docker run -v ./rust/:/app/ -w /app --rm ubuntu:24.04 bash build.sh <arch>

# Detect the host machine architecture
ARCH=$(uname -m)

# Link the system OpenSSL statically; it is built with thread support
export OPENSSL_STATIC=1

# The system OpenSSL (libssl-dev) matches the host, so only native builds are supported.
require_native() {
    if [ "$ARCH" != "$1" ]; then
        echo "Building for $1 on a $ARCH host is not supported: libssl-dev is for the host arch."
        echo "Run this script on a $1 host (or a $1 container)."
        exit 1
    fi
}

# Initialize the build environment
initialize() {
    apt update && apt install -y curl protobuf-compiler build-essential cmake libclang-dev libssl-dev pkg-config

    if [ ! -f "$HOME/.cargo/env" ]; then
        curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
    fi
    . "$HOME/.cargo/env"
}


# Function to build for aarch64
build_aarch64() {
    require_native aarch64
    initialize
    apt install -y gcc-aarch64-linux-gnu
    sed -i "/^targets = \[/d" rust-toolchain.toml
    RUSTFLAGS='-C target-feature=+crt-static -C linker=aarch64-linux-gnu-gcc' cargo build --release --target aarch64-unknown-linux-gnu
    sed -i "/targets = \['aarch64-unknown-linux-gnu'\]/d" rust-toolchain.toml
}

# Function to build for x86_64
build_x86_64() {
    require_native x86_64
    initialize
    apt install -y gcc-x86-64-linux-gnu
    sed -i "/^targets = \[/d" rust-toolchain.toml
    echo "targets = ['x86_64-unknown-linux-gnu']" >> rust-toolchain.toml
    RUSTFLAGS='-C target-feature=+crt-static -C linker=x86_64-linux-gnu-gcc' cargo build --release --target x86_64-unknown-linux-gnu
    sed -i "/targets = \['x86_64-unknown-linux-gnu'\]/d" rust-toolchain.toml
}

# Check if an architecture argument was provided
if [ $# -eq 0 ]; then
    echo "Usage: $0 [aarch64|amd64]"
    exit 1
fi

# Build based on the provided argument
case "$1" in
    "aarch64" | "arm64")
        build_aarch64
        ;;
    "amd64")
        build_x86_64
        ;;
    *)
        echo "Invalid architecture. Use aarch64 (or arm64) or amd64"
        exit 1
        ;;
esac
