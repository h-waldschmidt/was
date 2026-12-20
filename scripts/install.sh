#!/usr/bin/env bash
# Single-command build and user-local install for WAS binaries.
set -euo pipefail

PREFIX="${PREFIX:-$HOME/.local/bin}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"

cd "$ROOT"
make build
mkdir -p "$PREFIX"
install -m 755 target/release/was-node "$PREFIX/was-node"
install -m 755 target/was "$PREFIX/was"
install -m 755 target/was-scheduler "$PREFIX/was-scheduler"
install -m 755 target/was-connector "$PREFIX/was-connector"

echo "Installed was, was-node, was-scheduler, was-connector into $PREFIX"
