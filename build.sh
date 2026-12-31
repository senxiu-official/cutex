#!/usr/bin/env bash
set -euo pipefail

# Build TethysUNE Core for Linux
# Usage:
#   cd /path/to/tethys-une-core
#   bash build.sh [--package tethys-une-core] [--bin tethys-une-core]

if ! command -v cargo >/dev/null 2>&1; then
  echo "cargo not found. If you installed Rust with rustup, run:"
  echo "  . \"$HOME/.cargo/env\""
  echo "in your shell and then re-run this script." >&2
  exit 1
fi

# The public name and legacy Cargo selectors describe the same artifact.
# Installing command aliases belongs to the installer, never to this build.
args=()
while (( $# )); do
  case "$1" in
    -p|--package|--bin)
      if (( $# < 2 )); then echo "Missing value for $1" >&2; exit 2; fi
      flag=$1
      name=$2
      shift 2 ;;
    --package=*|--bin=*)
      flag=${1%%=*}
      name=${1#*=}
      shift ;;
    *) args+=("$1"); shift; continue ;;
  esac
  if [[ $name == tethys-une-core ]]; then name=cutex; fi
  args+=("$flag" "$name")
done
cargo build --release "${args[@]}"

BIN="${CARGO_TARGET_DIR:-$(pwd)/target}/release/cutex"
if [ -x "$BIN" ]; then
  echo "TethysUNE Core build succeeded. Binary: $BIN"
else
  echo "Build finished but binary not found at $BIN" >&2
  exit 1
fi
