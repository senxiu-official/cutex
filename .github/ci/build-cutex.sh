#!/usr/bin/env bash
# Build the cutex release archive of one platform:
#
#   cutex-<release>-<platform>.tar.gz   cutex[.exe] and cutex-mcp[.exe] at the archive root, with
#                                       LICENSE, NOTICE and THIRD_PARTY_NOTICES.md next to them
#
# This is the archive a cutex release manifest names under `cutex.artifacts.<platform>` and that
# `cutex upgrade stage` unpacks into `releases/<release>/` (src/upgrade/stage.rs: ustar, files only, no
# directories or links; it unpacks every file and needs only the two executables, so the notice files
# land next to them in releases/<release>/ on every cutex since 0.1.0). The binaries carry the release identity (src/build_info.rs): `cutex --version`
# prints `<version> (<release>, <commit7>)` and the channel is `release`.
#
#   cutex-bootstrap-<platform>[.exe]    the signed bootstrap launcher (docs/everflow-bootstrap.md), built
#                                       from the same export and identity when the source has the
#                                       `cutex-bootstrap` binary. Never in the archive and never run here
#                                       (it installs). Sign release signs it and attaches it, with its
#                                       .minisig, to the human release and to cutex-<release>, where the
#                                       launcher and the desktop look for it.
#
#   bash .github/ci/build-cutex.sh <platform> <release> <out-dir>
#
# <platform>: linux-x64 | windows-x64 | darwin-arm64 (Git Bash on Windows, MSVC on PATH as on GitHub's runners).
# <release>: the stable product version, e.g. 0.1.0 (the manifest's tag is cutex-<release>).
# Runs in a clean checkout and builds an LF `git archive` export of HEAD (the committed bytes: the
# embedded schemas are hashed byte for byte) under BUILD_ROOT/cutex. The binary keeps that path in one
# place (a development fallback built from CARGO_MANIFEST_DIR), so CI uses a neutral BUILD_ROOT such
# as /build. Environment (optional): BUILD_ROOT (default <checkout>/../build-root), CARGO_HOME
# (remapped to /cargo), RUST_TOOLCHAIN (default 1.95.0), LEAK_POLICY fail (default) | warn.
set -euo pipefail

platform="${1:?platform: linux-x64 | windows-x64 | darwin-arm64}"
release="${2:?release label}"
out="${3:?out dir}"
case "$platform" in
  darwin-arm64) [[ "$(uname -sm)" == "Darwin arm64" ]] || exit 2; target=aarch64-apple-darwin; exe="" ;;
  linux-x64) target=x86_64-unknown-linux-gnu; exe="" ;;
  windows-x64) target=x86_64-pc-windows-msvc; exe=".exe" ;;
  *) echo "unknown platform $platform" >&2; exit 2 ;;
esac
if ! [[ "$release" =~ ^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]] || [ "${#release}" -gt 64 ]; then
  echo "invalid release label: $release" >&2
  exit 2
fi

# Git Bash on Windows: directories given as C:\... become /c/... (GitHub passes RUNNER_TEMP that way).
unixpath() { if command -v cygpath > /dev/null 2>&1; then cygpath -u "$1"; else printf '%s' "$1"; fi; }
out="$(unixpath "$out")"
root="$(cd "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)"
cd "$root"
cargo_home="${CARGO_HOME:-$HOME/.cargo}"
toolchain="${RUST_TOOLCHAIN:-1.95.0}"
mkdir -p "$out"
out="$(cd "$out" && pwd -P)"

winpath() { if [ "$platform" = windows-x64 ]; then cygpath -w "$1"; else printf '%s' "$1"; fi; }
mixpath() { if [ "$platform" = windows-x64 ]; then cygpath -m "$1"; else printf '%s' "$1"; fi; }

commit="$(git rev-parse HEAD)"
if [ -n "$(git status --porcelain --untracked-files=no)" ]; then
  echo "the checkout has local changes; build from a clean checkout" >&2
  exit 1
fi
build_root="$(unixpath "${BUILD_ROOT:-$root/../build-root}")"
mkdir -p "$build_root"
build_root="$(cd "$build_root" && pwd -P)"
src="$build_root/cutex"
rm -rf "${src:?}"
mkdir -p "$src"
git -c core.autocrlf=false archive --format=tar HEAD | tar -x -C "$src"

# Release identity (src/build_info.rs). The build time is the commit time, so a rebuild of the same
# commit gets the same value.
export CUTEX_RELEASE="$release" CUTEX_COMMIT="$commit" CUTEX_CHANNEL=release
export CUTEX_BUILD_TIME="$(git log -1 --format=%cI)"
mtime="$(git log -1 --format=%ct)"

# No build paths in the binaries (see the cute-codex build script for the reasoning). The
# target-specific variable adds to rustflags from config files instead of replacing them.
tvar="CARGO_TARGET_$(printf '%s' "$target" | tr 'a-z-' 'A-Z_')_RUSTFLAGS"
sysroot="$(rustc "+$toolchain" --print sysroot)"
remap="--remap-path-prefix=$(winpath "$src")=/build/cutex --remap-path-prefix=$(winpath "$cargo_home")=/cargo --remap-path-prefix=$sysroot=/rust"
if [ "$platform" = windows-x64 ]; then
  export "$tvar=$remap -Clink-arg=/PDBALTPATH:%_PDB%"
  trim="/d1trimfile:$(winpath "$src")\\ /d1trimfile:$(winpath "$cargo_home")\\"
  export CFLAGS="${CFLAGS:+$CFLAGS }$trim" CXXFLAGS="${CXXFLAGS:+$CXXFLAGS }$trim"
else
  export "$tvar=$remap"
  map="-ffile-prefix-map=$src=/build/cutex -ffile-prefix-map=$cargo_home=/cargo"
  export CFLAGS="${CFLAGS:+$CFLAGS }$map" CXXFLAGS="${CXXFLAGS:+$CXXFLAGS }$map"
fi
# Symbols and debug info stripped at link time (both platforms; on Windows no PDB is written).
export CARGO_PROFILE_RELEASE_STRIP=symbols CARGO_PROFILE_RELEASE_DEBUG=0

# The bootstrap launcher only where the source has it (cutex since 0.3.0).
bins=(--bin cutex --bin cutex-mcp)
bootstrap=""
if [ -f "$src/src/bin/cutex-bootstrap.rs" ]; then
  bins+=(--bin cutex-bootstrap)
  bootstrap="cutex-bootstrap-$platform$exe"
fi
(cd "$src" && cargo "+$toolchain" build --locked --release "${bins[@]}")

stage="$build_root/cutex-stage-$platform"
rm -rf "${stage:?}"
mkdir -p "$stage"
cp "$src/target/release/cutex$exe" "$src/target/release/cutex-mcp$exe" "$stage/"
if [ "$platform" = darwin-arm64 ]; then
  for binary in "$stage/cutex" "$stage/cutex-mcp"; do
    lipo "$binary" -verify_arch arm64
    codesign --force --sign - "$binary"
    codesign --verify --strict "$binary"
  done
fi
if [ "$platform" = windows-x64 ]; then py=python; else py=python3; fi
# License files: the project's LICENSE and NOTICE, and the notices of every third-party crate compiled
# into the binaries (from Cargo.lock and the downloaded crate sources; no network, deterministic).
for f in LICENSE NOTICE; do
  [ -f "$src/$f" ] || { echo "the checkout has no $f" >&2; exit 1; }
  cp "$src/$f" "$stage/$f"
done
"$py" "$root/.github/ci/third_party_notices.py" --manifest-path "$(winpath "$src/Cargo.toml")" --target "$target" \
  --toolchain "$toolchain" --package cutex --title "cutex: third-party notices" \
  --intro "The cutex and cutex-mcp executables in this archive are licensed under the Apache License 2.0 (LICENSE; attributions in NOTICE) and are built from the third-party Rust crates below." \
  --out "$(winpath "$stage/THIRD_PARTY_NOTICES.md")"
chmod 0644 "$stage/LICENSE" "$stage/NOTICE" "$stage/THIRD_PARTY_NOTICES.md"
line="$("$stage/cutex$exe" --version)"
# 0.3.0 renamed the program in its own output (`tethys-une-core 0.3.0 (...)`); older sources print `cutex`.
expected_tail="$release ($release, ${commit:0:7})"
if [ "$line" != "tethys-une-core $expected_tail" ] && [ "$line" != "cutex $expected_tail" ]; then
  echo "expected 'tethys-une-core $expected_tail' (or 'cutex $expected_tail') from cutex --version, got '$line'" >&2
  exit 1
fi
echo "$line"

# The build's capability list (featureList of `cutex management schema export`, no daemon needed;
# host-dependent ones such as job-external are absent here). upgrade-manifest.py diffs it against the
# previous release's: a capability the previous release advertised must be in capabilities.removed,
# or cutex's post-update verification rolls the update back.
schema_dir="$build_root/cutex-schema-$platform"
rm -rf "${schema_dir:?}" "${build_root:?}/cutex-schema-home-$platform"
mkdir -p "$build_root/cutex-schema-home-$platform"
HOME="$build_root/cutex-schema-home-$platform" USERPROFILE="$(winpath "$build_root/cutex-schema-home-$platform")" \
  "$stage/cutex$exe" management schema export --out "$(winpath "$schema_dir")" > /dev/null
capabilities="$("$py" - "$(winpath "$schema_dir/index.json")" "$release" "$commit" <<'PY'
import json
import sys

path, version, commit = sys.argv[1:]
with open(path, encoding="utf-8") as stream:
    index = json.load(stream)
build = index["cutexBuild"]
expected = {"version": version, "release": version, "commit": commit}
if any(build.get(field) != value for field, value in expected.items()):
    sys.exit("management schema disagrees with the planned cutex version, release or commit")
print(json.dumps(sorted(index["capabilities"])))
PY
)"
[ "$capabilities" != "[]" ] || { echo "the schema export lists no capabilities" >&2; exit 1; }

# The launcher is staged here so the leak check covers it; the tar below names its files.
[ -z "$bootstrap" ] || cp "$src/target/release/cutex-bootstrap$exe" "$stage/$bootstrap"

# Leak check: no path of the checkout, cargo's home, the toolchain or the user's home in the binaries.
leaks=0
for f in "$stage"/*; do
  for p in $(for d in "$root" "$cargo_home" "$sysroot" "$HOME"; do winpath "$d"; echo; mixpath "$d"; echo; echo "$d"; done | sort -u); do
    [ -n "$p" ] && [ "$p" != / ] || continue
    if grep -qaF -- "$p" "$f"; then
      echo "::warning::$(basename "$f") contains the build path $p ($(grep -caF -- "$p" "$f") lines)"
      leaks=1
    fi
  done
done
if [ "$leaks" = 1 ] && [ "${LEAK_POLICY:-fail}" = fail ]; then
  echo "build paths found in the binaries (LEAK_POLICY=fail)" >&2
  exit 1
fi

name="cutex-$release-$platform.tar.gz"
tar -C "$stage" --format=ustar --owner=0 --group=0 --numeric-owner --mtime="@$mtime" -cf - "cutex$exe" "cutex-mcp$exe" LICENSE NOTICE THIRD_PARTY_NOTICES.md | gzip -n -9 > "$out/$name"
rustc_version="$(rustc "+$toolchain" --version)"
cat > "$out/BUILD-INFO-$platform.json" <<EOF
{
  "release": "$release",
  "version": "$release",
  "commit": "$commit",
  "channel": "release",
  "builtAt": "$CUTEX_BUILD_TIME",
  "platform": "$platform",
  "target": "$target",
  "rustc": "$rustc_version",
  "versionLine": "$line",
  "capabilities": $capabilities
}
EOF
if [ -n "$bootstrap" ]; then
  cp "$stage/$bootstrap" "$out/$bootstrap"
  (cd "$out" && sha256sum "$name" "$bootstrap" > "SHA256SUMS-$platform")
else
  (cd "$out" && sha256sum "$name" > "SHA256SUMS-$platform")
fi
echo "built $out/$name"
cat "$out/SHA256SUMS-$platform"
