"""Vendor the runtime wheels of the Claude runtime for one platform and write a hash lock.

    python scripts/vendor_wheels.py --platform linux-x64|windows-x64|darwin-arm64 --out DIR
                                    [--requirements requirements-runtime.txt]

Writes DIR/wheels/*.whl and DIR/requirements.lock, which cutex installs with
    python -m pip install --no-index --find-links DIR/wheels --require-hashes -r DIR/requirements.lock
(components/claude-runtime/README.md). Used by build.sh (release archives) and by
`cutex component install claude-runtime --from-source` (source installs). Needs network (PyPI).

- Wheels only, for every supported CPython (SUPPORTED_PYTHONS) of the platform: a package with
  per-version wheels gets one hash per wheel, and a package only some versions need gets a
  `python_version` marker.
- claude-agent-sdk: default builds use the MIT SDK sdist and refuse bundled binaries. With the
  explicit `--bundle-claude-cli` legal-review flag, use Anthropic's platform wheel unchanged;
  it contains the version-matched official Claude Code CLI and its exact sha256 is pinned.
- The other wheels are third-party packages redistributed under their own licenses (each wheel
  carries its license in its .dist-info).
"""

from __future__ import annotations

import argparse
import email.parser
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

SUPPORTED_PYTHONS = ("3.11", "3.12", "3.13", "3.14")
PLATFORM_TAGS = {
    # cutex's Linux binaries target glibc 2.35 (Ubuntu 22.04); wheels up to manylinux_2_34.
    "linux-x64": ["manylinux2014_x86_64", "manylinux_2_17_x86_64", "manylinux_2_28_x86_64", "manylinux_2_34_x86_64"],
    "windows-x64": ["win_amd64"],
    # Apple silicon, macOS 11+ (pip also accepts the older and universal2 macOS tags these imply).
    "darwin-arm64": ["macosx_14_0_arm64"],
}
TARGET_ONLY = {
    # pip evaluates environment markers against the build host even with --platform. Keep the
    # platform split explicit and download a complete, pinned closure with --no-deps.
    "pywin32": {"windows-x64"},
}
SDK = "claude-agent-sdk"
SDK_BUILD_CONSTRAINTS = """hatchling==1.32.4
packaging==26.3
pathspec==1.1.1
pluggy==1.7.0
tomlkit==0.15.1
trove-classifiers==2026.9.21.13
"""
SDK_SDIST_SHA256 = {
    "0.2.201": "eee3a27687488bdb16ca7389dd6a0b0d7e8210b82da621275869ebd784bc40bc",
    "0.2.190": "1e703ec21e9d2890115dc07a002daff5068800fa6a86582293497d2e02b501c4",
    "0.2.188": "0937793651dcde582f83adf81f0e89a7209bcf2684b8a193326903fd1c743ffc",
    "0.2.187": "40558f133cb57286989521d6b4e89afb1fb9a853268d009716d35d7a9580ae21",
    "0.2.180": "1c0935c881a1b5232e6b6b894078ee79b315d75d449408af2202bddfa990a16c",
    "0.2.175": "cb4739bd91ace43b9a52810a6f1821b9043f1964a40e154b28f6c39c6700337c",
}
SOURCE_DATE_EPOCH = "1735689600"
# sha256 of Anthropic's platform wheels on PyPI. A new SDK pin needs all three wheels reviewed.
SDK_WHEEL_SHA256 = {
    ("0.2.201", "windows-x64"): "ab5bb9e7eb920cf832a5db84bc933d4778f094662ab3cb8e38aea7c9a92afa64",
    ("0.2.201", "linux-x64"): "38567255395cc1dff92cb2e82a2f804a892e650ba34984e47b4861159c100239",
    ("0.2.201", "darwin-arm64"): "2660d959973ae0fcaaee6dfbe37a8e204097c36bd18c5b8420edfa7ac5786f70",
    ("0.2.190", "windows-x64"): "0d40e1bb81156e71863d0e1ac4ab430836d898948b7ec0e55875d9c6eede8a72",
    ("0.2.190", "linux-x64"): "dcc13d12fa9e6eebe830bef1e880174933141cd878e0f7da5d260bb7eab8ef94",
    ("0.2.190", "darwin-arm64"): "fc47be7d01732dbdd59cc97f9131c6fa211496e2038d6c8b6217fdc9cca48f7b",
    ("0.2.188", "windows-x64"): "48de5deefa6b45f6e81c122db9adf221715f691419ead530b0dce87d78c78c9b",
    ("0.2.188", "linux-x64"): "00a6ee72f8d7eb3b027ba8883ecd32108106ecf46068cb632c4401be465c9364",
    ("0.2.188", "darwin-arm64"): "065ad1fca7275cea50b628f35ce4ebd96cf5d237c1b6a8db2fdc8796757da31e",
    ("0.2.187", "windows-x64"): "53e570a9b20849778cd5a8b8f53ca4881609e25e05a680da00bbc8eaf7e3ae55",
    ("0.2.187", "linux-x64"): "693132296d1ffca857b5d393e449fd138a89bd08024d9a3e519615ba4040d9c3",
    ("0.2.187", "darwin-arm64"): "83e3a0471f116e08f31dd2c60d5002ff3ea34943fb4cd72a0f57147d93cb97c2",
    ("0.2.180", "windows-x64"): "77c8186cf29c928bd424b5803caf4c69ac91ad00c058bddc86b7bb4e7893c551",
    ("0.2.180", "linux-x64"): "0e5237ce189ae316ffbdfbb205277ea9387222b9c3cb6668ce533335ce7c759d",
    ("0.2.180", "darwin-arm64"): "a4177b29a877f820abfd1b7862e61bcea14e1cd7f16c75fcee364b4d95f4c7c4",
    ("0.2.175", "windows-x64"): "6ba57680f57b340b007f0c735e747d7361373866c1966a104b7517e510140bde",
    ("0.2.175", "linux-x64"): "5f7401b9057face095334e0858ef98ed5b458c2a1852f63df515d5edd49c1ffd",
    ("0.2.175", "darwin-arm64"): "5f1fa909d9885a8af2992e1146c7d1cfc2947602d64f0d3ee0275e8465a9a7a9",
}
SDK_CLI_VERSION_METADATA = {
    "0.2.201": b"2.1.354 (Claude Code)",
    "0.2.190": b"2.1.337 (Claude Code)",
    "0.2.188": b"2.1.331 (Claude Code)",
    "0.2.187": b"2.1.330 (Claude Code)",
}
REQ = re.compile(r"^\s*([A-Za-z0-9][A-Za-z0-9._-]*)\s*==\s*([^\s;#]+)")


def canonical(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def pins(requirements: Path) -> dict[str, tuple[str, str]]:
    """canonical name -> (name as written, version)."""
    out = {}
    for line in requirements.read_text(encoding="utf-8").splitlines():
        m = REQ.match(line)
        if m:
            out[canonical(m.group(1))] = (m.group(1), m.group(2))
    return out


def wheel_name_version(path: Path) -> tuple[str, str]:
    parts = path.name[: -len(".whl")].split("-")
    return canonical(parts[0]), parts[1]


def pip(*args: str, env: dict | None = None) -> None:
    subprocess.run([sys.executable, "-m", "pip", "--disable-pip-version-check", "--no-input", *args],
                   check=True, env=env)


def build_sdk_wheel(version: str, sdist_sha256: str, out: Path, work: Path) -> Path:
    sdist_dir = work / "sdk-sdist"
    pip("download", "--no-deps", "--no-binary", SDK, f"{SDK}=={version}", "-d", str(sdist_dir))
    sdists = list(sdist_dir.iterdir())
    if len(sdists) != 1:
        raise SystemExit(f"expected one {SDK} sdist, got {[path.name for path in sdists]}")
    actual = sha256(sdists[0])
    if actual != sdist_sha256:
        raise SystemExit(f"{sdists[0].name}: sha256 {actual} is not the pinned {sdist_sha256}")
    constraints = work / "build-constraints.txt"
    constraints.write_text(SDK_BUILD_CONSTRAINTS, encoding="utf-8")
    env = dict(os.environ, PIP_CONSTRAINT=str(constraints), SOURCE_DATE_EPOCH=SOURCE_DATE_EPOCH)
    built = work / "sdk-wheel"
    pip("wheel", "--no-deps", "-w", str(built), str(sdists[0]), env=env)
    wheels = list(built.glob("*.whl"))
    if len(wheels) != 1 or not wheels[0].name.endswith("-py3-none-any.whl"):
        raise SystemExit(f"unexpected SDK build output {[path.name for path in wheels]}")
    with zipfile.ZipFile(wheels[0]) as bundle:
        bundled = [name for name in bundle.namelist() if "/_bundled/" in name and not name.endswith((".gitignore", "/"))]
    if bundled:
        raise SystemExit(f"the built SDK wheel contains bundled files {bundled}; refusing to vendor them")
    target = out / wheels[0].name
    shutil.copyfile(wheels[0], target)
    return target


def download_sdk_wheel(platform: str, version: str, expected_sha256: str, out: Path, work: Path) -> str | None:
    downloaded = work / "sdk-wheel"
    platform_args = [arg for tag in PLATFORM_TAGS[platform] for arg in ("--platform", tag)]
    pip("download", "--no-deps", "--only-binary=:all:", "--implementation", "cp",
        "--python-version", "3.13", "--abi", "none", *platform_args,
        f"{SDK}=={version}", "-d", str(downloaded))
    wheels = list(downloaded.glob("*.whl"))
    if len(wheels) != 1:
        raise SystemExit(f"expected one {SDK} wheel, got {[path.name for path in wheels]}")
    wheel = wheels[0]
    actual = sha256(wheel)
    if actual != expected_sha256:
        raise SystemExit(f"{wheel.name}: sha256 {actual} is not the pinned {expected_sha256}")
    expected_cli = "claude_agent_sdk/_bundled/claude.exe" if platform == "windows-x64" else "claude_agent_sdk/_bundled/claude"
    expected_members = [expected_cli]
    version_path = "claude_agent_sdk/_bundled/claude.version"
    version_metadata = SDK_CLI_VERSION_METADATA.get(version)
    if version_metadata is not None:
        expected_members.append(version_path)
    with zipfile.ZipFile(wheel) as bundle:
        bundled = [name for name in bundle.namelist() if "/_bundled/" in name and not name.endswith((".gitignore", "/"))]
        if sorted(bundled) != sorted(expected_members):
            raise SystemExit(f"{wheel.name}: expected {expected_members}, got {bundled}")
        cli_version = None
        if version_metadata is not None:
            if bundle.read(version_path).splitlines() != [version_metadata]:
                raise SystemExit(f"{wheel.name}: unexpected bundled Claude CLI version metadata")
            cli_version = version_metadata.decode("ascii").split(" ", 1)[0]
        if bundle.getinfo(expected_cli).file_size < 1_000_000:
            raise SystemExit(f"{wheel.name}: bundled Claude CLI is unexpectedly small")
        licenses = [name for name in bundle.namelist() if ".dist-info/licenses/" in name and not name.endswith("/")]
        if not licenses:
            raise SystemExit(f"{wheel.name}: the SDK wheel has no packaged license")
    target = out / wheel.name
    shutil.copyfile(wheel, target)
    return cli_version


def validate_wheel_closure(platform: str, wheels: Path, pinned: dict[str, tuple[str, str]]) -> None:
    """Prove every active Requires-Dist is present and satisfies the exact pin."""
    from pip._vendor.packaging.markers import default_environment
    from pip._vendor.packaging.requirements import Requirement

    metadata: dict[str, list[str]] = {}
    for wheel in sorted(wheels.glob("*.whl")):
        name, _ = wheel_name_version(wheel)
        if name in metadata:
            continue
        with zipfile.ZipFile(wheel) as bundle:
            candidates = [entry for entry in bundle.namelist() if entry.endswith(".dist-info/METADATA")]
            if len(candidates) != 1:
                raise SystemExit(f"{wheel.name}: expected one METADATA file, got {candidates}")
            message = email.parser.BytesParser().parsebytes(bundle.read(candidates[0]))
            metadata[name] = message.get_all("Requires-Dist", [])

    target = {
        "windows-x64": {"sys_platform": "win32", "os_name": "nt", "platform_system": "Windows", "platform_machine": "AMD64"},
        "linux-x64": {"sys_platform": "linux", "os_name": "posix", "platform_system": "Linux", "platform_machine": "x86_64"},
        "darwin-arm64": {"sys_platform": "darwin", "os_name": "posix", "platform_system": "Darwin", "platform_machine": "arm64"},
    }[platform]
    for py in SUPPORTED_PYTHONS:
        env = default_environment()
        env.update(target)
        env.update({"python_version": py, "python_full_version": f"{py}.0", "extra": ""})
        for parent, requirements in metadata.items():
            for text in requirements:
                requirement = Requirement(text)
                if requirement.marker is not None and not requirement.marker.evaluate(env):
                    continue
                child = canonical(requirement.name)
                if child not in pinned:
                    raise SystemExit(f"{parent}: active dependency {text!r} for {platform} Python {py} is not pinned")
                version = pinned[child][1]
                if requirement.specifier and not requirement.specifier.contains(version, prereleases=True):
                    raise SystemExit(f"{parent}: {text!r} rejects pinned {child}=={version}")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--platform", required=True, choices=sorted(PLATFORM_TAGS))
    ap.add_argument("--out", required=True, type=Path)
    ap.add_argument(
        "--bundle-claude-cli",
        action="store_true",
        help="include Anthropic's unmodified platform wheel and Claude Code binary after legal review",
    )
    here = Path(__file__).resolve().parents[1]
    ap.add_argument("--requirements", type=Path, default=here / "requirements-runtime.txt")
    args = ap.parse_args(argv)

    pinned = pins(args.requirements)
    if canonical(SDK) not in pinned:
        raise SystemExit(f"{args.requirements} does not pin {SDK}")
    sdk_version = pinned[canonical(SDK)][1]
    if args.bundle_claude_cli:
        sdk_hash = SDK_WHEEL_SHA256.get((sdk_version, args.platform))
        if sdk_hash is None:
            raise SystemExit(f"no reviewed wheel sha256 for {SDK} {sdk_version} on {args.platform}: add it to SDK_WHEEL_SHA256")
    elif sdk_version not in SDK_SDIST_SHA256:
        raise SystemExit(f"no reviewed sdist sha256 for {SDK} {sdk_version}: add it to SDK_SDIST_SHA256")
    wheels = args.out / "wheels"
    if wheels.exists():
        shutil.rmtree(wheels)
    wheels.mkdir(parents=True)
    with tempfile.TemporaryDirectory(prefix="claude-runtime-wheels-") as tmp:
        work = Path(tmp)
        others = work / "requirements-without-sdk.txt"
        others.write_text(
            "".join(
                f"{name}=={version}\n"
                for key, (name, version) in sorted(pinned.items())
                if key != canonical(SDK) and args.platform in TARGET_ONLY.get(key, {args.platform})
            ),
            encoding="utf-8",
        )
        # Per Python version: which packages that version needs (pip resolves markers like
        # `pywin32; sys_platform == 'win32'` for the target platform).
        needed: dict[str, set[str]] = {}
        for py in SUPPORTED_PYTHONS:
            dest = work / f"py{py}"
            abi = "cp" + py.replace(".", "")
            platform_args = [a for tag in PLATFORM_TAGS[args.platform] for a in ("--platform", tag)]
            pip("download", "--no-deps", "--only-binary=:all:", "--implementation", "cp", "--python-version", py,
                "--abi", abi, "--abi", "abi3", "--abi", "none", *platform_args,
                "-r", str(others), "-d", str(dest))
            for wheel in dest.glob("*.whl"):
                name, version = wheel_name_version(wheel)
                if name in pinned and pinned[name][1] != version:
                    raise SystemExit(f"{wheel.name}: pinned {pinned[name][1]}")
                needed.setdefault(py, set()).add(f"{name}=={version}")
                if not (wheels / wheel.name).exists():
                    shutil.copyfile(wheel, wheels / wheel.name)
        if args.bundle_claude_cli:
            cli_version = download_sdk_wheel(args.platform, sdk_version, sdk_hash, wheels, work)
            release = json.loads((here / "component.json").read_text(encoding="utf-8"))["version"]
            if not re.fullmatch(r"claude-r[0-9]+", release):
                raise SystemExit(f"unexpected Claude component release {release!r}")
            runtime_metadata = {"schema": "cutex/claude-cli-runtime/v1", "sdk": sdk_version, "bundled": True}
            revision = release.removeprefix("claude-")
            runtime_metadata["displayVersion"] = revision
            if cli_version is not None:
                runtime_metadata["cliVersion"] = cli_version
                runtime_metadata["displayVersion"] = f"{cli_version}-{revision}"
            (args.out / "claude-cli-runtime.json").write_text(
                json.dumps(runtime_metadata, indent=2) + "\n",
                encoding="utf-8",
            )
        else:
            build_sdk_wheel(sdk_version, SDK_SDIST_SHA256[sdk_version], wheels, work)
            (args.out / "claude-cli-runtime.json").unlink(missing_ok=True)

    hashes: dict[str, list[str]] = {}
    versions: dict[str, str] = {}
    for wheel in sorted(wheels.glob("*.whl")):
        name, version = wheel_name_version(wheel)
        if versions.setdefault(name, version) != version:
            raise SystemExit(f"two versions of {name} vendored")
        hashes.setdefault(name, []).append(sha256(wheel))
    validate_wheel_closure(args.platform, wheels, pinned)
    lines = [
        "# Generated by scripts/vendor_wheels.py: the Claude runtime's dependencies for "
        f"{args.platform}, vendored in wheels/.",
        f"# python-versions: {' '.join(SUPPORTED_PYTHONS)}",
        "# Install: python -m pip install --no-index --find-links wheels --require-hashes -r requirements.lock",
    ]
    for name in sorted(versions):
        spec = f"{name}=={versions[name]}"
        users = [py for py in SUPPORTED_PYTHONS if spec in needed.get(py, set())]
        marker = ""
        if name != canonical(SDK) and len(users) != len(SUPPORTED_PYTHONS):
            marker = " ; " + " or ".join(f'python_version == "{py}"' for py in users)
        hash_args = " ".join(f"--hash=sha256:{h}" for h in sorted(hashes[name]))
        lines.append(f"{spec}{marker} {hash_args}")
    (args.out / "requirements.lock").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"vendored {sum(len(h) for h in hashes.values())} wheels of {len(versions)} packages for {args.platform}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
