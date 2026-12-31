"""Check the desktop runtime set before signing and after signature verification.

The input manifest is generated locally or already verified by sign-and-upload.
An index is fetched only for missing components. Never accept a local unsigned
index or let a channel mask a broken platform entry in the manifest.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
from urllib.request import urlopen

PLATFORMS = ("windows-x64", "linux-x64")
# Mirror the desktop RuntimeCards list independently of the build/omit matrix.
COMPONENTS = ("claude-runtime", "dsh-runtime", "kimi-runtime", "antigravity-runtime")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def check_adapter(name, version):
    if name == "antigravity-runtime":
        match = re.fullmatch(r"antigravity-r([1-9][0-9]*)", version or "")
        require(match and int(match[1]) >= 11, "Gemini requires antigravity-r11 or later")


def check_index_names(index):
    for row in index["components"]:
        for release in row["releases"]:
            for asset in release["platforms"].values():
                name = asset["name"]
                signature = asset["signatureName"]
                require(re.fullmatch(r"[A-Za-z0-9._-]{1,56}", name)
                        and signature == name + ".minisig" and len(signature) <= 64,
                        "asset or signature name exceeds the public v1 limits")


def check_runtime_coverage(manifest, load_index, verify_asset, readback=False):
    native = manifest.get("native", {}).get("artifacts", {})
    for platform in PLATFORMS:
        require(native.get(platform), f"missing Codex native for {platform}")
        if readback:
            verify_asset(native[platform]["tag"], native[platform])
    components = manifest.get("components", {})
    index = None
    for name in COMPONENTS:
        if name in components:
            check_adapter(name, components[name].get("version"))
            for platform in PLATFORMS:
                require(components[name]["artifacts"].get(platform), f"missing {name} for {platform}")
                asset = components[name]["artifacts"][platform]
                if readback:
                    verify_asset(asset["tag"], asset)
                if name == "antigravity-runtime" and components[name]["version"] == "antigravity-r11":
                    alias = f"component-antigravity-r11-{platform}.tar.gz"
                    require(asset["name"] == f"component-antigravity-runtime-antigravity-r11-{platform}.tar.gz"
                            and asset["tag"] == "component-antigravity-runtime-antigravity-r11",
                            "Gemini requires the canonical name and immutable tag")
                    if readback:
                        verify_asset(asset["tag"], {**asset, "name": alias})
            continue
        if index is None:
            index = load_index()
            check_index_names(index)
            require(index.get("schema") == "cutex/components-index/v1" and
                    index.get("channel") in ("private-r269", "public-stable") and
                    type(index.get("sequence")) is int and index["sequence"] >= 5,
                    "invalid public component channel")
        rows = [row for row in index["components"] if row["name"] == name]
        require(len(rows) == 1, f"missing or ambiguous {name} in release and index")
        row = rows[0]
        version = row["recommended"]
        require(isinstance(version, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", version),
                f"missing or invalid {name} recommendation")
        releases = [r for r in row["releases"] if r["version"] == version]
        require(len(releases) == 1 and releases[0]["yanked"] is False, f"{name} recommendation unavailable")
        release = releases[0]
        check_adapter(name, version)
        if name == "antigravity-runtime":
            require("runtime-setup-antigravity-v1" in release["compatible"]["allCapabilities"],
                    "Gemini requires a compatible runtime setup host")
        tag = f"component-{name}-{version}"
        require(release["assetTag"] == tag, f"incorrect tag for {name}")
        for platform in PLATFORMS:
            asset = release["platforms"].get(platform)
            require(asset, f"missing {name} for {platform} in index")
            filename = asset["name"]
            require(re.fullmatch(r"component-[A-Za-z0-9._-]+-" + platform + r"\.tar\.gz", filename)
                    and asset["signatureName"] == filename + ".minisig"
                    and re.fullmatch(r"[a-f0-9]{64}", asset["sha256"])
                    and type(asset["size"]) is int and 0 < asset["size"] <= 4 << 30,
                    f"invalid {name} asset for {platform}")
            verify_asset(tag, asset)
            if name == "antigravity-runtime" and version == "antigravity-r11":
                require(filename == f"component-{version}-{platform}.tar.gz", "wrong v1 alias")
                canonical = f"component-{name}-{version}-{platform}.tar.gz"
                verify_asset(tag, {**asset, "name": canonical, "signatureName": canonical + ".minisig"})
        print(f"{name} supplied by index #{index['sequence']} ({version})")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--public-key", type=Path, required=True)
    parser.add_argument("--readback", metavar="TAG", help="verify the anonymous public release before channel update")
    parser.add_argument("--repo", default="senxiu-official/tethys-une-core",
                        help="OWNER/NAME read back anonymously (default: the official backend repository)")
    args = parser.parse_args()
    require(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]*/[A-Za-z0-9._-]+", args.repo), "invalid repository")

    with TemporaryDirectory() as tmp:
        def fetch(tag, filename, limit=1 << 20):
            for part in (tag, filename):
                require(re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}", part), "invalid release asset")
            out = Path(tmp) / tag
            out.mkdir(exist_ok=True)
            path = out / filename
            for name, size in [(filename, limit), (filename + ".minisig", 16384)]:
                url = f"https://github.com/{args.repo}/releases/download/{tag}/{name}"
                with urlopen(url, timeout=90) as response, (out / name).open("wb") as stream:
                    require(response.url.startswith("https://"), "unexpected public release redirect")
                    for block in iter(lambda: response.read(1024 * 1024), b""):
                        size -= len(block)
                        require(size >= 0, "oversized public release asset")
                        stream.write(block)
            subprocess.run(["minisign", "-V", "-q", "-p", str(args.public_key),
                            "-m", str(path), "-x", str(path) + ".minisig"], check=True)
            return path

        def load_index():
            return json.loads(fetch("channel-components", "index.json").read_bytes())

        def verify_asset(tag, asset):
            require(type(asset["size"]) is int and 0 < asset["size"] <= 4 << 30, "invalid asset size")
            path = fetch(tag, asset["name"], asset["size"])
            with path.open("rb") as stream:
                digest = hashlib.sha256()
                for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(chunk)
            require(path.stat().st_size == asset["size"] and digest.hexdigest() == asset["sha256"],
                    f"{path.name} differs from signed index")

        raw = args.manifest.read_bytes()
        if args.readback:
            published = fetch(args.readback, "manifest.json")
            require(published.read_bytes() == raw, "published manifest differs from the signed candidate")
        check_runtime_coverage(json.loads(raw), load_index, verify_asset, bool(args.readback))


if __name__ == "__main__":
    main()
