#!/usr/bin/env python3
"""Download and verify release assets into a new Apple silicon installation directory."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import tarfile

PLATFORM = "darwin-arm64"
BINARIES = {
    "cutex": ("cutex", "cutex-mcp"),
    "native": ("codex", "codex-app-server", "codex-code-mode-host", "codex-exec-server"),
}
PUBLIC_KEY = "RWRH9INhAb2gACJAg/h5EBjbudos2LXj6K+5hRBEGeVLDKaKzE+FICmS"


def quarantine(path):
    key = "com.apple.quarantine"
    attributes = subprocess.run(["/usr/bin/xattr", str(path)], check=True, stdout=subprocess.PIPE)
    if key.encode() not in attributes.stdout.splitlines():
        return None
    value = subprocess.run(["/usr/bin/xattr", "-p", key, str(path)], check=True, stdout=subprocess.PIPE)
    return value.stdout.rstrip(b"\n").decode("utf-8", "backslashreplace")


def signed_file(name, base, downloads, fetch):
    path = downloads / name
    if fetch:
        for suffix in ("", ".minisig"):
            subprocess.run(["curl", "--proto", "=https", "--proto-redir", "=https",
                            "-fsSL", "--retry", "3", "-o", str(path) + suffix,
                            base + "/" + name + suffix], check=True)
    subprocess.run(["minisign", "-Vm", str(path), "-P", PUBLIC_KEY], check=True)
    return path


def unpack(artifact, record, destination, binaries):
    with artifact.open("rb") as stream:
        hasher = hashlib.sha256()
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            hasher.update(block)
        digest = hasher.hexdigest()
    if (artifact.name, artifact.stat().st_size, digest) != (record["name"], record["size"], record["sha256"]):
        raise ValueError("Archive differs from the signed manifest: " + artifact.name)
    with tarfile.open(artifact, "r:gz") as archive:
        names = set()
        for member in archive:
            if (not member.isfile() or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", member.name)
                    or member.name in names):
                raise ValueError("Unexpected release archive member: " + member.name)
            names.add(member.name)
        if not names.issuperset(binaries):
            raise ValueError("Missing executable in " + artifact.name)
    destination.mkdir(mode=0o700)
    subprocess.run(["/usr/bin/tar", "-xzf", str(artifact), "-C", str(destination)], check=True)
    attributes = {}
    for name in binaries:
        binary = destination / name
        subprocess.run(["lipo", str(binary), "-verify_arch", "arm64"], check=True)
        subprocess.run(["codesign", "--verify", "--strict", str(binary)], check=True)
        info = subprocess.run(["codesign", "-dv", "--verbose=4", str(binary)],
                              check=True, capture_output=True, text=True)
        if "Signature=adhoc" not in info.stderr.splitlines():
            raise ValueError("Expected ad-hoc code signature for " + name)
        attributes[name] = quarantine(binary)
    return {"sha256": digest, "archiveQuarantine": quarantine(artifact), "binaryQuarantine": attributes}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release")
    parser.add_argument("native")
    parser.add_argument("destination", type=Path, help="new private installation directory")
    parser.add_argument("--downloads", type=Path, help="verify existing signed downloads in place")
    args = parser.parse_args()
    if (platform.system(), platform.machine()) != ("Darwin", "arm64"):
        parser.error("requires an Apple silicon macOS process")
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", args.release) or not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+-r[0-9]+", args.native):
        parser.error("invalid release or native version")
    os.umask(0o077)
    root = args.destination.resolve()
    root.mkdir(mode=0o700)
    downloads = args.downloads.resolve() if args.downloads else root / "downloads"
    if not args.downloads:
        downloads.mkdir(mode=0o700)
    base = "https://github.com/senxiu-official/"
    backend = base + "tethys-une-core/releases/download/v" + args.release
    native = base + "cute-codex/releases/download/cute-codex-v" + args.native
    def get(name, url):
        return signed_file(name, url, downloads, args.downloads is None)
    manifest = json.loads(get("manifest.json", backend).read_bytes())
    if (manifest["schema"], manifest["channel"], manifest["cutex"]["release"], manifest["native"]["version"]) != (
            "cutex/release-manifest/v1", "release", args.release, args.native):
        raise ValueError("Unexpected signed manifest identity")
    receipt = {"release": args.release, "native": args.native, "platform": PLATFORM,
               "source": "existing-downloads" if args.downloads else "official-release"}
    for kind, version, url in (("cutex", args.release, backend), ("native", args.native, native)):
        artifact = get(f"{kind}-{version}-{PLATFORM}.tar.gz", url)
        receipt[kind + "Archive"] = unpack(artifact, manifest[kind]["artifacts"][PLATFORM], root / kind, BINARIES[kind])
    (root / "install-receipt.json").write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
