"""Stage the original component packages for the 0.3.0 release manifest.

These components are not built in the release run (component-release-policy.json omits them):

- job-service 0.1.5: the archive and detached signature published with 0.2.10. Both are pinned.
- claude-runtime claude-r83: the original archives, pinned by SHA-256. They are never rebuilt
  from this tree (the public README differs from the bytes they were built from). Before the
  release run, the release lead publishes these exact bytes once under
  component-claude-runtime-claude-r83 with a detached signature made with the release key
  (RUNBOOK, 0.3.0 release order). The run then downloads them, checks the pinned SHA-256 and
  verifies the signature with the public key; the signature itself is not pinned because it
  does not exist before that first publication.
"""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys


# name, version, platform, source commit (None: this public run's commit), archive SHA-256,
# archive size (None: not pinned), signature SHA-256 (None: verified, not pinned), provenance
PACKAGES = [
    [
        "job-service",
        "0.1.5",
        "linux-x64",
        "e0b2cc368da41ce51ba9f08888f1abb461ad02c0",
        "03c3e4c7f28cb6bff5ddb8707673390a68aae3936b39318970c523efab52d200",
        778028,
        "cf35b2476ddd39020d13a93cd4357582c50baacd1e86c9acac9580eae99685cc",
        "original published archive and signature",
    ],
    [
        "claude-runtime",
        "claude-r83",
        "linux-x64",
        None,
        "6b013f1709f2e9799c0ea42bfade18ec86ec1e0ff91312d3fabcbdc67b5cf527",
        None,
        None,
        "original claude-r83 archive, pinned by SHA-256 and signed at its first publication",
    ],
    [
        "claude-runtime",
        "claude-r83",
        "windows-x64",
        None,
        "4551664a23faf5c7b1289e172aafbad5ffa5571142d082c910143c1973ed4e72",
        None,
        None,
        "original claude-r83 archive, pinned by SHA-256 and signed at its first publication",
    ],
]


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def fetch(output, key):
    output.mkdir()
    for name, version, platform, commit, digest, size, signature_digest, provenance in PACKAGES:
        tag = f"component-{name}-{version}"
        dest = output / f"{name}-{platform}"
        dest.mkdir()
        asset = dest / f"{tag}-{platform}.tar.gz"
        signature = asset.with_suffix(".gz.minisig")
        for path in (asset, signature):
            subprocess.run(
                ["gh", "release", "download", tag, "-R", "senxiu-official/tethys-une-core",
                 "-p", path.name, "-D", str(dest)],
                check=True,
            )
        if sha256(asset) != digest or (size is not None and asset.stat().st_size != size):
            raise ValueError(f"{asset.name} differs from the pinned original archive")
        if signature_digest is not None and sha256(signature) != signature_digest:
            raise ValueError(f"{signature.name} differs from the original publication")
        subprocess.run(
            ["minisign", "-V", "-q", "-p", str(key), "-m", str(asset), "-x", str(signature)],
            check=True,
        )
        stem = f"component-{name}-{platform}"
        (dest / f"BUILD-INFO-{stem}.json").write_text(json.dumps({
            "name": name, "version": version, "platform": platform,
            "commit": commit or os.environ["GITHUB_SHA"], "provenance": provenance,
        }) + "\n", encoding="utf-8")
        (dest / f"SHA256SUMS-{stem}").write_text(f"{digest}  {asset.name}\n", encoding="utf-8")


if __name__ == "__main__":
    fetch(Path(sys.argv[1]), Path(sys.argv[2]))
