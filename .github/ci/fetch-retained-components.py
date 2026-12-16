"""Stage the original signed component packages for the 0.2.10 release manifest."""

import hashlib
import json
from pathlib import Path
import subprocess
import sys


PACKAGES = [
    [
        "dsh-runtime",
        "dsh-r10",
        [
            "linux-x64"
        ],
        "e0b2cc368da41ce51ba9f08888f1abb461ad02c0",
        "4d4bca792e5087e385d6f6663ff4ed13f293bdccb108cb149a354a5805ca5450",
        73488,
        [
            "34eee91cf173f377a91b1e1682fcac1325736480d74bad994aecd14b1293550c"
        ]
    ],
    [
        "dsh-runtime",
        "dsh-r10",
        [
            "windows-x64"
        ],
        "e0b2cc368da41ce51ba9f08888f1abb461ad02c0",
        "4d4bca792e5087e385d6f6663ff4ed13f293bdccb108cb149a354a5805ca5450",
        73488,
        [
            "2f6ba54c4632a7f44fee1726ab3247c4c66e0d7a58b5045dbcb176f3bad718cb"
        ]
    ],
    [
        "job-service",
        "0.1.5",
        [
            "linux-x64"
        ],
        "e0b2cc368da41ce51ba9f08888f1abb461ad02c0",
        "03c3e4c7f28cb6bff5ddb8707673390a68aae3936b39318970c523efab52d200",
        778028,
        [
            "cf35b2476ddd39020d13a93cd4357582c50baacd1e86c9acac9580eae99685cc"
        ]
    ],
    [
        "kimi-runtime",
        "kimi-r14",
        [
            "linux-x64"
        ],
        "e0b2cc368da41ce51ba9f08888f1abb461ad02c0",
        "bc9589e807247b7df615176a023ea2aaec15bbc8fe3e4ef03d8ba229802d4ab7",
        55217,
        [
            "92eff948d01324ff18990322d981f17466480f9cf2ce0fa938c110ea0734a48d"
        ]
    ],
    [
        "kimi-runtime",
        "kimi-r14",
        [
            "windows-x64"
        ],
        "e0b2cc368da41ce51ba9f08888f1abb461ad02c0",
        "bc9589e807247b7df615176a023ea2aaec15bbc8fe3e4ef03d8ba229802d4ab7",
        55217,
        [
            "0f49234137806ff64747c28c6751bba3d4ff26aee7726f33aff1e893a58b862e"
        ]
    ]
]


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def fetch(output, key):
    output.mkdir()
    for name, version, platforms, release_commit, digest, size, signatures in PACKAGES:
        tag = f"component-{name}-{version}"
        for platform, signature_digest in zip(platforms, signatures, strict=True):
            dest = output / f"{name}-{platform}"
            dest.mkdir()
            asset = dest / f"{tag}-{platform}.tar.gz"
            signature = asset.with_suffix(".gz.minisig")
            for path in (asset, signature):
                subprocess.run(
                    ["gh", "release", "download", tag, "-R", "senxiu-official/cutex",
                     "-p", path.name, "-D", str(dest)],
                    check=True,
                )
            if asset.stat().st_size != size or sha256(asset) != digest or sha256(signature) != signature_digest:
                raise ValueError(f"{asset.name} or its signature differs from the original publication")
            subprocess.run(
                ["minisign", "-V", "-q", "-p", str(key), "-m", str(asset), "-x", str(signature)],
                check=True,
            )
            stem = f"component-{name}-{platform}"
            (dest / f"BUILD-INFO-{stem}.json").write_text(json.dumps({
                "name": name, "version": version, "platform": platform, "commit": release_commit,
                "provenance": "original published archive and signature",
            }) + "\n", encoding="utf-8")
            (dest / f"SHA256SUMS-{stem}").write_text(f"{digest}  {asset.name}\n", encoding="utf-8")


if __name__ == "__main__":
    fetch(Path(sys.argv[1]), Path(sys.argv[2]))
