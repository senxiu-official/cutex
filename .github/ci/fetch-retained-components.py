"""Stage the original signed component packages for the 0.2.6 release manifest."""

import hashlib
import json
from pathlib import Path
import subprocess
import sys


PACKAGES = [
    ("job-service", "0.1.3", ("linux-x64",), "92777d49ef530717663595c6ffb7a4cdb104b8fb",
     "e763caa91b471f67fd033afa798483e333311fec052300f62eff41a6377afb35", 732138,
     ("4efc59f5795f71832ea7d9ddd89fd260a13aa5fbc75ab0aadf9f921dd3162b13",)),
    ('dsh-runtime', 'dsh-r6', ('linux-x64', 'windows-x64'), '64395275b3671389ffff8a759da91238d2fe0674', '5ea067ae3018dc13126f665f70fbf973d9da8264273f36193f776e9504d96396', 70194, ('d4a410855982964458d9eaff8f6e487b7984517eb89660ed42a01bc12c2c4ef4', 'aa3e3614fef9fe3ebc8aeb35f2c1193c8050ba28323aa485c2ba1f2dbf2b92a5')),
    ('kimi-runtime', 'kimi-r5', ('linux-x64', 'windows-x64'), '64395275b3671389ffff8a759da91238d2fe0674', 'cf65806067b805d977aff61df10c032a97dd25f3ccd4db8d6597ce5ad0394083', 47007, ('e56fb5e0ed661f0a47affb6db43d5a7bd46ff639d241898362fabadcdfb95a28', '9dded783b7c190a19fa53736047b4684cef263deded2fff8fd8f68c1fed2a860')),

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
