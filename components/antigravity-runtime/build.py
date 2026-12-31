"""Build the deterministic adapter from owned sources only."""
import gzip
import hashlib
import io
import json
from pathlib import Path
import subprocess
import sys
import tarfile

ROOT = Path(__file__).resolve().parent
SHARED = ("server", "runtime", "rpc", "history-reader", "redaction", "store",
          "projection", "toolItems", "delivery", "toolPermissions", "wire")


def build(platform, version, out):
    spec = json.loads((ROOT / "component.json").read_bytes())
    if version != spec["version"] or platform not in spec["platforms"]:
        raise ValueError("unknown Antigravity component version or platform")
    name = spec["name"]
    files = {item: ROOT / item for item in
             ("component.json", "LICENSE", "NOTICE", "src/server.mjs", "src/probe.mjs")}
    for module in SHARED:
        files[f"src/shared/{module}.mjs"] = ROOT.parent / "kimi-runtime" / "src" / f"{module}.mjs"
    out.mkdir(parents=True, exist_ok=True)
    # The release manifest uses the canonical name. The v1 index alias is
    # derived from these exact bytes during release preparation.
    archive = out / f"component-{name}-{version}-{platform}.tar.gz"
    with archive.open("wb") as raw, gzip.GzipFile(filename="", fileobj=raw, mode="wb", mtime=0) as gz:
        with tarfile.open(mode="w|", fileobj=gz, format=tarfile.USTAR_FORMAT) as tar:
            for relative, path in sorted(files.items()):
                contents = path.read_bytes().replace(b"\r\n", b"\n")
                item = tarfile.TarInfo(relative)
                item.size = len(contents)
                tar.addfile(item, io.BytesIO(contents))
    stem = f"component-{name}-{platform}"
    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    (out / f"SHA256SUMS-{stem}").write_bytes(f"{digest}  {archive.name}\n".encode())
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    info = dict(name=name, version=version, platform=platform, commit=commit)
    (out / f"BUILD-INFO-{stem}.json").write_bytes((json.dumps(info, sort_keys=True) + "\n").encode())


if __name__ == "__main__":
    build(sys.argv[1], sys.argv[2], Path(sys.argv[3]))
