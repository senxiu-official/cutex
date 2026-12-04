"""Prepare the five fixed signing inputs for the 0.2.7 manual Mac supplement."""
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tarfile
import tempfile
import urllib.request
import zipfile

BACKEND = "senxiu-official/cutex"
NATIVE = "senxiu-official/cute-codex"
SOURCE = "d101e05587f0db947c6d7cc7e60c4c5c37e16ef6"
BACKEND_SHA = "64395275b3671389ffff8a759da91238d2fe0674"
NATIVE_RUNS = {
    47217923377: ("43b7cb712a2f8fa9f4bed81f8eed59016c27b56e", 144652239201),
    47198579368: (SOURCE, 144583513888),
}
CORE_NAME = "cutex-0.2.7-darwin-arm64.tar.gz"
NATIVE_NAME = "native-0.172.0-r74-darwin-arm64.tar.gz"
CLAUDE_NAME = "component-claude-runtime-claude-r66-darwin-arm64.tar.gz"
CORE_SUM = "01a86c183f9a63b3e9363a99cbce69bb03e5abc5b3f9c8a436e36e9e2977fa0b"
NATIVE_SUM = "59d451b6e8d1726569da937fdbc0a939b8a86e4b278d0cf19bfec13b8b77840a"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def extend(previous, old_digest, name, checksum):
    require(hashlib.sha256(previous).hexdigest() == old_digest, "unexpected published checksum list")
    require(previous.endswith(b"\n") and name in (CORE_NAME, NATIVE_NAME), "invalid supplement")
    require(re.fullmatch("[0-9a-f]{64}", checksum), "invalid archive SHA-256")
    require(all(row.split()[1] != name.encode() for row in previous.splitlines()), "already listed")
    return previous + f"{checksum}  {name}\n".encode("ascii")


def github(repo, endpoint, output=subprocess.PIPE, *, binary=False):
    env = dict(os.environ, GH_TOKEN=os.environ["NATIVE_READ" if repo == NATIVE else "BACKEND_READ"])
    return subprocess.run(["gh", "api", "--method", "GET", *(["-H", "Accept: application/octet-stream"] if binary else []), f"repos/{repo}/{endpoint}"], env=env,
                          check=True, stdout=output).stdout


def metadata(repo, endpoint):
    return json.loads(github(repo, endpoint))


def verify_build(repo, run_id, workflow_sha, job_id, job_name):
    run = metadata(repo, f"actions/runs/{run_id}")
    workflow = ("cute-codex-build-binaries.yml" if repo == NATIVE else "build-binaries.yml")
    require((run["head_repository"]["full_name"], run["head_sha"], run["path"]) ==
            (repo, workflow_sha, ".github/workflows/" + workflow), "unexpected build provenance")
    job = metadata(repo, f"actions/jobs/{job_id}")
    require((job["run_id"], job["name"], job["conclusion"], job["run_attempt"]) ==
            (run_id, job_name, "success", run["run_attempt"]), "unexpected build job")


def fetch(repo, run_id, aid, artifact_name, member, expected, dest):
    artifact = metadata(repo, f"actions/artifacts/{aid}")
    require((artifact["workflow_run"]["id"], artifact["name"], artifact["expired"]) ==
            (run_id, artifact_name, False), "unexpected or expired artifact")
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "selected.zip"
        with path.open("wb") as stream:
            github(repo, f"actions/artifacts/{aid}/zip", stream)
        require("sha256:" + digest(path) == artifact["digest"], "artifact zip digest mismatch")
        with zipfile.ZipFile(path) as package:
            require(package.namelist().count(member) == 1, "missing or duplicate member")
            with package.open(member) as src, dest.open("xb") as dst:
                shutil.copyfileobj(src, dst)
    require(digest(dest) == expected, "unexpected member digest")
    return {"repository": repo, "run": run_id, "artifact": aid, "zipDigest": artifact["digest"],
            "name": member, "sha256": expected}


def collect_hosted(plan, native, tmp, records):
    run = plan["run"]
    workflow_sha, job = NATIVE_RUNS[run]
    verify_build(NATIVE, run, workflow_sha, job, "natives darwin-arm64")
    records.append(fetch(NATIVE, run, plan["artifactId"], "natives-darwin-arm64", NATIVE_NAME,
                         plan["archiveSha256"], native/NATIVE_NAME))
    symbols = "native-private-symbols.tar.gpg"
    records.append(fetch(NATIVE, run, plan["symbolsId"], "encrypted-native-private-symbols-darwin-arm64",
                         symbols, plan["cipherSha256"], tmp/symbols))
    log = github(NATIVE, f"actions/jobs/{job}/logs").decode()
    for exe, row in plan["pairs"].items():
        require(re.fullmatch(r"[0-9A-F]{8}(?:-[0-9A-F]{4}){3}-[0-9A-F]{12}", row["uuid"])
                and all(re.fullmatch("[a-f0-9]{64}", row[k]) for k in ("exeSha256","dwarfSha256")),
                "invalid UUID receipt")
        expected = " ".join([exe,row["uuid"],row["exeSha256"],row["dwarfSha256"]])
        require(any(line.endswith(" "+expected) for line in log.splitlines()), "missing job UUID receipt")
    require(set(plan["pairs"]) == {"codex","codex-app-server","codex-code-mode-host","codex-exec-server"},
            "incomplete UUID set")
    with tarfile.open(native/NATIVE_NAME) as tar:
        info = json.load(tar.extractfile("cute-codex-build.json"))
        require((info["commit"],info["version"],info["platform"],info["target"]) ==
                (SOURCE,"0.172.0-r74","darwin-arm64","aarch64-apple-darwin"), "wrong embedded build identity")
        for name,row in plan["pairs"].items():
            matches=[m for m in tar if m.name==name and m.isfile()]
            require(len(matches)==1,"missing executable")
            with tar.extractfile(matches[0]) as stream:
                require(hashlib.file_digest(stream,"sha256").hexdigest()==row["exeSha256"],"EXE mismatch")
    return {"hostedSource":SOURCE,"workflowSha":workflow_sha,"nativeJob":job}


def main():
    plan_path = Path(".github/ci/manual-mac-native-input.json")
    require(plan_path.is_file(), "missing reviewed Native run, artifact IDs, SHA-256 values and four UUID pairs")
    plan = json.loads(plan_path.read_bytes())
    mode = plan.get("provenance", "github-hosted")
    require(mode in ("github-hosted", "owner-mac-ssh"), "unknown provenance")
    records = []
    out = Path("manual-input")
    out.mkdir()
    for group, archive, aid, jid, job_name, artifact_name, checksum in (
        ("backend", CORE_NAME, 15717343703, 144224383704, "cutex darwin-arm64", "cutex-darwin-arm64", "3c379bbc3661d0de0bc451c1ebad9fcdc006550b7a0bdb54e7124d39eff25cf1"),
        ("claude", CLAUDE_NAME, 15715680463, 144224473792, "component claude-runtime darwin-arm64", "component-claude-runtime-darwin-arm64", "2fcfe364451591b1a99599a44bd5071405eadaf2a1ae7393a3fdeb1758899887"),
    ):
        verify_build(BACKEND, 47098103973, BACKEND_SHA, jid, job_name)
        folder = out / group
        folder.mkdir()
        records.append(fetch(BACKEND, 47098103973, aid, artifact_name, archive, checksum, folder/archive))
    native = out / "native"
    native.mkdir()
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        if mode == "owner-mac-ssh":
            from manual_mac_owner import collect_owner
            provenance = collect_owner(plan, native/NATIVE_NAME, tmp, metadata, github, records)
        else:
            provenance = collect_hosted(plan, native, tmp, records)
        for group,repo,tag,name,old in (("backend",BACKEND,"v0.2.7",CORE_NAME,CORE_SUM),
                                         ("native",NATIVE,"cute-codex-v0.172.0-r74",NATIVE_NAME,NATIVE_SUM)):
            for file in ("SHA256SUMS","SHA256SUMS.minisig"):
                with urllib.request.urlopen(f"https://github.com/{repo}/releases/download/{tag}/{file}",timeout=60) as response:
                    (tmp/file).write_bytes(response.read())
            subprocess.run(["minisign","-Vq","-p",".github/ci/cutex-release.pub","-m",str(tmp/"SHA256SUMS")],check=True)
            folder=out/group
            (folder/"SHA256SUMS").write_bytes(extend((tmp/"SHA256SUMS").read_bytes(),old,name,digest(folder/name)))
    Path("manual-provenance.json").write_text(json.dumps({**provenance,"pairs":plan["pairs"],"artifacts":records},indent=2)+"\n")


if __name__ == "__main__":
    main()
