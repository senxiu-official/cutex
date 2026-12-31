"""Read-only rehearsal of the 0.3.1 release graph (0.3.0 was never published; 0.3.1 is the bridge). See channel_rehearsal.md."""
import argparse
import base64
from datetime import datetime
import hashlib
import json
from pathlib import Path
import re
import stat
import zlib
import subprocess
import tarfile
import zipfile

BRIDGE, NEXT = "0.3.1", "0.3.2"
CORE = ("cutex", "tethys-une-core")
DESKTOP = ("cutex-desktop", "tethys-une")
BOOT = ("linux-x64", "windows-x64")
PLATFORMS = (*BOOT, "macos-arm64", "macos-x64")
FONT = {"size": 87_826_432, "sha256": "82a82dbd3bf406d7701b6475ea766ec8414d9650e3b4c3e4fd495341a57c1596"}
MIB = 1 << 20
MAX = 4096 * MIB


def require(ok, why):
    if not ok:
        raise ValueError(why)


def unique(pairs):
    out = {}
    for key, value in pairs:
        require(key not in out, f"duplicate {key}")
        out[key] = value
    return out


def decode(raw):
    return json.loads(raw.decode("utf-8"), object_pairs_hook=unique)


def positive(n):
    require(type(n) is int and n > 0, "expected positive integer")
    return n


def label(s, limit=64):
    require(len(s) <= limit and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", s), "invalid label")
    return s


def version(s):
    require(re.fullmatch(r"(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)", s), "expected stable version")
    return tuple(map(int, s.split(".")))


def digest(s):
    require(re.fullmatch("[0-9a-f]{64}", s), "invalid SHA-256")
    return s


def verify(path, sig, keys, desktop):
    """Use system minisign in verification mode only. Return the verified key ID."""
    require(isinstance(keys, list) and len(sig.read_bytes().splitlines()) == 4,
            "invalid keyring or signature envelope")
    for key in keys:
        raw = base64.b64decode(key, validate=True)
        require(len(raw) == 42 and raw[:2] == b"Ed", "invalid public key")
        cmd = ["/usr/bin/minisign", "-V", "-Q", *(["-H"] if desktop else []),
               "-P", key, "-m", str(path), "-x", str(sig)]
        result = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True, check=False)
        if result.returncode == 0:
            if desktop:
                fields = result.stdout.decode().rstrip("\r\n").split("\t")
                require([f for f in fields if f.startswith("file:")] == ["file:" + path.name],
                        "trusted comment filename mismatch")
            return raw[2:10][::-1].hex().upper()
    raise ValueError(f"minisign verification failed for {path.name}")


def members(path, top="", external=None):
    """Inventory regular files only. Never extract or run release contents."""
    files, seen = set(), set()
    found = False

    def visit(name, regular):
        name = name.removeprefix("./").rstrip("/")
        if name in ("", "."):
            return ""
        require("\\" not in name and not {"", "..", "."}.intersection(name.split("/")),
                f"unsafe archive member in {path.name}")
        require(not top or name == top or name.startswith(top + "/"), f"wrong archive root in {path.name}")
        require(name not in seen, f"duplicate archive member {name}")
        seen.add(name)
        if regular:
            files.add(name)
        return name

    if path.name.endswith(".zip"):
        with zipfile.ZipFile(path) as z:
            for info in z.infolist():
                mode = stat.S_IFMT(info.external_attr >> 16)
                visit(info.filename, not info.is_dir() and mode in (0, stat.S_IFREG) and info.file_size)
    else:
        with tarfile.open(path, "r:gz" if path.name.endswith(".gz") else "r:") as tar:
            for info in tar:
                name = visit(info.name, info.isfile() and info.size)
                if external is not None and name == "external-runtime.json":
                    require(info.isfile() and info.size <= MIB, "invalid external-runtime.json")
                    raw = tar.extractfile(info).read()
                    require(hashlib.sha256(raw).hexdigest() == external["externalRuntimeSha256"]
                            and decode(raw) == external["externalRuntime"], "external runtime mismatch")
                    found = True
    require(external is None or found, "missing external-runtime.json")
    return files


def url(repo, rel):
    slug = f"senxiu-official/{repo}"
    if rel == "latest.json":
        return f"https://api.github.com/repos/{slug}/releases/latest"
    if rel.startswith("release/"):
        return f"https://raw.githubusercontent.com/{slug}/{rel}"
    if rel.startswith("history/"):
        return None  # locally archived signed index, no live URL
    return f"https://github.com/{slug}/releases/download/{rel}"


def receipt(row, records):
    r = records[row["url"]]
    require(r["status"] == 200 and r["sha256"] == row["sha256"], "cold response status or hash")
    hops = r["redirectOrigins"]
    require(isinstance(hops, list) and len(hops) <= 5 and all(
        host in ("https://github.com", "https://objects.githubusercontent.com",
                 "https://release-assets.githubusercontent.com")
        for host in hops), "bad download redirects")
    if row["path"] in ("latest.json", "release/docs/known-issues.json"):
        require(not hops, "API/raw redirect")
        require(r["etag"] and r["ifNoneMatch"] == r["etag"] and r["recheck"] == 304
                and r["cachedSha256"] == row["sha256"], "ETag mismatch")


class Repo:
    def __init__(self, root, name, keys, records):
        self.root, self.name, self.keys = root / name, name, keys
        self.desktop = name in DESKTOP
        self.records, self.rows, self.identities = records, {}, {}
        self.current = name
        self.steps = []
        self.routes = {}
        require(self.root.is_dir() and not self.root.is_symlink(), f"invalid snapshot {name}")

    def read(self, rel, parent, *, signed=False, sha=None, size=None, cap=MAX,
             platform=None, shared=True):
        self.current = f"{self.name}/{rel}"
        path = self.root
        for part in rel.split("/"):
            path /= label(part, 200)
            require(not path.is_symlink(), "linked snapshot path")
        if rel not in self.rows:
            info = path.stat()
            require(stat.S_ISREG(info.st_mode) and 0 < info.st_size <= cap, "invalid file or size")
            with path.open("rb") as f:
                checksum = hashlib.file_digest(f, "sha256").hexdigest()
            row = dict(repo=self.name, path=rel, url=url(self.name, rel), size=info.st_size,
                       sha256=checksum, parents=[], shared=shared)
            if self.records is not None and row["url"]:
                receipt(row, self.records)
            self.rows[rel] = row
        row = self.rows[rel]
        row["shared"] |= shared
        row["parents"].append(dict(source=parent, platform=platform))
        require(row["size"] <= cap and (size is None or row["size"] == positive(size)), "size mismatch")
        require(sha is None or row["sha256"] == digest(sha), "SHA-256 mismatch")
        if signed and "keyId" not in row:
            sidecar = rel + ".minisig"
            sig = self.read(sidecar, rel, cap=4096,
                            platform=platform, shared=shared)
            self.current = f"{self.name}/{rel}"
            row.update(signature=sidecar, keyId=verify(path, sig, self.keys, self.desktop))
        return path

    def document(self, rel, parent, **options):
        return decode(self.read(rel, parent, **options).read_bytes())

    def identity(self, name, ver, platform, sha):
        key = (name, ver, platform)
        require(self.identities.setdefault(key, sha) == sha, f"repacked {key}")

    def asset(self, parent, tag, asset, platform, identity):
        if asset.get("tag") is not None:
            label(asset["tag"])
        require(tag not in ("history", "release"), "reserved snapshot directory as tag")
        name = label(asset["name"])
        require(name.endswith(".tar.gz"), "expected tar.gz")
        rel = f"{label(tag)}/{name}"
        self.identity(*identity, platform, digest(asset["sha256"]))
        return self.read(rel, parent, signed=True, sha=asset["sha256"],
                         size=positive(asset["size"]), platform=platform)

    def mirror(self, rel, new):
        for suffix in ("", ".minisig"):
            self.read(new + suffix, rel + suffix, sha=self.rows[rel + suffix]["sha256"])
        self.rows[new].update(signature=new + ".minisig", keyId=self.rows[rel]["keyId"], identicalTo=rel)

    def indexes(self, pins, current, field, *, shared=False):
        # History is evidence, never a fallback for a missing current endpoint.
        previous = 0
        require(isinstance(pins, list) and pins, f"missing pins for {current}")
        for i, sha in enumerate(pins):
            last = i == len(pins) - 1
            rel = current if last else f"history/{digest(sha)}/{current.split('/')[-1]}"
            data = self.document(rel, "plan", signed=True, sha=digest(sha),
                                 cap=MIB if self.desktop else 4 * MIB, shared=last and shared)
            seq = positive(data[field])
            require(seq > previous, f"index rollback or same-sequence conflict in {rel}")
            self.rows[rel].update(sequence=seq, channel=data.get("channel", current))
            previous = seq
            yield rel, data

    def components(self, pins, shared):
        stable = False
        for parent, index in self.indexes(pins, "channel-components/index.json", "sequence", shared=shared):
            legacy = parent.startswith("history/") and index["channel"] == "private-r269"
            require(index["schema"] == "cutex/components-index/v1"
                    and (index["channel"] == "public-stable" or legacy and not stable)
                    and index["components"], "invalid public component index")
            stable = not legacy
            require(index["publishedAt"].endswith("Z") and index["sequence"] <= 2**53 - 1,
                    "invalid index timestamp or sequence")
            datetime.fromisoformat(index["publishedAt"])
            names = set()
            for item in index["components"]:
                name = label(item["name"])
                require(name not in names and item["releases"], "duplicate or empty component")
                names.add(name)
                versions = {}
                for release in item["releases"]:
                    ver = label(release["version"])
                    require(ver not in versions and release["platforms"], "duplicate or empty version")
                    require(type(release["yanked"]) is bool and (release["yankReason"] is None
                            or isinstance(release["yankReason"], str)), "invalid withdrawal")
                    versions[ver] = release["yanked"]
                    caps = release["compatible"]["allCapabilities"]
                    require(isinstance(caps, list) and len({label(c) for c in caps}) == len(caps),
                            "invalid capabilities")
                    ext = release["externalRuntime"]
                    if release["payload"] == "adapter-v1":
                        require(ext["name"] == name and ext["version"] == ver and ext["payload"] == "adapter-v1",
                                "adapter identity")
                        digest(release["externalRuntimeSha256"])
                    else:
                        require(release["payload"] == "bundled-v1" and ext is None
                                and release["externalRuntimeSha256"] is None, "invalid payload")
                    for platform, a in release["platforms"].items():
                        require(a["signatureName"] == a["name"] + ".minisig", "signatureName mismatch")
                        label(a["signatureName"])
                        path = self.asset(parent, release["assetTag"], a, label(platform), (name, ver))
                        if ext is not None:
                            members(path, external=release)
                rec = item["recommended"]
                require(rec is None or versions.get(rec) is False, "invalid recommendation")

    def backend(self, releases, pins, target, advancing):
        pointer = "channel-release/channel.json"
        head = self.document(pointer, "release", signed=True, cap=MIB, shared=not advancing)
        require(head["schema"] == "cutex/channel/v1" and head["channel"] in ("release", "stable")
                and head["release"] == target, "wrong channel or bridge bypass")
        self.rows[pointer].update(channel=head["channel"], sequence=positive(head["sequence"]))
        last, seq = None, 0
        floors, one_way = {}, {}
        for pin in releases:
            v = pin["version"]
            if v == NEXT and target == BRIDGE:
                continue
            tag = "cutex-" + v
            rel = tag + "/manifest.json"
            manifest = self.document(rel, pointer if v == target else "plan", signed=True,
                                     sha=digest(pin["manifestSha256"]), cap=MIB)
            core = manifest["cutex"]
            require(manifest["schema"] == "cutex/release-manifest/v1"
                    and manifest["channel"] in ("release", "stable")
                    and manifest["mode"] in ("reload", "full") and core["release"] == v,
                    "wrong manifest identity")
            require(re.fullmatch("[0-9a-f]{40}", pin["commit"]) and core["commit"] == pin["commit"],
                    "wrong commit")
            require(positive(manifest["sequence"]) > seq and manifest["sequence"] == positive(pin["sequence"]),
                    "release rollback or sequence mismatch")
            seq = manifest["sequence"]
            self.rows[rel].update(channel=manifest["channel"], sequence=seq, commit=core["commit"])
            if v == target:
                require(seq == head["sequence"] and head["manifestSha256"] == pin["manifestSha256"],
                        "pointer does not bind manifest")
                # stage::fetch_manifest compares parsed.tag() with the requested tag.
                if head.get("tag") is not None:
                    require(label(head["tag"]) == tag, f"pointer tag must be {tag}")
            floors[v] = core.get("upgradeFloor")
            one_way[v] = []
            if last:
                floor = floors[v]
                require(floor is None or version(last) >= version(floor), f"upgradeFloor {last} -> {v}")
                migration_ids = set()
                for migration in core.get("migrations", []):
                    ident = label(migration["id"])
                    require(ident not in migration_ids, "duplicate migration")
                    migration_ids.add(ident)
                    require(migration["class"] in ("one-way", "rollback-safe", "reload-safe"),
                            "invalid migration class")
                    since = version(migration["since"])
                    if migration["class"] == "one-way" and since <= version(v):
                        require(since <= version(last), "one-way migration")
                        one_way[v].append(since)
                self.steps.append([last, v])
            last = v
            expected = set(pin["platforms"])
            require(expected and len(expected) == len(pin["platforms"])
                    and expected == set(core["artifacts"]), "program platform set")
            if v in (BRIDGE, NEXT):
                require(expected.issuperset(BOOT), "missing required platform")
                caps = self.document(tag + "/capabilities.json", rel, signed=True,
                                     sha=digest(pin["capabilitiesSha256"]), cap=MIB)
                require(set(caps) >= expected and all(isinstance(caps[p], list) for p in expected),
                        "capabilities platforms")
                self.mirror(rel, f"v{v}/manifest.json")
            for platform, a in core["artifacts"].items():
                label(platform)
                exe = ".exe" if platform.startswith("windows-") else ""
                path = self.asset(rel, a.get("tag") or tag, a, platform, ("program", v))
                prog = "tethys-une-core" if v == NEXT else "cutex"
                files = members(path)
                candidates = {x for x in files if x.lower().removesuffix(".exe") in
                              (*CORE, "cutex-mcp", CORE[1] + "-mcp")}
                require(candidates == {prog + exe, "cutex-mcp" + exe}, "wrong or mixed program pair")
                if v in (BRIDGE, NEXT):
                    require(path.name == f"{prog}-{v}-{platform}.tar.gz", "program archive name")
                    self.mirror(f"{path.parent.name}/{path.name}", f"v{v}/{path.name}")
            boots = pin["bootstrap"]
            require(set(boots) <= set(BOOT) & expected, "unsupported bootstrap platform")
            if v == BRIDGE:
                require(set(boots) == set(BOOT), "missing bridge bootstrap")
            if set(boots) != set(BOOT) & expected:
                require(pin.get("bootstrapException"), "unexplained bootstrap omission")
            for platform, sha in boots.items():
                name = f"cutex-bootstrap-{platform}" + (".exe" if platform == "windows-x64" else "")
                self.read(f"{tag}/{name}", rel, signed=True, sha=digest(sha), platform=platform)
                if v == BRIDGE:
                    self.mirror(f"{tag}/{name}", f"v{v}/{name}")
            if v in (BRIDGE, NEXT):
                sums = self.checksums(f"v{v}")
                required = {"manifest.json"} | {a["name"] for a in core["artifacts"].values()}
                require(required <= sums.keys(), "missing human checksums")
                for name, sha in sums.items():
                    if name.startswith(("cutex-", "tethys-une-core-")) and name.endswith(".tar.gz"):
                        require(name in required, "unexpected backend package")
                    self.read(f"v{v}/{label(name)}", f"v{v}/SHA256SUMS", sha=sha, signed=True)
            native = manifest.get("native")
            require(native or v not in (BRIDGE, NEXT), "missing Native")
            if native:
                ver = label(native["version"])
                require(isinstance(native["commit"], str) and native["commit"], "missing Native commit")
                require(set(native["artifacts"]) >= expected, "missing Native platform")
                for platform, a in native["artifacts"].items():
                    exe = ".exe" if label(platform).startswith("windows-") else ""
                    path = self.asset(rel, a.get("tag") or tag, a, platform, ("native", ver))
                    require({"codex-app-server" + exe, "codex-code-mode-host" + exe,
                             "codex_app_server_protocol.schemas.json"} <= members(path), "Native root")
            parts = manifest.get("components", {}).copy()
            legacy = manifest.get("claudeRuntime")
            if legacy:
                parts.setdefault("claude-runtime", dict(version=legacy["name"], artifacts=legacy.get("artifacts", {})))
            for name, part in parts.items():
                ver = label(part["version"])
                for platform, a in part.get("artifacts", {}).items():
                    t = a.get("tag") or f"component-{label(name)}-{ver}"
                    self.asset(rel, t, a, label(platform), (name, ver))
        # A predecessor below the bridge floor needs an explicit intermediate install.
        # Do not claim that its automatic channel check can follow those hops.
        for start in floors:
            route = [start]
            while route[-1] != target:
                v = route[-1]
                stop = NEXT if v == BRIDGE else BRIDGE
                route.append(max((dest for dest, floor in floors.items()
                                  if version(v) < version(dest) <= version(stop)
                                  and (floor is None or version(v) >= version(floor))), key=version))
                require(all(since <= version(v) for since in one_way[route[-1]]), "one-way migration")
            self.routes[start] = route
        self.components(pins, not advancing)

    def auxiliary(self, pins):
        for tag, filename, counter, group in (
                ("modules-release", "modules.json", "serial", "packs"),
                ("portrait-collections", "portraits.json", "sequence", "collections")):
            for parent, doc in self.indexes(pins[group], f"{tag}/{filename}", counter):
                require(doc["schema"] == 1 and isinstance(doc[group], list), "invalid auxiliary index")
                seen = set()
                for item in doc[group]:
                    a = item["archive"]
                    key = item["id"] if group == "packs" else item["theme"]
                    name = f"{label(key)}-{item['version']}.tar.gz"
                    unique_id = name if group == "packs" else key
                    require(unique_id not in seen, "duplicate index entry")
                    seen.add(unique_id)
                    require(a["name" if group == "packs" else "path"] == name, "archive name")
                    # Absolute URLs are signed. Do not rewrite the repo, tag or host.
                    rel = a["url"].removeprefix(url(self.name, ""))
                    require(rel.count("/") == 1 and rel.split("/")[0] not in ("history", "release")
                            and rel.endswith("/" + name)
                            and a["url"] == url(self.name, rel), "foreign auxiliary URL")
                    self.identity(group, name, "all", digest(a["sha256"]))
                    self.read(rel, parent, sha=a["sha256"], size=positive(a["size"]),
                              cap=(16 if group == "packs" else 12) * MIB)
        tag = "desktop-appearance-v1"
        require(pins["appearance"], "missing appearance proofs")
        for sha in pins["appearance"]:
            rel = f"{tag}/appearance-{digest(sha)}.json"
            doc = self.document(rel, "plan", sha=sha, signed=True, cap=MIB)
            require(doc["schema"] == 1 and doc["assets"], "invalid appearance proof")
            for asset in doc["assets"]:
                a = asset["archive"]
                require(a["path"] == f"{label(asset['id'])}-{digest(a['sha256'])}.tar.gz", "appearance name")
                self.read(f"{tag}/{a['path']}", rel, sha=a["sha256"], size=positive(a["size"]), cap=8 * MIB)
        font = self.read("fonts-zh-1/cutex-fonts-zh-1.tar", "fontCatalog", sha=FONT["sha256"], size=FONT["size"])
        require(any(f.startswith("cutex-fonts-zh-1/fonts/") for f in members(font, "cutex-fonts-zh-1")),
                "font archive layout")

    def checksums(self, tag, sha=None):
        path = self.read(f"{tag}/SHA256SUMS", "plan", signed=True, sha=sha, cap=65536)
        sums = {}
        for line in path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            match = re.fullmatch(r"([a-fA-F0-9]{64}) [ *]([^/\\\s]+)", line)
            require(match and match[2] not in sums, "bad or duplicate SHA256SUMS")
            sums[match[2]] = match[1].lower()
        return sums

    def desktop_release(self, v, sums_hash, latest):
        tag = "v" + v
        parent = f"{tag}/SHA256SUMS"
        sums = self.checksums(tag, digest(sums_hash))
        prefix = "tethys-une" if v == NEXT else "cutex-desktop"
        exe = "tethys-une" if v == NEXT else "cutex"
        mac = "TethysUNE" if v == NEXT else "Cutex"
        expected = set()
        for platform in PLATFORMS:
            top = f"{prefix}-{v}-{platform}"
            name = top + (".tar.gz" if platform == "linux-x64" else ".zip")
            expected.add(name)
            path = self.read(f"{tag}/{name}", parent, sha=sums[name], platform=platform,
                             signed=True, cap=1024 * MIB)
            files = members(path, top)
            if platform.startswith("macos"):
                binary = f"{mac}.app/Contents/MacOS/{mac}"
                choices = [f"{x}.app/Contents/MacOS/{x}" for x in ("Cutex", "TethysUNE")]
            else:
                suffix = ".exe" if platform == "windows-x64" else ""
                binary = exe + suffix
                choices = [x + suffix for x in ("cutex", "tethys-une")]
            require({f"{top}/{x}" for x in choices} & files == {f"{top}/{binary}"}, "desktop executable")
        require(set(sums) == expected, "unexpected desktop archive set")
        if latest:
            for name in expected | {"SHA256SUMS"}:
                for suffix in ("", ".minisig"):
                    file = name + suffix
                    require(positive(latest[file]) == self.rows[f"{tag}/{file}"]["size"], "API asset size")
            for name in latest:
                if name.startswith(("cutex-desktop-", "tethys-une-")) and name.endswith((".zip", ".tar.gz")):
                    require(name in expected, "duplicate product package")

    def run(self, plan, new):
        pins = plan["sites"][self.name]
        advancing = NEXT in plan["desktop"] and new
        target = NEXT if advancing else BRIDGE
        self.read("release/README.md", "release", shared=False)
        for rel, spec in pins.get("extra", {}).items():
            require(type(spec["signed"]) is bool and not rel.startswith("history/"), "invalid extra asset")
            self.read(rel, "plan", sha=digest(spec["sha256"]), signed=spec["signed"], shared=False)
        if not self.desktop:
            if (self.root / "latest.json").exists() or (self.root / "latest.json").is_symlink():
                api = self.document("latest.json", "release", cap=4 * MIB, shared=False)
                require(api["tag_name"] == "v" + target and api["draft"] is False and api["prerelease"] is False,
                        "backend latest must be a human release")
            self.backend(plan["core"], pins["components"], target, NEXT in plan["desktop"])
            return
        api = self.document("latest.json", "updater", cap=4 * MIB, shared=False)
        require(api["tag_name"] == "v" + target and api["draft"] is False and api["prerelease"] is False,
                "wrong latest")
        latest = unique((a["name"], a["size"]) for a in api["assets"])
        require(latest, "empty latest")
        for v in (BRIDGE, NEXT) if advancing else (BRIDGE,):
            self.desktop_release(v, plan["desktop"][v], latest if v == target else None)
        for path in ("README.zh-CN.md", "docs/install/AGENT-INSTALL.md"):
            self.read("release/" + path, "help", shared=False)
        issues = self.document("release/docs/known-issues.json", "updater", cap=256 * 1024,
                               sha=digest(pins["issues"]), shared=NEXT not in plan["desktop"])
        require(issues["schema"] == 1 and isinstance(issues["issues"], list), "known issues schema")
        self.auxiliary(pins)


def audit(plan, root, receipts=None):
    require(plan["schema"] == 1, "plan schema")
    if receipts is not None:
        require(isinstance(receipts["responses"], dict), "missing response records")
    versions = [p["version"] for p in plan["core"]]
    require(versions and versions == sorted(set(versions), key=version) and version(versions[0]) < version(BRIDGE)
            and versions[-1] in (BRIDGE, NEXT) and BRIDGE in versions
            and {v for v in versions if version(v) >= version(BRIDGE)} == set(plan["desktop"]),
            "expected ordered predecessors, bridge and optional successor")
    require(set(plan["sites"]) == set(CORE + DESKTOP), "repository names")
    report = {"scope": "offline", "receipts": receipts is not None, "steps": {}, "routes": {}, "files": []}
    ids = set()
    for pair, product in ((CORE, "core"), (DESKTOP, "desktop")):
        sites = []
        for new, name in enumerate(pair):
            if receipts is not None:
                meta = receipts["repositories"][name]
                ident = positive(meta["id"])
                require(ident not in ids and meta["defaultBranch"] == plan["sites"][name]["defaultBranch"]
                        and meta["slug"] == "senxiu-official/" + name, f"repository identity {name}")
                require((ident == positive(plan["originalIds"][product])) == bool(new)
                        and meta["signing"] is bool(new), f"repository role {name}")
                ids.add(ident)
            repo = Repo(root, name, plan["keys"][product], receipts["responses"] if receipts is not None else None)
            try:
                repo.run(plan, new)
            except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError,
                    tarfile.TarError, zipfile.BadZipFile, zlib.error, EOFError) as error:
                raise ValueError(f"{repo.current}: {error}") from error
            sites.append(repo)
            report["files"].extend(repo.rows.values())
            report["steps"][name] = repo.steps
            if not repo.desktop:
                report["routes"][name] = repo.routes
        old, new = sites
        if pair == CORE and NEXT in plan["desktop"]:
            key = "channel-components/index.json"
            a, b = old.rows[key], new.rows[key]
            require(a["sequence"] < b["sequence"] or a["sha256"] == b["sha256"],
                    "cross-site index rollback or same-sequence conflict")
        for rel, row in old.rows.items():
            if row["shared"]:
                require(rel in new.rows and new.rows[rel]["sha256"] == row["sha256"],
                        f"mirror mismatch {new.name}/{rel}")
        for key in old.identities.keys() & new.identities.keys():
            require(old.identities[key] == new.identities[key], f"cross-site repack {key}")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("snapshot", type=Path)
    parser.add_argument("--receipts", type=Path)
    args = parser.parse_args()
    try:
        require(not args.plan.resolve().is_relative_to(args.snapshot.resolve()), "keep trust plan outside snapshot")
        plan = args.plan.read_bytes()
        receipts = decode(args.receipts.read_bytes()) if args.receipts else None
        require(not args.receipts or isinstance(receipts, dict), "invalid receipts")
        report = audit(decode(plan), args.snapshot, receipts)
        print(json.dumps(dict(report, ok=True, planSha256=hashlib.sha256(plan).hexdigest()), indent=2))
    except (OSError, ValueError, KeyError, TypeError, AttributeError, IndexError, RecursionError) as error:
        print(json.dumps(dict(ok=False, error=str(error))))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
