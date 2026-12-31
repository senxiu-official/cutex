"""Synthetic snapshots only. No key generation, signing or network operations."""
import gzip
import hashlib
import io
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parent))
import channel_rehearsal as c

# Pre-existing public verification vector from upgrade/minisign.rs.
KEY = "RWQBI0VniavN7xl/ayPhbIUyxqvIOPrNXqeJvgx2spIDNAOb+os9No1h"
VECTOR = b"""untrusted comment: signature from minisign secret key
RUQBI0VniavN72KgPp+YgdInn9LqM73LoRkIzG1NKuFv837qsbuJe2Fvh2kZTenjnai0mkFzaN/ap8ANt0d4/JSiN2XWajB20QE=
trusted comment: timestamp:1760486400\tfile:manifest.json\thashed
9TbGc9L9zKpYyxULnQEF/2tSM6mhGM4iV+5Fa6vQt8u6JyqeSrhFzBvJjLqT5KjnwXxCz2zCu5lj2biVgifEDg==
"""


class Verification(unittest.TestCase):
    def test_existing_vector_and_tampering(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "manifest.json"
            sig = Path(tmp) / "manifest.json.minisig"
            path.write_bytes(b"cutex release manifest fixture\n" * 10)
            sig.write_bytes(VECTOR)
            for desktop in (True, False):
                self.assertEqual(c.verify(path, sig, [KEY], desktop), "EFCDAB8967452301")
            with self.assertRaisesRegex(ValueError, "verification failed"):
                c.verify(path, sig, [], True)
            path = path.rename(path.with_name("other.json"))
            with self.assertRaisesRegex(ValueError, "filename"):
                c.verify(path, sig, [KEY], True)
            sig.write_bytes(VECTOR.replace(b"manifest", b"different"))
            with self.assertRaisesRegex(ValueError, "verification failed"):
                c.verify(path, sig, [KEY], False)
            sig.write_bytes(VECTOR)
            path.write_bytes(b"corrupt")
            with self.assertRaisesRegex(ValueError, "verification failed"):
                c.verify(path, sig, [KEY], False)


def checksum(raw):
    return hashlib.sha256(raw).hexdigest()


def encode(data):
    return json.dumps(data, sort_keys=True).encode()


def stub_verify(path, sig, keys, desktop):
    # Only a fixture binding marker. This does not implement or generate signatures.
    if sig.read_text().split()[0] != checksum(path.read_bytes()):
        raise ValueError("invalid fixture marker")
    return "fixture"


def put(root, rel, raw, signed=True):
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    if not isinstance(raw, bytes):
        raw = encode(raw)
    path.write_bytes(raw)
    if signed:
        Path(str(path) + ".minisig").write_text(checksum(raw))
    return checksum(raw)


def archive(files, zipped=False):
    buf = io.BytesIO()
    if zipped:
        with zipfile.ZipFile(buf, "w") as z:
            for name, data in files.items():
                z.writestr(name, data)
    else:
        with tarfile.open(fileobj=buf, mode="w") as tar:
            for name, data in files.items():
                info = tarfile.TarInfo(name)
                info.size = len(data)
                tar.addfile(info, io.BytesIO(data))
    return buf.getvalue() if zipped else gzip.compress(buf.getvalue(), mtime=0)


def asset(root, tag, name, raw):
    return dict(name=name, size=len(raw), sha256=put(root, f"{tag}/{name}", raw))


def sums(root, tag):
    rows = [f"{checksum(path.read_bytes())}  {path.name}\n"
            for path in sorted((root / tag).iterdir()) if path.name != "SHA256SUMS" and not path.name.endswith(".minisig")]
    return put(root, tag + "/SHA256SUMS", "".join(rows).encode())


def release(root, v, seq, *, floor=None, mixed=False):
    tag = "cutex-" + v
    prog = "tethys-une-core" if v == c.NEXT else "cutex"
    pin = dict(version=v, sequence=seq, platforms=list(c.BOOT), commit=f"{seq:040x}", bootstrap={})
    core = dict(commit=pin["commit"], release=v, artifacts={}, upgradeFloor=floor)
    native = dict(version=f"native{seq}", commit="f" * 40, artifacts={})
    for p, ext in zip(c.BOOT, ("", ".exe")):
        pair = {prog + ext: v.encode(), "cutex-mcp" + ext: b"mcp"}
        if mixed:
            pair["tethys-une-core" + ext] = b"second"
        core["artifacts"][p] = asset(root, tag, f"{prog}-{v}-{p}.tar.gz", archive(pair))
        boot = f"cutex-bootstrap-{p}{ext}"
        pin["bootstrap"][p] = put(root, f"{tag}/{boot}", (v + p).encode())
        nt = "native-explicit" if v == c.BRIDGE else tag
        a = asset(root, nt, f"native-{p}.tar.gz", archive({"codex-app-server" + ext: b"a",
                  "codex-code-mode-host" + ext: b"b", "codex_app_server_protocol.schemas.json": b"{}"}))
        if nt != tag:
            a["tag"] = nt
        native["artifacts"][p] = a
    runtime = asset(root, "component-claude-runtime-r1", "claude.tar.gz", b"runtime")
    part = asset(root, "fixed", "job.tar.gz", b"job")
    manifest = dict(schema="cutex/release-manifest/v1", channel="release", sequence=seq, mode="full",
                    cutex=core, native=native, claudeRuntime=dict(name="r1", artifacts={"linux-x64": runtime}),
                    components={"job-service": dict(version="v1", artifacts={"linux-x64": dict(part, tag="fixed")})})
    pin["manifestSha256"] = put(root, tag + "/manifest.json", manifest)
    if v in (c.BRIDGE, c.NEXT):
        for path in (root / tag).iterdir():
            if path.name.startswith(("native-", "capabilities")):
                continue
            put(root, f"v{v}/{path.name}", path.read_bytes(), False)
        sums(root, "v" + v)
        pin["capabilitiesSha256"] = put(root, tag + "/capabilities.json", {p: ["feature"] for p in c.BOOT})
        pointer = dict(schema="cutex/channel/v1", channel="release", release=v, sequence=seq,
                       manifestSha256=pin["manifestSha256"], tag=tag)
        put(root, "channel-release/channel.json", pointer)
    return pin


def index(root, seq, *, history=False, payload=b"job"):
    a = asset(root, "kept", "job.tar.gz", payload)
    a["signatureName"] = "job.tar.gz.minisig"
    part = dict(version="v1", payload="bundled-v1", compatible=dict(allCapabilities=["feature"]),
                yanked=history, yankReason="old" if history else None, externalRuntime=None,
                externalRuntimeSha256=None, assetTag="kept", platforms={"linux-x64": a})
    if history:
        other = asset(root, "retained", "old.tar.gz", b"old")
        part.update(version="retired", assetTag="retained",
                    platforms={"darwin-arm64": dict(other, signatureName="old.tar.gz.minisig")})
    data = encode(dict(schema="cutex/components-index/v1", channel="public-stable", sequence=seq,
                       publishedAt="2026-01-01T00:00:00Z", components=[
                           dict(name="job-service", recommended=None if history else "v1", releases=[part])]))
    tag = "history/" + checksum(data) if history else "channel-components"
    return put(root, tag + "/index.json", data)


def desktop(root, v, wrong=False):
    tag = "v" + v
    prefix, exe, mac = ("tethys-une", "tethys-une", "TethysUNE") if v == c.NEXT else ("cutex-desktop", "cutex", "Cutex")
    for p in c.PLATFORMS:
        top = f"{prefix}-{v}-{p}"
        zipped = p != "linux-x64"
        binary = f"{mac}.app/Contents/MacOS/{mac}" if p.startswith("macos") else exe + (".exe" if zipped else "")
        raw = archive({("bad" if wrong else top) + "/" + binary: b"desktop"}, zipped)
        put(root, f"{tag}/{top}" + (".zip" if zipped else ".tar.gz"), raw)
    sha = sums(root, tag)
    assets = [dict(name=p.name, size=p.stat().st_size) for p in (root / tag).iterdir()]
    put(root, "latest.json", dict(tag_name=tag, draft=False, prerelease=False, assets=assets), False)
    return sha


FONT_BYTES = gzip.decompress(archive({"cutex-fonts-zh-1/fonts/fixture": b"font"}))

def resources(root):
    pins = {}
    for doc in ("README.zh-CN.md", "docs/install/AGENT-INSTALL.md"):
        put(root, "release/" + doc, b"help", False)
    pins["issues"] = put(root, "release/docs/known-issues.json", dict(schema=1, issues=[]), False)
    for key, tag, name in (("packs", "modules-release", "modules.json"),
                           ("collections", "portrait-collections", "portraits.json")):
        a = asset(root, tag, "test-1.tar.gz", b"aux")
        a["url"] = c.url(root.name, tag + "/" + a["name"])
        if key == "collections":
            a["path"] = a.pop("name")
        doc = dict(schema=1, serial=2, sequence=3)
        doc[key] = [dict(archive=a, id="test", theme="test", version=1)]
        pins[key] = [put(root, tag + "/" + name, doc)]
    base = "desktop-appearance-v1/"
    filename = "icon-" + checksum(b"icon") + ".tar.gz"
    f = dict(path=filename, size=4, sha256=put(root, base + filename, b"icon", False))
    proof = encode(dict(schema=1, assets=[dict(id="icon", archive=f)]))
    pins["appearance"] = [put(root, base + "appearance-" + checksum(proof) + ".json", proof)]
    put(root, "fonts-zh-1/cutex-fonts-zh-1.tar", FONT_BYTES, False)
    return pins


class Graph(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.old, self.new, self.d, self.nextd = [self.base / n for n in c.CORE + c.DESKTOP]
        for root in (self.old, self.d):
            put(root, "release/README.md", b"help", False)
        core = [release(self.old, "0.2.1", 10), release(self.old, c.BRIDGE, 11)]
        components = [index(self.old, 3, history=True), index(self.old, 4)]
        package = desktop(self.d, c.BRIDGE)
        shutil.copytree(self.old, self.new)
        shutil.copytree(self.d, self.nextd)
        sites = {n: dict(components=components.copy()) for n in c.CORE}
        for d in (self.d, self.nextd):
            sites[d.name] = resources(d)
        self.plan = dict(schema=1, core=core, keys=dict(core=[KEY], desktop=[KEY]), sites=sites,
                         desktop={c.BRIDGE: package}, originalIds=dict(core=2, desktop=4))
        for spec in sites.values():
            spec["defaultBranch"] = "release"
        self.enterContext(patch.object(c, "verify", stub_verify))
        self.enterContext(patch.object(c, "FONT", dict(size=len(FONT_BYTES), sha256=checksum(FONT_BYTES))))

    def run_check(self, records=None):
        return c.audit(self.plan, self.base, records)

    def change(self, root, rel, modify):
        data = json.loads((root / rel).read_bytes())
        modify(data)
        return put(root, rel, data)

    def test_bridge(self):
        report = self.run_check()
        rows = {r["path"]: r for r in report["files"] if r["repo"] == "cutex"}
        self.assertEqual(report["steps"]["cutex"], [["0.2.1", "0.3.1"]])
        self.assertEqual(rows["retained/old.tar.gz"]["parents"][0]["platform"], "darwin-arm64")
        for rel in ("cutex-0.3.1/manifest.json", "fixed/job.tar.gz", "component-claude-runtime-r1/claude.tar.gz",
                    "cutex-0.2.1/native-linux-x64.tar.gz", "native-explicit/native-windows-x64.tar.gz"):
            self.assertEqual(rows[rel]["keyId"], "fixture")
            self.assertEqual(rows[rel]["url"], c.url("cutex", rel))
        print(f"bridge rehearsal: {len(report['files'])} files")

    def test_successor(self):
        self.plan["core"].append(release(self.new, c.NEXT, 12))
        self.plan["desktop"][c.NEXT] = desktop(self.nextd, c.NEXT)
        steps = self.run_check()["steps"]
        self.assertEqual(steps["cutex"][-1][-1], c.BRIDGE)
        self.assertEqual(steps["tethys-une-core"][-1], [c.BRIDGE, c.NEXT])
        self.change(self.d, "latest.json", lambda a: a.update(tag_name="v" + c.NEXT))
        with self.assertRaisesRegex(ValueError, "wrong latest"):
            self.run_check()

    def test_missing(self):
        for root, rel in (
                (self.old, "channel-release/channel.json.minisig"),
                (self.old, "cutex-0.3.1/manifest.json.minisig"),
                (self.old, "cutex-0.3.1/capabilities.json.minisig"),
                (self.old, "cutex-0.2.1/cutex-bootstrap-windows-x64.exe.minisig"),
                (self.old, "retained/old.tar.gz"),
                (self.old, "fixed/job.tar.gz.minisig"),
                (self.new, "kept/job.tar.gz.minisig"),
                (self.new, "native-explicit/native-windows-x64.tar.gz"),
                (self.d, "release/docs/install/AGENT-INSTALL.md"),
                (self.d, "v0.3.1/SHA256SUMS.minisig"),
                (self.d, "modules-release/test-1.tar.gz"),
                (self.nextd, "portrait-collections/portraits.json.minisig"),
                (self.nextd, "fonts-zh-1/cutex-fonts-zh-1.tar")):
            with self.subTest(rel=rel):
                path = root / rel
                raw = path.read_bytes()
                path.unlink()
                with self.assertRaisesRegex(ValueError, "No such file"):
                    self.run_check()
                path.write_bytes(raw)

    def test_no_link_to_other_root(self):
        path = self.old / "retained/old.tar.gz"
        path.unlink()
        path.symlink_to(self.new / "retained/old.tar.gz")
        with self.assertRaisesRegex(ValueError, "linked snapshot"):
            self.run_check()

    def test_altered_bootstrap(self):
        name = "cutex-bootstrap-linux-x64"
        for ext in ("", ".minisig"):
            shutil.copyfile(self.old / "cutex-0.3.1" / (name + ext), self.old / "cutex-0.2.1" / (name + ext))
        with self.assertRaisesRegex(ValueError, "SHA-256 mismatch"):
            self.run_check()

    def test_altered_signature(self):
        (self.old / "kept/job.tar.gz.minisig").write_bytes(b"corrupt")
        with self.assertRaisesRegex(ValueError, "invalid fixture"):
            self.run_check()

    def test_resigned(self):
        with (self.new / "kept/job.tar.gz.minisig").open("a") as f:
            f.write(" changed")
        with self.assertRaisesRegex(ValueError, "mirror mismatch"):
            self.run_check()

    def test_bad_pointer(self):
        path = self.old / "channel-release/channel.json"
        saved = json.loads(path.read_bytes())
        for change, why in ((dict(tag="../alt"), "invalid label"), (dict(tag="wrong"), "pointer tag"),
                            (dict(channel="main"), "wrong channel"), (dict(sequence=10), "does not bind"),
                            (dict(manifestSha256="0"*64), "does not bind"), (dict(release=c.NEXT), "bridge bypass")):
            with self.subTest(change=change):
                put(self.old, "channel-release/channel.json", dict(saved, **change))
                with self.assertRaisesRegex(ValueError, why):
                    self.run_check()

    def test_equal_bytes_under_wrong_tag(self):
        shutil.copytree(self.old / "cutex-0.3.1", self.old / "alt")
        self.change(self.old, "channel-release/channel.json", lambda head: head.update(tag="alt"))
        with self.assertRaisesRegex(ValueError, "pointer tag"):
            self.run_check()

    def test_wrong_commit(self):
        self.plan["core"][-1]["commit"] = "a"*40
        with self.assertRaisesRegex(ValueError, "wrong commit"):
            self.run_check()

    def test_missing_platform(self):
        self.plan["core"][-1]["platforms"].pop()
        with self.assertRaisesRegex(ValueError, "program platform"):
            self.run_check()

    def test_floor(self):
        self.plan["core"][-1] = release(self.old, c.BRIDGE, 11, floor="0.2.2")
        with self.assertRaisesRegex(ValueError, "upgradeFloor"):
            self.run_check()

    def test_mixed(self):
        self.plan["core"][-1] = release(self.old, c.BRIDGE, 11, mixed=True)
        with self.assertRaisesRegex(ValueError, "mixed program"):
            self.run_check()

    def test_index_watermark(self):
        for seq in (2, 3):
            with self.subTest(seq=seq):
                self.plan["sites"]["cutex"]["components"][-1] = index(self.old, seq)
                with self.assertRaisesRegex(ValueError, "rollback or same-sequence"):
                    self.run_check()

    def test_repacked(self):
        self.plan["sites"]["cutex"]["components"][-1] = index(self.old, 4, payload=b"other")
        with self.assertRaisesRegex(ValueError, "repacked"):
            self.run_check()

    def test_bad_index_asset(self):
        rel = "channel-components/index.json"
        for change, why in ((dict(signatureName="invalid"), "signatureName"), (dict(size=1), "size mismatch")):
            with self.subTest(change=change):
                index(self.old, 4)
                sha = self.change(self.old, rel, lambda i: i["components"][0]["releases"][0]
                                  ["platforms"]["linux-x64"].update(change))
                self.plan["sites"]["cutex"]["components"][-1] = sha
                with self.assertRaisesRegex(ValueError, why):
                    self.run_check()

    def test_foreign_pack(self):
        sha = self.change(self.d, "modules-release/modules.json", lambda doc: doc["packs"][0]["archive"].update(
            url=c.url("tethys-une", "modules-release/test-1.tar.gz")))
        self.plan["sites"]["cutex-desktop"]["packs"] = [sha]
        with self.assertRaisesRegex(ValueError, "foreign auxiliary"):
            self.run_check()

    def test_desktop_layout(self):
        self.plan["desktop"][c.BRIDGE] = desktop(self.d, c.BRIDGE, wrong=True)
        with self.assertRaisesRegex(ValueError, "wrong archive root"):
            self.run_check()

    def test_intermediate_route(self):
        for root in (self.old, self.new):
            middle = release(root, "0.2.2", 11)
            bridge = release(root, c.BRIDGE, 12, floor="0.2.2")
        self.plan["core"][1:] = [middle, bridge]
        routes = self.run_check()["routes"]["cutex"]
        self.assertEqual(routes["0.2.1"], ["0.2.1", "0.2.2", c.BRIDGE])
        self.assertEqual(routes["0.2.2"], ["0.2.2", c.BRIDGE])

    def test_missing_tag_defaults_to_canonical(self):
        for root in (self.old, self.new):
            self.change(root, "channel-release/channel.json", lambda doc: doc.pop("tag"))
        self.run_check()

    def test_one_way(self):
        rel = "cutex-0.3.1/manifest.json"
        sha = self.change(self.old, rel, lambda doc: doc["cutex"].update(
            migrations=[{"id": "m", "class": "one-way", "since": c.BRIDGE}]))
        self.plan["core"][-1]["manifestSha256"] = sha
        self.change(self.old, "channel-release/channel.json", lambda doc: doc.update(manifestSha256=sha))
        with self.assertRaisesRegex(ValueError, "one-way"):
            self.run_check()

    def test_external_runtime(self):
        rel = "channel-components/index.json"
        d = dict(name="job-service", version="v2", payload="adapter-v1")
        raw = encode(d)
        a = asset(self.old, "kept", "ext.tar.gz", archive({"external-runtime.json": raw}))
        a.update(signatureName="ext.tar.gz.minisig")

        def adapter(doc):
            doc["components"][0].update(recommended="v2")
            doc["components"][0]["releases"][0].update(
                payload="adapter-v1", externalRuntime=d, externalRuntimeSha256=checksum(raw),
                platforms={"linux-x64": a}, version="v2")

        sha = self.change(self.old, rel, adapter)
        for root in (self.old, self.new):
            if root == self.new:
                self.change(root, rel, adapter)
                put(root, "kept/ext.tar.gz", (self.old / "kept/ext.tar.gz").read_bytes())
            self.plan["sites"][root.name]["components"][-1] = sha
        self.run_check()
        sha = self.change(self.old, rel, lambda doc: doc["components"][0]["releases"][0].update(
            externalRuntimeSha256="f" * 64))
        self.plan["sites"]["cutex"]["components"][-1] = sha
        with self.assertRaisesRegex(ValueError, "external runtime mismatch"):
            self.run_check()

    def test_retired_recommendation(self):
        sha = self.change(self.old, "channel-components/index.json",
                          lambda doc: doc["components"][0]["releases"][0].update(yanked=True))
        self.plan["sites"]["cutex"]["components"][-1] = sha
        with self.assertRaisesRegex(ValueError, "invalid recommendation"):
            self.run_check()

    def test_duplicate_sum(self):
        path = self.d / "v0.3.1/SHA256SUMS"
        self.plan["desktop"][c.BRIDGE] = put(self.d, "v0.3.1/SHA256SUMS", path.read_bytes() * 2)
        with self.assertRaisesRegex(ValueError, "duplicate SHA256SUMS"):
            self.run_check()

    def test_cli_rejects_fixture_markers(self):
        # Run a clean subprocess. No mock, no skip-signature CLI option.
        with tempfile.TemporaryDirectory() as temp:
            plan = Path(temp) / "plan.json"
            plan.write_bytes(encode(self.plan))
            result = subprocess.run([sys.executable, "-I", "-B", c.__file__, str(plan), str(self.base)],
                                    capture_output=True, check=False)
        self.assertEqual(result.returncode, 1)
        self.assertIn("signature envelope", json.loads(result.stdout)["error"])

    def test_http(self):
        repos = {n: dict(slug="senxiu-official/" + n, id=i, defaultBranch="release", signing=i % 2 == 0)
                 for i, n in enumerate(c.CORE + c.DESKTOP, 1)}
        records = {r["url"]: dict(status=200, sha256=r["sha256"], redirectOrigins=[], etag="a", ifNoneMatch="a",
                                  recheck=304, cachedSha256=r["sha256"]) for r in self.run_check()["files"] if r["url"]}
        receipts = dict(repositories=repos, responses=records)
        self.assertTrue(self.run_check(receipts)["receipts"])
        with self.assertRaisesRegex(ValueError, "missing response records"):
            self.run_check(dict(receipts, responses=None))
        for rel, change, why in (
                ("latest.json", dict(status=301), "cold response"),
                ("release/docs/known-issues.json", dict(redirectOrigins=["https://github.com"]), "API/raw"),
                ("latest.json", dict(cachedSha256="0"*64), "ETag"),
                ("v0.3.1/SHA256SUMS", dict(redirectOrigins=["https://github.com"]*6), "bad download"),
                ("v0.3.1/SHA256SUMS", dict(redirectOrigins=["https://github.com.invalid"]), "bad download")):
            with self.subTest(change=change):
                record = records[c.url("cutex-desktop", rel)]
                with patch.dict(record, change), self.assertRaisesRegex(ValueError, why):
                    self.run_check(receipts)
        for change in (dict(id=2), dict(signing=True), dict(defaultBranch="main")):
            with patch.dict(repos["cutex"], change), self.assertRaisesRegex(ValueError, "repository"):
                self.run_check(receipts)


if __name__ == "__main__":
    unittest.main()
