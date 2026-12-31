#!/usr/bin/env python3
"""Offline route regressions: use the real transport class, intercept only process execution."""
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("signer", Path(__file__).with_name("sign-component-kit.py"))
signer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(signer)


class RouteTests(unittest.TestCase):
    def test_repository_root_exact_route(self):
        with patch.object(signer, "run", return_value=b'{"default_branch":"release"}') as request:
            self.assertEqual(signer.GitHub().api("")["default_branch"], "release")
        request.assert_called_once_with(["gh", "api", "repos/senxiu-official/tethys-une-core"])

    def test_release_exact_route(self):
        with patch.object(signer, "run", return_value=b'{"id":123}') as request:
            self.assertEqual(signer.GitHub().release(123)["id"], 123)
        request.assert_called_once_with(["gh", "api", "repos/senxiu-official/tethys-une-core/releases/123"])

    def test_branch_context_exact_routes(self):
        commit = "a" * 40
        requests = []
        replies = [
            (["gh", "api", "repos/senxiu-official/tethys-une-core"], {"default_branch": "release"}),
            (["gh", "api", "repos/senxiu-official/tethys-une-core/branches/release"], {"commit": {"sha": commit}}),
            (["git", "rev-parse", "HEAD"], commit),
        ]

        def execute(args):
            expected, result = replies[len(requests)]
            self.assertEqual(args, expected)
            requests.append(args)
            return (json.dumps(result) if isinstance(result, dict) else result).encode()

        env = {"GITHUB_REPOSITORY": "senxiu-official/tethys-une-core", "GITHUB_EVENT_NAME": "workflow_dispatch",
               "GITHUB_SHA": commit, "GITHUB_REF": "refs/heads/release", "GITHUB_RUN_ID": "123"}
        with patch.dict(os.environ, env), patch.object(signer, "run", side_effect=execute):
            self.assertEqual(signer.context(signer.GitHub())["workflowCommit"], commit)
        self.assertEqual(len(requests), 3)

    def test_asset_download_exact_route_and_headers(self):
        body = b"synthetic input"
        asset = {"id": 456, "size": len(body), "digest": "sha256:" + hashlib.sha256(body).hexdigest()}

        def execute(args, *, output):
            self.assertEqual(args, ["gh", "api", "repos/senxiu-official/tethys-une-core/releases/assets/456",
                                    "-H", "Accept: application/octet-stream"])
            output.write(body)

        with tempfile.TemporaryDirectory() as directory, patch.object(signer, "run", side_effect=execute) as request:
            path = Path(directory) / "input.json"
            signer.GitHub().download(asset, path)
            self.assertEqual(path.read_bytes(), body)
            request.assert_called_once()

    def test_upload_exact_argv_without_publish_or_clobber(self):
        paths = [Path("payload.minisig"), Path("signing-receipt.json")]
        with patch.object(signer, "run") as request:
            signer.GitHub().upload("sign-input-example", paths)
        request.assert_called_once_with(["gh", "release", "upload", "sign-input-example",
                                        "--repo", "senxiu-official/tethys-une-core", *map(str, paths)])


class BundleTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def bundle(self, name="antigravity-runtime", *, patch_release=None, patch_files=None,
               patch_component=None, rename=False, bundled=True, agy_version="antigravity-r11"):
        version = agy_version if bundled else name.split("-")[0] + "-r3"
        tag = f"component-{name}-{version}"
        platforms = ["windows-x64", "linux-x64"]
        component = dict(schema="cutex/component/v1", name=name, version=version, platforms=platforms.copy())
        if patch_component:
            patch_component(component)
        files = {f: b"fixture" for f in signer.AGY_FILES} if bundled else {}
        files["component.json"] = json.dumps(component).encode()
        contract = digest = None
        if not bundled:
            contract = dict(schema="cutex/external-runtime/v1", name=name, version=version, payload="adapter-v1",
                            externalRoot=dict(kind="npm-prefix", packages={"example": "1.0.0"}, cliEntry="index.js"),
                            node=dict(range="24", recommended="24.9.0", features=["node:sqlite"]),
                            checks=dict(rg=False, nodePty=False),
                            environment=dict(installRoot=name.split("-")[0].upper() + "_INSTALL_ROOT"))
            files["external-runtime.json"] = json.dumps(contract).encode()
            digest = hashlib.sha256(files["external-runtime.json"]).hexdigest()
        if patch_files:
            patch_files(files)
        assets, records = {}, []
        for platform in platforms:
            filename = f"component-{version if bundled else name + '-' + version}-{platform}.tar.gz"
            if rename:
                filename = "x-" + filename
            path = self.root / filename
            with tarfile.open(path, "w:gz") as archive:
                for key, data in files.items():
                    info = tarfile.TarInfo(key)
                    info.size = len(data)
                    archive.addfile(info, io.BytesIO(data))
            item = dict(name=filename, size=path.stat().st_size, sha256=signer.sha(path))
            records.append(dict(item, component=name, version=version, platform=platform, assetTag=tag))
            assets[platform] = dict(item, signatureName=filename + ".minisig")
        caps = ["component-index-v1", "antigravity-runtime-profiles"] if bundled else []
        if bundled and version == "antigravity-r11":
            caps.append("runtime-setup-antigravity-v1")
        release = dict(version=version, payload="bundled-v1" if bundled else "adapter-v1",
                       compatible=dict(allCapabilities=caps), assetTag=tag, platforms=assets,
                       yanked=False, yankReason=None, externalRuntime=contract, externalRuntimeSha256=digest)
        if patch_release:
            patch_release(release)
        header = dict(channel="private-test", sequence=1, publishedAt="2026-01-01T00:00:00Z")
        index = dict(header, schema="cutex/components-index/v1",
                     components=[dict(name=name, recommended=version, releases=[release])])
        path = self.root / "index.json"
        path.write_bytes(json.dumps(index).encode())
        manifest = dict(schema="cutex/component-signing-inputs/v1", archives=records,
                        source=dict(productCommit="a" * 40, indexCommit="b" * 40),
                        index=dict(header, name=path.name, size=path.stat().st_size, sha256=signer.sha(path)))
        return signer.validate_bundle(manifest, self.root)

    def test_allowed_bundles(self):
        self.assertEqual(len(self.bundle()), 3)
        self.assertEqual(len(self.bundle(agy_version="antigravity-r10")), 3)
        with self.assertRaisesRegex(signer.KitError, "Antigravity"):
            self.bundle(agy_version="antigravity-r12")
        for name in ("dsh-runtime", "kimi-runtime"):
            self.assertEqual(len(self.bundle(name, bundled=False)), 3)

    def test_only_antigravity_can_use_bundled(self):
        for name in ("dsh-runtime", "kimi-runtime", "other-runtime"):
            with self.subTest(name=name), self.assertRaisesRegex(signer.KitError, "only adapter"):
                self.bundle(name)
        with self.assertRaisesRegex(signer.KitError, "archive identity"):
            self.bundle(rename=True)

    def test_release_constraints(self):
        for change in (lambda r: r.update(payload="adapter-v1"),
                       lambda r: r.update(externalRuntime={}),
                       lambda r: r.update(externalRuntimeSha256="a" * 64),
                       lambda r: r["compatible"].update(allCapabilities=[]),
                       lambda r: r["platforms"].pop("linux-x64"),
                       lambda r: r["platforms"].update(extra={})):
            with self.subTest(line=change.__code__.co_firstlineno), self.assertRaisesRegex(signer.KitError, "Antigravity"):
                self.bundle(patch_release=change)

    def test_inventory_and_metadata(self):
        for change in (lambda f: f.update(extra=b"x"),
                       lambda f: f.update({"external-runtime.json": b"{}"}),
                       lambda f: f.pop("src/shared/toolPermissions.mjs"),
                       lambda f: f.update({"src/new.mjs": f.pop("src/server.mjs")})):
            with self.subTest(line=change.__code__.co_firstlineno), self.assertRaisesRegex(signer.KitError, "inventory"):
                self.bundle(patch_files=change)
        for change in (dict(name="other"), dict(version="antigravity-r9"),
                       dict(platforms=["linux-x64"]), dict(platforms=["linux-x64", "windows-x64", "other"])):
            with self.subTest(change=change), self.assertRaisesRegex(signer.KitError, "archive identity"):
                self.bundle(patch_component=lambda c: c.update(change))


if __name__ == "__main__":
    unittest.main(verbosity=2)
