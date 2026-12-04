import hashlib
import io
import json
import os
import runpy
from pathlib import Path
import struct
import tarfile
import tempfile
import unittest
import uuid
from unittest.mock import patch

import manual_mac_owner as owner


class OwnerIntake(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.archive = self.root/owner.ARCHIVE
        self.symbols = self.root/owner.SYMBOLS
        self.receipt = self.root/owner.RECEIPT
        self.symbols.write_bytes(b"fixture ciphertext")
        self.pairs = {}
        with tarfile.open(self.archive,"w:gz") as tar:
            def add(name, data):
                entry = tarfile.TarInfo(name)
                entry.size = len(data)
                tar.addfile(entry,io.BytesIO(data))
            add("cute-codex-build.json",json.dumps(dict(owner.IDENTITY,commit=owner.SOURCE)).encode())
            for i,name in enumerate(sorted(owner.EXES),1):
                uid = uuid.UUID(int=i)
                data = struct.pack("<8I2I",0xfeedfacf,0x0100000c,0,2,1,24,0,0,0x1b,24)+uid.bytes
                add(name,data)
                self.pairs[name] = {"uuid":str(uid).upper(),"exeSha256":hashlib.sha256(data).hexdigest(),
                                    "dwarfSha256":hashlib.sha256(name.encode()).hexdigest()}
        self.plan = dict(sourceCommit=owner.SOURCE,pairs=self.pairs, archiveSha256=owner.sha(self.archive),
                         cipherSha256=owner.sha(self.symbols))
        self.evidence = dict(self.plan,**owner.IDENTITY,schema="cutex/manual-native-owner-build/v1",
                             provenance="owner-mac-ssh",recipientFingerprint=owner.FINGERPRINT)
        self.pin_receipt()

    def pin_receipt(self):
        self.receipt.write_text(json.dumps(self.evidence))
        self.plan["receiptSha256"] = owner.sha(self.receipt)

    def verify(self):
        with patch.object(owner,"check_envelope") as check:
            owner.verify_owner(self.plan,self.archive,self.symbols,self.receipt,self.root)
            check.assert_called_once()

    def test_independent_four_macho_pairs(self):
        self.verify()

    def test_wrong_uuid_even_if_receipt_matches_plan(self):
        self.pairs["codex"]["uuid"]=str(uuid.UUID(int=99)).upper()
        self.pin_receipt()
        with self.assertRaisesRegex(ValueError,"UUID mismatch"):
            self.verify()

    def test_wrong_dwarf_receipt(self):
        self.evidence["pairs"]={**self.pairs,"codex":{**self.pairs["codex"],"dwarfSha256":"f"*64}}
        self.pin_receipt()
        with self.assertRaisesRegex(ValueError,"receipt disagrees"):
            self.verify()

    def test_changed_cipher(self):
        self.symbols.write_bytes(b"other bytes")
        with self.assertRaisesRegex(ValueError,"digest mismatch"):
            self.verify()

    def test_draft_api_uses_same_repo_token_and_get(self):
        api = runpy.run_path(str(Path(__file__).with_name("manual-mac-inputs.py")))
        with patch.dict(os.environ, BACKEND_READ="builtin-fixture", NATIVE_READ="hosted-fixture"):
            with patch("subprocess.run") as call:
                api["github"](owner.REPO,"releases/assets/42",binary=True)
                args,kw = call.call_args
                self.assertEqual(args[0],["gh","api","--method","GET","-H","Accept: application/octet-stream",
                                          "repos/senxiu-official/cutex/releases/assets/42"])
                self.assertEqual(kw["env"]["GH_TOKEN"],"builtin-fixture")
                api["github"](api["NATIVE"],"actions/runs/123")
                args,kw = call.call_args
                self.assertEqual(args[0][:4],["gh","api","--method","GET"])
                self.assertEqual(kw["env"]["GH_TOKEN"],"hosted-fixture")

    def test_three_exact_draft_assets(self):
        paths = [self.archive,self.symbols,self.receipt]
        assets = [{"id": i, "name": p.name, "state":"uploaded","digest":"sha256:"+owner.sha(p)}
                  for i,p in enumerate(paths,10)]
        plan = dict(self.plan,draftId=468750384,draftTag="intake-mac-r74-owner-build",probeRun=7,
                    artifactId=10,symbolsId=11,receiptId=12)
        release = dict(id=plan["draftId"],draft=True,tag_name=plan["draftTag"],
                       target_commitish=owner.DRAFT_TARGET,published_at=None,assets=assets)
        probe = dict(head_repository={"full_name":"senxiu-official/cutex"},
                     head_sha=owner.PROBE_SHA,
                     path=".github/workflows/probe-native-intake.yml",head_branch="release",
                     event="workflow_dispatch",conclusion="success")
        def meta(repo, endpoint):
            if (repo,endpoint)==("senxiu-official/cutex","actions/runs/7"):
                return probe
            self.assertEqual((repo,endpoint),(owner.REPO,"releases/468750384"))
            return release
        def download(repo, endpoint, output, binary):
            self.assertTrue(binary)
            self.assertEqual(repo,owner.REPO)
            aid=int(endpoint.removeprefix("releases/assets/"))
            output.write(paths[aid-10].read_bytes())
        scratch=self.root/"download"
        scratch.mkdir()
        records=[]
        with patch.object(owner,"check_envelope"):
            result=owner.collect_owner(plan,scratch/owner.ARCHIVE,scratch,meta,download,records)
        self.assertEqual([r["assetId"] for r in records],[10,11,12])
        self.assertEqual(result["provenance"],"owner-mac-ssh")
        self.assertNotIn("nativeJob",result)
        self.assertEqual(result["draftTargetCommit"],owner.DRAFT_TARGET)
        self.assertEqual(result["sourceCommit"],owner.SOURCE)
        self.assertNotEqual(result["sourceRepository"],result["draftRepository"])
        release["target_commitish"]=owner.SOURCE
        with self.assertRaisesRegex(ValueError,"draft identity mismatch"):
            owner.collect_owner(plan,scratch/owner.ARCHIVE,scratch,meta,download,[])

    def test_no_formal_release_or_unverified_probe(self):
        def unexpected(*args,**kwargs):
            self.fail("unexpected download")
        for rid,tag in [(468294228,"cute-codex-v0.172.0-r74"),(468750384,"cute-codex-v0.172.0-r74")]:
            with self.assertRaisesRegex(ValueError,"invalid intake draft"):
                owner.collect_owner(dict(draftId=rid,draftTag=tag),self.archive,self.root,unexpected,unexpected,[])
        probe=dict(head_repository={"full_name":"senxiu-official/cutex"},head_sha="other",path="other",
                   head_branch="release",event="workflow_dispatch",conclusion="success")
        with self.assertRaisesRegex(ValueError,"approved draft-access probe"):
            owner.collect_owner(dict(draftId=468750384,draftTag="intake-mac-r74-owner-build",probeRun=1),
                                self.archive,self.root,lambda *_:probe,unexpected,[])


if __name__ == "__main__":
    unittest.main()
