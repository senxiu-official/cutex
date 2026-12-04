import hashlib
import runpy
import unittest
from unittest.mock import patch
from pathlib import Path

api = runpy.run_path(str(Path(__file__).with_name("manual-mac-inputs.py")))
extend = api["extend"]
CORE = api["CORE_NAME"]
NATIVE = api["NATIVE_NAME"]
HEX = "a" * 64
CORE_ROWS = (
    b"51580df27e0cb860899d41a967c2d6233d31da5d9660fe47970710d3f2570ccc  cutex-0.2.7-linux-x64.tar.gz\n"
    b"1bebb28fb2815d24587c58af63637e94a3753c24c0a81bc684dd5da635e3041b  cutex-0.2.7-windows-x64.tar.gz\n"
    b"13c29e21955f9df28f7f40d4fe88ed8e5ff965cf0ed8619f9a9fcbbba2abe260  manifest.json\n"
)
NATIVE_ROWS = (
    b"db86f04bc273b871523205e7bf41957254407501928e4536910167a386f3fc61  native-0.172.0-r74-linux-x64.tar.gz\n"
    b"a5ed57b4476fe3b6765a01e4cb16b57ed2bc452db3108648ee14e4e0cf9a0b8e  native-0.172.0-r74-windows-x64.tar.gz\n"
)

class ManualSupplement(unittest.TestCase):
    def test_append_one_line_to_each_published_list(self):
        for data, pin, name in [(CORE_ROWS, api["CORE_SUM"], CORE), (NATIVE_ROWS, api["NATIVE_SUM"], NATIVE)]:
            self.assertEqual(extend(data, pin, name, HEX), data + f"{HEX}  {name}\n".encode())

    def test_changed_manifest_or_windows_row_is_rejected(self):
        for data in (CORE_ROWS.replace(b"13c29e",b"23c29e"),CORE_ROWS.replace(b"1bebb",b"2bebb")):
            with self.assertRaises(ValueError):
                extend(data, api["CORE_SUM"], CORE, HEX)

    def test_job_from_another_run_or_attempt_is_rejected(self):
        verify = api["verify_build"]
        run = {"head_repository":{"full_name":api["NATIVE"]}, "head_sha":api["SOURCE"],
               "path":".github/workflows/cute-codex-build-binaries.yml", "run_attempt":1}
        job = {"run_id":123,"name":"natives darwin-arm64","conclusion":"success","run_attempt":1}
        for change in ({"run_id":124},{"run_attempt":2},{"conclusion":"cancelled"}):
            def meta(repo, endpoint):
                return run if "/runs/" in endpoint else {**job, **change}
            with patch.dict(verify.__globals__, metadata=meta), self.assertRaises(ValueError):
                verify(api["NATIVE"],123,api["SOURCE"],456,job["name"])

    def test_symbol_archive_from_another_run_is_rejected_before_download(self):
        fetch = api["fetch"]
        name = "encrypted-native-private-symbols-darwin-arm64"
        def meta(repo, endpoint):
            return {"workflow_run":{"id":124},"name":name,"expired":False}
        with patch.dict(fetch.__globals__, metadata=meta), self.assertRaises(ValueError):
            fetch(api["NATIVE"],123,456,name,"native-private-symbols.tar.gpg","unused",None)

    def test_empty_digest_or_duplicate_target_is_rejected(self):
        with self.assertRaises(ValueError):
            extend(CORE_ROWS, api["CORE_SUM"], CORE, "")
        data = extend(CORE_ROWS, api["CORE_SUM"], CORE, HEX)
        with self.assertRaises(ValueError):
            extend(data, hashlib.sha256(data).hexdigest(), CORE, HEX)

if __name__ == "__main__":
    unittest.main()
