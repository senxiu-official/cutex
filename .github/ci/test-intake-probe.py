"""Run the probe without credentials or network, recording each gh API method and endpoint."""
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import textwrap
import unittest

WORKFLOW = Path(__file__).resolve().parents[1] / "workflows/probe-native-intake.yml"


class IntakeProbe(unittest.TestCase):
    def test_only_three_reads(self):
        workflow = WORKFLOW.read_text()
        self.assertIn("permissions: {}", workflow)
        self.assertIn("read-probe:\n    permissions:\n      contents: write", workflow)
        self.assertIn("GH_TOKEN: ${{ github.token }}", workflow)
        self.assertNotIn("secrets.", workflow)
        script = textwrap.dedent(workflow.split("        run: |\n", 1)[1])
        rid = re.search(r"^rid=(\d+)$", script, re.M)[1]
        aid = re.search(r"^aid=(\d+)$", script, re.M)[1]
        prefix = "repos/senxiu-official/cutex/releases"
        expected = [prefix+"?per_page=100", prefix+"/"+rid, prefix+"/assets/"+aid]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            log = root/"calls"
            meta = {"id":int(rid),"draft":True,"published_at":None,"tag_name":"intake-mac-r74-owner-build",
                    "target_commitish":"fe1517a9a5538a2a72386cdc580e7798e31adca1",
                    "assets":[{"id":int(aid),"name":"intake-probe.txt","size":6,"state":"uploaded",
                               "digest":"sha256:25be323556dad377abb57fe7ec8c4b99a6527f488dda28d0c9b686528659c909"}]}
            stub = root/"gh"
            stub.write_text("""#!/usr/bin/env python3
import json,os,sys
args=sys.argv[1:]
assert args[:3]==["api","--method","GET"] and args.count("--method")==1
assert not any(a in args for a in ["-X","-F","-f","--input","--field","--raw-field"])
endpoint,=[a for a in args if a.startswith("repos/")]
with open(os.environ["CALLS"],"a") as f: f.write(endpoint+"\\n")
if "?" in endpoint: print(os.environ["RID"])
elif "/assets/" in endpoint: sys.stdout.buffer.write(b"probe\\n")
else: print(os.environ["META"])
""")
            stub.chmod(0o700)
            env = {"PATH": directory+":"+os.environ["PATH"], "GH_TOKEN":"fixture","CALLS":str(log),
                   "RID":rid, "META":json.dumps(meta)}
            subprocess.run(["bash","-euo","pipefail","-c",script],env=env,check=True,capture_output=True)
            self.assertEqual(log.read_text().splitlines(),expected)


if __name__ == "__main__":
    unittest.main()
