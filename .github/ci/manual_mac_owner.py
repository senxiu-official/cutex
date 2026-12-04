"""Verify owner-built Native inputs. Draft transport is separate from payload verification."""
import hashlib
import json
import re
import struct
import subprocess
import tarfile
import uuid

REPO = "senxiu-official/cutex"
DRAFT_TARGET = "fe1517a9a5538a2a72386cdc580e7798e31adca1"
PROBE_SHA = "ad0b0493f3cae85d42cbde4b2dcaf7a0274ea2ba"
SOURCE = "d101e05587f0db947c6d7cc7e60c4c5c37e16ef6"
FINGERPRINT = "D2651CD822AFFC831111C9B94ACDCF59358F664C"
ARCHIVE = "native-0.172.0-r74-darwin-arm64.tar.gz"
SYMBOLS = "native-private-symbols.tar.gpg"
RECEIPT = "owner-build-receipt.json"
EXES = {"codex", "codex-code-mode-host", "codex-exec-server", "codex-app-server"}
IDENTITY = {"version":"0.172.0-r74", "platform":"darwin-arm64", "target":"aarch64-apple-darwin"}


def check(condition, message):
    if not condition:
        raise ValueError(message)


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def member(tar, name):
    entries = [m for m in tar.getmembers() if m.name == name]
    check(len(entries) == 1 and entries[0].isfile(), "missing or duplicate regular member: " + name)
    return tar.extractfile(entries[0])


def mach_uuid(stream):
    magic, cpu, _, kind, count, size, _, _ = struct.unpack("<8I", stream.read(32))
    check((magic,cpu,kind) == (0xfeedfacf,0x0100000c,2) and 0 < count <= size//8 and size <= 4*1024*1024,
          "expected thin arm64 Mach-O executable")
    commands = stream.read(size)
    check(len(commands) == size, "truncated Mach-O header")
    offset = 0
    identities = []
    for _ in range(count):
        cmd, length = struct.unpack_from("<II", commands, offset)
        check(length >= 8 and length % 8 == 0 and offset+length <= size, "invalid Mach-O command")
        if cmd == 0x1b:
            check(length == 24, "invalid LC_UUID")
            identities.append(str(uuid.UUID(bytes=commands[offset+8:offset+24])).upper())
        offset += length
    check(offset == size and len(identities) == 1, "expected one LC_UUID")
    return identities[0]


def check_envelope(path, empty_keyring):
    empty_keyring.mkdir(mode=0o700)
    status = subprocess.run(["gpg","--no-options","--homedir",str(empty_keyring),"--batch",
        "--list-only","--status-fd","1","--decrypt",str(path)], check=True, capture_output=True, text=True)
    recipients = [s.split()[2] for s in status.stdout.splitlines() if s.startswith("[GNUPG:] ENC_TO ")]
    check(recipients == [FINGERPRINT[-16:]] and "[GNUPG:] END_DECRYPTION" in status.stdout.splitlines(),
          "unexpected OpenPGP recipient or envelope")


def verify_owner(plan, archive, symbols, receipt, tmp):
    check(plan["sourceCommit"] == SOURCE and set(plan["pairs"]) == EXES, "wrong product or executable set")
    check(sha(archive) == plan["archiveSha256"] and sha(symbols) == plan["cipherSha256"]
          and sha(receipt) == plan["receiptSha256"], "owner-built input digest mismatch")
    evidence = json.loads(receipt.read_bytes())
    expected = dict(IDENTITY, schema="cutex/manual-native-owner-build/v1", provenance="owner-mac-ssh",
        recipientFingerprint=FINGERPRINT, sourceCommit=SOURCE, pairs=plan["pairs"],
        archiveSha256=plan["archiveSha256"], cipherSha256=plan["cipherSha256"])
    check(all(evidence.get(k) == v for k,v in expected.items()), "owner receipt disagrees with reviewed plan")
    check_envelope(symbols, tmp/"gpg-empty")
    with tarfile.open(archive, "r:gz") as tar:
        names = set()
        for entry in tar:
            check(entry.isfile() and re.fullmatch("[A-Za-z0-9][A-Za-z0-9._-]*",entry.name)
                  and entry.name not in names, "unsafe or duplicate archive member")
            names.add(entry.name)
        with member(tar, "cute-codex-build.json") as f:
            info = json.load(f)
        check(all(info.get(k) == v for k,v in dict(IDENTITY,commit=SOURCE).items()), "wrong embedded identity")
        for name,row in plan["pairs"].items():
            check(set(row) == {"uuid","exeSha256","dwarfSha256"} and
                  all(re.fullmatch("[a-f0-9]{64}",row[k]) for k in ("exeSha256","dwarfSha256")),
                  "invalid reviewed pair")
            with member(tar,name) as f:
                check(mach_uuid(f) == row["uuid"], "executable UUID mismatch")
                f.seek(0)
                check(hashlib.file_digest(f,"sha256").hexdigest() == row["exeSha256"], "executable SHA mismatch")


def collect_owner(plan, archive, tmp, metadata, github, records):
    rid = plan["draftId"]
    tag = plan["draftTag"]
    check(rid == 468750384 and tag == "intake-mac-r74-owner-build", "invalid intake draft")
    probe_id = plan["probeRun"]
    check(type(probe_id) is int and probe_id > 0, "invalid credential probe run")
    probe = metadata("senxiu-official/cutex", f"actions/runs/{probe_id}")
    check((probe["head_repository"]["full_name"], probe["head_sha"], probe["path"], probe["head_branch"],
           probe["event"], probe["conclusion"]) ==
          (REPO,PROBE_SHA,
           ".github/workflows/probe-native-intake.yml","release","workflow_dispatch","success"),
          "expected successful approved draft-access probe")
    release = metadata(REPO, f"releases/{rid}")
    check(release["id"] == rid and release["draft"] is True and release["tag_name"] == tag and
          release["target_commitish"] == DRAFT_TARGET and release["published_at"] is None, "intake draft identity mismatch")
    assets = release["assets"]
    pins = {ARCHIVE:(plan["artifactId"],plan["archiveSha256"],archive),
            SYMBOLS:(plan["symbolsId"],plan["cipherSha256"],tmp/SYMBOLS),
            RECEIPT:(plan["receiptId"],plan["receiptSha256"],tmp/RECEIPT)}
    check(len(assets) == 3 and {a["name"] for a in assets} == set(pins), "unexpected draft asset set")
    for asset in assets:
        name = asset["name"]
        aid, checksum, path = pins[name]
        check(type(aid) is int and aid > 0 and asset["id"] == aid and asset["state"] == "uploaded"
              and re.fullmatch("[a-f0-9]{64}",checksum) and asset["digest"] == "sha256:"+checksum,
              "draft asset identity mismatch")
        with path.open("xb") as output:
            github(REPO,f"releases/assets/{aid}",output,binary=True)
        records.append({"repository":REPO,"draftId":rid,"assetId":aid,"name":name,"sha256":checksum})
    verify_owner(plan,archive,tmp/SYMBOLS,tmp/RECEIPT,tmp)
    check(metadata(REPO,f"releases/{rid}")["draft"] is True, "intake is no longer a draft")
    return {"provenance":"owner-mac-ssh","sourceRepository":"senxiu-official/cute-codex","sourceCommit":SOURCE,
            "draftRepository":REPO,"draftTargetCommit":DRAFT_TARGET,"draftId":rid,"draftTag":tag,"probeRun":probe_id,
            "receiptSha256":plan["receiptSha256"],"recipientFingerprint":FINGERPRINT}
