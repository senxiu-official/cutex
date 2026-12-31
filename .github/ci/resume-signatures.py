"""Restore a verified signature cache without changing an already published release."""
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys


def restore(source: Path, target: Path, public_key: Path) -> int:
    manifest_path = source / 'release/manifest.json'
    subprocess.run(['minisign', '-V', '-q', '-p', str(public_key), '-m', str(manifest_path)], check=True)
    manifest = json.loads(manifest_path.read_text())
    timestamp = manifest['publishedAt']
    if not re.fullmatch(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z', timestamp):
        raise ValueError('Invalid signed publication timestamp')
    hashes = {}
    for part in [manifest['cutex'], manifest.get('native', {}), *manifest.get('components', {}).values()]:
        for item in part.get('artifacts', {}).values():
            name, digest = item['name'], item['sha256']
            if Path(name).name != name or not re.fullmatch(r'[0-9a-f]{64}', digest):
                raise ValueError('Invalid signed artifact identity')
            if name in hashes and hashes[name] != digest:
                raise ValueError('Conflicting signed artifact hashes')
            hashes[name] = digest
    # The release points to the long archive name. A signature-only recovery
    # bundle also carries the independently signed v1 alias for the same bytes.
    agy = manifest.get('components', {}).get('antigravity-runtime', {})
    if agy.get('version') == 'antigravity-r11':
        for platform in ('windows-x64', 'linux-x64'):
            canonical = f'component-antigravity-runtime-antigravity-r11-{platform}.tar.gz'
            alias = f'component-antigravity-r11-{platform}.tar.gz'
            if canonical in hashes and hashes.setdefault(alias, hashes[canonical]) != hashes[canonical]:
                raise ValueError('Conflicting signed Antigravity alias')
    # SHA256SUMS (verified below with every other signed file) names files the manifest does not:
    # the bootstrap launchers of a 0.3.x release.
    sums = source / 'release/SHA256SUMS'
    if sums.is_file():
        for line in sums.read_text(encoding='utf-8').splitlines():
            # sha256sum text (`  name`) or binary (` *name`, Git Bash on Windows) mode.
            match = re.fullmatch(r'([0-9a-f]{64}) [ *](.+)', line)
            if not match or Path(match[2]).name != match[2]:
                raise ValueError('Invalid SHA256SUMS line')
            digest, name = match[1], match[2]
            if hashes.setdefault(name, digest) != digest:
                raise ValueError('Conflicting signed artifact hashes')
    for path in source.rglob('*'):
        if path.is_file() and not path.name.endswith('.minisig'):
            subprocess.run(['minisign', '-V', '-q', '-p', str(public_key), '-m', str(path)], check=True)
            hashes[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
    cache = target / 'signatures'
    cache.mkdir(parents=True, exist_ok=True)
    # The preparing run may already have kept the published signatures of releases that are public
    # (components and native after a staged publication). Those must be the same bytes as the retained
    # ones; any other existing entry would mix two signing runs.
    count = 0
    restored = set()
    for signature in source.rglob('*.minisig'):
        name = signature.name.removesuffix('.minisig')
        if name not in hashes:
            raise ValueError('Signature lacks a signed artifact hash: ' + name)
        dest = cache / (hashes[name] + '-' + signature.name)
        if dest.exists():
            if dest.read_bytes() != signature.read_bytes():
                raise ValueError('Refusing to replace a different kept signature: ' + signature.name)
        else:
            shutil.copyfile(signature, dest)
        restored.add(dest.name)
        count += 1
    extra = sorted(p.name for p in cache.iterdir() if p.name not in restored)
    if extra:
        raise ValueError('Refusing a signature cache with entries from another run: ' + ', '.join(extra))
    (target / 'published-at').write_text(timestamp + '\n', encoding='utf-8', newline='\n')
    print(f'Restored {count} signatures; signing must run with --signed-only')
    return count


if __name__ == '__main__':
    restore(*(Path(value) for value in sys.argv[1:]))
