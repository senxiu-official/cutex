"""Daemon-bound snapshots for native ExternalInput v3."""
from __future__ import annotations

import base64
import hashlib
import json
import os
from pathlib import Path
import re
import stat

from .errors import RpcError, require, text

EXTENSIONS = {'image/png': 'png', 'image/jpeg': 'jpg', 'image/gif': 'gif', 'image/webp': 'webp'}
IMAGE_FIELDS = {'attachmentRef', 'mime', 'size', 'sha256', 'localPath', 'origin'}
REF = re.compile(r'cutex:attachment/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}')
MAX_IMAGE_BYTES = 8 * 1024 * 1024


class AttachmentUnavailable(RpcError):
    def __init__(self):
        super().__init__(-32011, 'Forwarded attachment is unavailable', {'code': 'attachmentUnavailable'})


def validate_descriptors(images):
    require(isinstance(images, list) and 1 <= len(images) <= 8, 'expected one to eight external images')
    seen = set()
    for image in images:
        require(isinstance(image, dict) and set(image) == IMAGE_FIELDS, 'invalid external image fields')
        ref = image['attachmentRef']
        require(isinstance(ref, str) and REF.fullmatch(ref) and ref not in seen, 'invalid or duplicate attachment reference')
        seen.add(ref)
        mime, size, digest = (image[name] for name in ('mime', 'size', 'sha256'))
        require(isinstance(mime, str) and mime in EXTENSIONS, 'unsupported external image MIME')
        require(type(size) is int and 1 <= size <= MAX_IMAGE_BYTES, 'invalid external image size')
        require(isinstance(digest, str) and re.fullmatch('[0-9a-f]{64}', digest), 'invalid external image digest')
        text(image['localPath'], 'localPath', limit=32768)
        origin = image['origin']
        require(isinstance(origin, dict) and set(origin) == {'kind', 'sessionId', 'messageId'}
                and origin['kind'] == 'owner', 'invalid external image origin')
        text(origin['sessionId'], 'origin.sessionId', limit=256)
        text(origin['messageId'], 'origin.messageId', limit=256)


def _safe_stat(info, kind):
    return (kind(info.st_mode) and not getattr(info, 'st_file_attributes', 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
            and (os.name == 'nt' or (info.st_uid == os.geteuid() and not info.st_mode & 0o077)))


def _private_path(path: Path, kind):
    if not path.is_absolute() or path != path.resolve(strict=True):
        raise AttachmentUnavailable()
    info = path.lstat()
    if not _safe_stat(info, kind):
        raise AttachmentUnavailable()
    return info


def _read(path: Path, limit: int, *, exact: bool = False) -> bytes:
    parent = _private_path(path.parent, stat.S_ISDIR)
    original = path.lstat()
    if not _safe_stat(original, stat.S_ISREG):
        raise AttachmentUnavailable()
    flags = os.O_RDONLY | getattr(os, 'O_BINARY', 0) | getattr(os, 'O_NOFOLLOW', 0) | getattr(os, 'O_NONBLOCK', 0)
    if os.open in os.supports_dir_fd:
        root_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            if not os.path.samestat(parent, os.fstat(root_fd)):
                raise AttachmentUnavailable()
            fd = os.open(path.name, flags, dir_fd=root_fd)
        finally:
            os.close(root_fd)
    elif os.name == 'nt':
        from .windows_snapshots import open_private
        root_fd = open_private(path.parent, directory=True)
        try:
            if not os.path.samestat(parent, os.fstat(root_fd)):
                raise AttachmentUnavailable()
            fd = open_private(path, directory=False)
        finally:
            os.close(root_fd)
    else:
        fd = os.open(path, flags)
    with os.fdopen(fd, 'rb') as stream:
        opened = os.fstat(stream.fileno())
        if (not _safe_stat(opened, stat.S_ISREG) or not os.path.samestat(original, opened)
                or not os.path.samestat(parent, _private_path(path.parent, stat.S_ISDIR))
                or opened.st_size > limit or (exact and opened.st_size != limit)):
            raise AttachmentUnavailable()
        data = stream.read(limit + 1)
    if len(data) > limit or (exact and len(data) != limit):
        raise AttachmentUnavailable()
    return data


def snapshot_binding(path: Path | None, *, owner: str, generation: int) -> tuple[str, Path] | None:
    if path is None or path.name != 'external-input-images-v1.json':
        return None
    try:
        data = json.loads(_read(path, 8192))
        if (not isinstance(data, dict)
                or data.keys() != {'version', 'ownerId', 'threadId', 'runtimeGeneration', 'imageSnapshotRoot'}
                or type(data['version']) is not int or data['version'] != 1
                or type(data['runtimeGeneration']) is not int or data['runtimeGeneration'] != generation
                or data['ownerId'] != owner):
            return None
        thread = text(data['threadId'], 'threadId', limit=256)
        root = Path(data['imageSnapshotRoot'])
        _private_path(root, stat.S_ISDIR)
        if os.name == 'nt':
            from .windows_snapshots import open_private
            os.close(open_private(root, directory=True))
        return thread, root
    except (OSError, ValueError, TypeError, RuntimeError, RpcError):
        return None


def _signature(data: bytes, mime: str) -> bool:
    if mime == 'image/webp':
        return data[:4] == b'RIFF' and data[8:12] == b'WEBP'
    return data.startswith({
        'image/png': b'\x89PNG\r\n\x1a\n', 'image/jpeg': b'\xff\xd8\xff', 'image/gif': (b'GIF87a', b'GIF89a'),
    }[mime])


def load_images(root: Path | None, images: list[dict], *, encode: bool) -> list[dict]:
    result = []
    try:
        if root is None:
            raise AttachmentUnavailable()
        for image in images:
            digest, mime, size = (image[key] for key in ('sha256', 'mime', 'size'))
            path = root / f'{digest}.{EXTENSIONS[mime]}'
            if Path(image['localPath']) != path or Path(image['localPath']).name != path.name:
                raise AttachmentUnavailable()
            data = _read(path, size, exact=True)
            if not _signature(data, mime) or hashlib.sha256(data).hexdigest() != digest:
                raise AttachmentUnavailable()
            if encode:
                result.append({'type': 'base64', 'mediaType': mime, 'data': base64.b64encode(data).decode('ascii')})
    except (OSError, ValueError, RuntimeError):
        raise AttachmentUnavailable() from None
    return result
