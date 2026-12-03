"""Open and verify the daemon's owner-private Windows snapshot handles."""
from __future__ import annotations

import _winapi
from ctypes import byref, cast, create_string_buffer, c_void_p, POINTER, windll
from ctypes.wintypes import DWORD, HANDLE, WORD
import msvcrt
import os
import stat


def _private_acl(handle, *, directory: bool) -> bool:
    advapi = windll.advapi32
    token = HANDLE()
    if not advapi.OpenProcessToken(HANDLE(_winapi.GetCurrentProcess()), 0x0008, byref(token)):  # TOKEN_QUERY
        return False
    descriptor, owner, dacl = c_void_p(), c_void_p(), c_void_p()
    try:
        size = DWORD()
        advapi.GetTokenInformation(token, 1, None, 0, byref(size))  # TokenUser
        if not size.value:
            return False
        user = create_string_buffer(size.value)
        if not advapi.GetTokenInformation(token, 1, user, size, byref(size)):
            return False
        sid = c_void_p(cast(user, POINTER(c_void_p))[0])
        # SE_FILE_OBJECT; OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION.
        if advapi.GetSecurityInfo(HANDLE(handle), 1, 5, byref(owner), None, byref(dacl), None, byref(descriptor)):
            return False
        control, revision = WORD(), DWORD()
        if (not owner or not dacl or not advapi.EqualSid(owner, sid)
                or not advapi.GetSecurityDescriptorControl(descriptor, byref(control), byref(revision))
                or not control.value & 0x1000):  # SE_DACL_PROTECTED
            return False
        acl = (DWORD * 3)()  # ACL_SIZE_INFORMATION
        if not advapi.GetAclInformation(dacl, byref(acl), 12, 2):  # AclSizeInformation
            return False
        effective = inheritable = False
        for index in range(acl[0]):
            ace = c_void_p()
            if not advapi.GetAce(dacl, index, byref(ace)) or not ace:
                return False
            header, mask = cast(ace, POINTER(DWORD * 2)).contents
            # ACCESS_ALLOWED_ACE: AceType, AceFlags, AceSize, Mask, SidStart.
            if header & 0xff or not advapi.EqualSid(c_void_p(ace.value + 8), sid):
                return False
            flags = (header >> 8) & 0xff
            full_access = mask in {0x10000000, 0x001f01ff}  # GENERIC_ALL / FILE_ALL_ACCESS
            effective |= full_access and not flags & 0x08  # INHERIT_ONLY_ACE
            inheritable |= full_access and flags & 0x03 == 0x03  # OBJECT_INHERIT_ACE | CONTAINER_INHERIT_ACE
        return effective and (inheritable or not directory)
    finally:
        if descriptor:
            windll.kernel32.LocalFree(descriptor)
        _winapi.CloseHandle(token.value)


def open_private(path, *, directory: bool):
    # OPEN_REPARSE_POINT | BACKUP_SEMANTICS. Permit concurrent daemon writes to
    # other children; disallow replacing the directory while opening the child.
    flags = 0x00200000 | (0x02000000 if directory else 0)
    sharing = 3 if directory else 1  # FILE_SHARE_READ | FILE_SHARE_WRITE for directories.
    handle = _winapi.CreateFile(str(path), _winapi.GENERIC_READ, sharing, 0, _winapi.OPEN_EXISTING, flags, 0)
    try:
        attributes = (DWORD * 2)()  # FILE_ATTRIBUTE_TAG_INFO, FileAttributeTagInfo = 9.
        if (not windll.kernel32.GetFileInformationByHandleEx(HANDLE(handle), 9, byref(attributes), 8)
                or attributes[0] & stat.FILE_ATTRIBUTE_REPARSE_POINT
                or bool(attributes[0] & stat.FILE_ATTRIBUTE_DIRECTORY) != directory
                or _winapi.GetFileType(handle) != 1  # FILE_TYPE_DISK
                or not _private_acl(handle, directory=directory)):
            raise PermissionError('snapshot handle is not owner private')
        return msvcrt.open_osfhandle(handle, os.O_RDONLY | os.O_BINARY)
    except BaseException:
        _winapi.CloseHandle(handle)
        raise
