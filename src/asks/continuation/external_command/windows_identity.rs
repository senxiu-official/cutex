//! Compare security attributes rather than the ID of an individual token.
//! The only access requested on either primary token is TOKEN_QUERY.
use super::*;
use std::mem::{offset_of, size_of};
use windows_sys::Win32::Security::*;

type Sid = Vec<u8>;
#[derive(Clone, Eq, PartialEq)]
struct Identity {
    user: Sid,
    groups: Vec<(Sid, u32)>,
    privileges: Vec<(i32, u32, u32)>,
    integrity: Sid,
    elevation_type: u32,
    elevated: u32,
    has_restrictions: u32,
    app_container: u32,
    session: u32,
    logon: (i32, u32),
}

// API buffers contain pointers into themselves. Keep the aligned allocation
// stable until every SID has been range-checked and copied.
struct Info {
    storage: Vec<usize>,
    len: usize,
}

impl Info {
    fn query(token: HANDLE, class: TOKEN_INFORMATION_CLASS) -> Check<Self> {
        let mut size = 0;
        // SAFETY: this is the API's sizing call. The live token is query-only.
        unsafe { GetTokenInformation(token, class, std::ptr::null_mut(), 0, &mut size) };
        // TokenHasRestrictions can be a one-byte BOOLEAN on Windows.
        // Keep the DWORD minimum for every other information class.
        let minimum = if class == TokenHasRestrictions { 1 } else { 4 };
        if !(minimum..=1024 * 1024).contains(&size) {
            return Err(IDENTITY);
        }
        let mut storage = vec![0usize; (size as usize).div_ceil(size_of::<usize>())];
        let mut actual = 0;
        // SAFETY: storage has at least size writable bytes, pointer alignment,
        // and is not moved or resized during or after the query.
        if unsafe {
            GetTokenInformation(token, class, storage.as_mut_ptr().cast(), size, &mut actual)
        } == 0
            || !(minimum..=size).contains(&actual)
        {
            return Err(IDENTITY);
        }
        Ok(Self {
            storage,
            len: actual as usize,
        })
    }
    fn bytes(&self) -> &[u8] {
        // SAFETY: len is bounded by the initialized allocation in query.
        unsafe { std::slice::from_raw_parts(self.storage.as_ptr().cast(), self.len) }
    }
    fn field<const N: usize>(&self, at: usize) -> Check<[u8; N]> {
        self.bytes()
            .get(at..)
            .and_then(|b| b.get(..N))
            .and_then(|b| b.try_into().ok())
            .ok_or(IDENTITY)
    }
    fn scalar(&self, class: TOKEN_INFORMATION_CLASS) -> Check<u32> {
        match (class, self.len) {
            (TokenHasRestrictions, 1) => Ok(u32::from(self.field::<1>(0)?[0])),
            (_, 4) => self.word(0),
            _ => Err(IDENTITY),
        }
    }
    fn word(&self, at: usize) -> Check<u32> {
        Ok(u32::from_ne_bytes(self.field(at)?))
    }
    fn sid(&self, at: usize) -> Check<Sid> {
        let address = usize::from_ne_bytes(self.field(at)?);
        let start = address
            .checked_sub(self.storage.as_ptr() as usize)
            .ok_or(IDENTITY)?;
        let bytes = self.bytes().get(start..).ok_or(IDENTITY)?;
        if bytes.len() < 8 || bytes[0] != 1 || bytes[1] > 15 {
            return Err(IDENTITY);
        }
        bytes
            .get(..8 + 4 * usize::from(bytes[1]))
            .map(<[u8]>::to_vec)
            .ok_or(IDENTITY)
    }
    fn entries<T>(&self, offset: usize) -> Check<impl Iterator<Item = usize>> {
        let count = self.word(0)? as usize;
        if count > self.len.saturating_sub(offset) / size_of::<T>() {
            return Err(IDENTITY);
        }
        Ok((0..count).map(move |i| offset + i * size_of::<T>()))
    }
}

// TokenHasRestrictions also records past filtering, including a split
// UAC token. Accept that case only for the limited, non-elevated side.
// All three processes must still match on the filter flag, groups (including
// deny-only attributes), privileges, integrity, session and logon.
fn supported_token(
    history: u32,
    restricted: u32,
    sid_count: u32,
    container: u32,
    elevation: u32,
    elevated: u32,
) -> bool {
    restricted == 0
        && sid_count == 0
        && container == 0
        && matches!(elevation, 1..=3)
        && elevated <= 1
        && (history == 0
            || (history == 1 && elevation == TokenElevationTypeLimited as u32 && elevated == 0))
}

#[test]
fn filtered_uac_requires_limited_non_elevated_and_unrestricted_token() {
    assert!(supported_token(0, 0, 0, 0, 1, 0));
    assert!(supported_token(1, 0, 0, 0, 3, 0));
    for (history, restricted, sids, container, elevation, elevated) in [
        (1, 1, 0, 0, 3, 0),
        (1, 0, 1, 0, 3, 0),
        (1, 0, 0, 1, 3, 0),
        (1, 0, 0, 0, 1, 0),
        (1, 0, 0, 0, 2, 1),
        (1, 0, 0, 0, 3, 1),
        (2, 0, 0, 0, 3, 0),
        (0, 1, 0, 0, 1, 0),
    ] {
        assert!(!supported_token(
            history, restricted, sids, container, elevation, elevated
        ));
    }
}

fn identity(process: HANDLE) -> Check<Identity> {
    let mut handle = std::ptr::null_mut();
    // SAFETY: process is a live owned or pseudo handle. On success this call
    // returns an owned token handle that is closed on every return path.
    if unsafe { OpenProcessToken(process, TOKEN_QUERY, &mut handle) } == 0 {
        return Err(IDENTITY);
    }
    let token = unsafe { OwnedHandle::from_raw_handle(handle) };
    let query = |class| Info::query(token.as_raw_handle(), class);
    let scalar = |class| query(class)?.scalar(class);
    let stats = query(TokenStatistics)?;
    if stats.len != size_of::<TOKEN_STATISTICS>() {
        return Err(IDENTITY);
    }
    let logon_at = offset_of!(TOKEN_STATISTICS, AuthenticationId);
    let logon = (stats.word(logon_at + 4)? as i32, stats.word(logon_at)?);
    let user = query(TokenUser)?.sid(offset_of!(TOKEN_USER, User))?;
    let integrity = query(TokenIntegrityLevel)?.sid(offset_of!(TOKEN_MANDATORY_LABEL, Label))?;
    let group_info = query(TokenGroups)?;
    let mut groups = Vec::new();
    for at in group_info.entries::<SID_AND_ATTRIBUTES>(offset_of!(TOKEN_GROUPS, Groups))? {
        groups.push((
            group_info.sid(at)?,
            group_info.word(at + offset_of!(SID_AND_ATTRIBUTES, Attributes))?,
        ));
    }
    groups.sort_unstable();
    let privileges_info = query(TokenPrivileges)?;
    let mut privileges = Vec::new();
    for at in
        privileges_info.entries::<LUID_AND_ATTRIBUTES>(offset_of!(TOKEN_PRIVILEGES, Privileges))?
    {
        privileges.push((
            privileges_info.word(at + 4)? as i32,
            privileges_info.word(at)?,
            privileges_info.word(at + offset_of!(LUID_AND_ATTRIBUTES, Attributes))?,
        ));
    }
    privileges.sort_unstable();
    let result = Identity {
        user,
        groups,
        privileges,
        integrity,
        logon,
        elevation_type: scalar(TokenElevationType)?,
        elevated: scalar(TokenElevation)?,
        has_restrictions: scalar(TokenHasRestrictions)?,
        app_container: scalar(TokenIsAppContainer)?,
        session: scalar(TokenSessionId)?,
    };
    if !supported_token(
        result.has_restrictions,
        scalar(TokenIsRestricted)?,
        query(TokenRestrictedSids)?.word(0)?,
        result.app_container,
        result.elevation_type,
        result.elevated,
    ) {
        return Err(IDENTITY);
    }
    let modified = offset_of!(TOKEN_STATISTICS, ModifiedId);
    if stats.field::<8>(modified)? != query(TokenStatistics)?.field::<8>(modified)? {
        return Err(IDENTITY);
    }
    Ok(result)
}

pub(super) fn verify(process: HANDLE) -> Check<()> {
    // SAFETY: the pseudo handle is valid for the lifetime of the caller.
    if identity(unsafe { GetCurrentProcess() })? == identity(process)? {
        Ok(())
    } else {
        Err(IDENTITY)
    }
}

#[test]
fn malformed_query_data_cannot_prove_identity() {
    let info = Info {
        storage: vec![usize::MAX; 3],
        len: 16,
    };
    assert!(info.sid(0).is_err());
    assert!(info.entries::<SID_AND_ATTRIBUTES>(8).is_err());
    assert!(info.word(14).is_err());
    assert!(Info::query(std::ptr::null_mut(), TokenUser).is_err());
}

#[test]
fn token_filter_history_accepts_boolean_and_dword_only() {
    let mut info = Info {
        storage: vec![1],
        len: 1,
    };
    assert_eq!(info.scalar(TokenHasRestrictions), Ok(1));
    assert!(info.scalar(TokenIsRestricted).is_err());
    assert!(info.scalar(TokenElevation).is_err());
    for len in [0, 2, 3, 5] {
        info.len = len;
        assert!(info.scalar(TokenHasRestrictions).is_err());
    }
    info.len = 4;
    assert_eq!(info.scalar(TokenHasRestrictions), Ok(1));
    info.len = 1;
    info.storage[0] = 0;
    assert_eq!(info.scalar(TokenHasRestrictions), Ok(0));
}
