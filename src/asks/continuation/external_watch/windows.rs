//! Native wait handles only. The IO features of windows-sys 0.61 are enabled
//! by the locked mio dependency (tokio net). No shell, WMI or event polling.
use super::*;
use std::{
    cell::UnsafeCell,
    fs::{File, OpenOptions},
    io,
    mem::size_of,
    os::windows::{
        fs::OpenOptionsExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    },
    path::{Component, Path, Prefix},
    ptr::{null, null_mut},
    sync::Arc,
};
use windows_sys::Win32::{
    Foundation::{
        ERROR_INVALID_PARAMETER, ERROR_NOTIFY_ENUM_DIR, FILETIME, HANDLE, WAIT_OBJECT_0,
        WAIT_TIMEOUT,
    },
    Security::{GetTokenInformation, TokenStatistics, TOKEN_QUERY, TOKEN_STATISTICS},
    Storage::FileSystem::*,
    System::{
        Threading::*,
        WindowsProgramming::DRIVE_FIXED,
        IO::{CancelIoEx, GetOverlappedResult, OVERLAPPED},
    },
};

fn event() -> Check<OwnedHandle> {
    // SAFETY: unnamed manual-reset event, private to this monitor.
    let event = unsafe { CreateEventW(null(), 1, 0, null()) };
    if event.is_null() {
        return Err(IO);
    }
    Ok(unsafe { OwnedHandle::from_raw_handle(event) })
}

pub(super) struct Signal(Arc<OwnedHandle>);
impl Signal {
    pub fn new(cancel: &Cancel) -> Check<Self> {
        let signal = Arc::new(event()?);
        let weak = Arc::downgrade(&signal);
        cancel.on_cancel(move || {
            if let Some(handle) = weak.upgrade() {
                // SAFETY: the Arc keeps the event alive until SetEvent returns.
                unsafe {
                    SetEvent(handle.as_raw_handle());
                }
            }
        });
        Ok(Self(signal))
    }

    fn ready(&self, handle: &OwnedHandle, ctx: &Context) -> Check<bool> {
        let handles = [self.0.as_raw_handle(), handle.as_raw_handle()];
        loop {
            let remaining = left(ctx);
            if remaining.is_zero() {
                return Ok(false);
            }
            let millis = remaining.as_millis().clamp(1, (u32::MAX - 1) as u128) as u32;
            // SAFETY: handles borrows both live handles for the duration.
            match unsafe { WaitForMultipleObjects(2, handles.as_ptr(), 0, millis) } {
                WAIT_OBJECT_0 => return Ok(false),
                1 => return Ok(true),
                WAIT_TIMEOUT => continue,
                _ => return Err(IO),
            }
        }
    }
}

pub(super) struct Process {
    handle: OwnedHandle,
    pub started: u64,
}
impl Process {
    pub fn wait(&self, ctx: &Context, cancel: &Cancel) -> Check<()> {
        Signal::new(cancel)?.ready(&self.handle, ctx)?;
        Ok(())
    }
}

// FILETIME creation values already include the epoch and are never converted
// to rounded wall-clock seconds. A process identity is also scoped to logon.
pub(super) fn boot() -> Check<String> {
    // Never infer exit just because the observing daemon changed logon.
    // Compare the actual handle creation time even across reboots.
    Ok("windows-filetime".into())
}
fn logon(handle: HANDLE) -> Check<(i32, u32)> {
    let mut token = null_mut();
    // SAFETY: the caller supplies a live process handle or current pseudo-handle.
    if unsafe { OpenProcessToken(handle, TOKEN_QUERY, &mut token) } == 0 {
        return Err(DENIED);
    }
    let token = unsafe { OwnedHandle::from_raw_handle(token) };
    let mut stats = TOKEN_STATISTICS::default();
    let mut bytes = 0;
    let size = size_of::<TOKEN_STATISTICS>() as u32;
    if unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            TokenStatistics,
            (&mut stats as *mut TOKEN_STATISTICS).cast(),
            size,
            &mut bytes,
        )
    } == 0
        || bytes != size
    {
        return Err(DENIED);
    }
    Ok((
        stats.AuthenticationId.HighPart,
        stats.AuthenticationId.LowPart,
    ))
}
fn pair(hi: u32, lo: u32) -> u64 {
    (u64::from(hi) << 32) | u64::from(lo)
}
fn ticks(t: FILETIME) -> u64 {
    pair(t.dwHighDateTime, t.dwLowDateTime)
}

pub(super) fn process(pid: u32) -> Check<Option<Process>> {
    // SAFETY: no terminate/write rights; the handle pins the exact instance.
    let raw = unsafe {
        OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE,
            0,
            pid,
        )
    };
    if raw.is_null() {
        return if io::Error::last_os_error().raw_os_error() == Some(ERROR_INVALID_PARAMETER as i32)
        {
            Ok(None)
        } else {
            Err(PROCESS)
        };
    }
    let handle = unsafe { OwnedHandle::from_raw_handle(raw) };
    match unsafe { WaitForSingleObject(raw, 0) } {
        WAIT_OBJECT_0 => return Ok(None),
        WAIT_TIMEOUT => {}
        _ => return Err(PROCESS),
    }
    if logon(raw)? != logon(unsafe { GetCurrentProcess() })? {
        return Err(DENIED);
    }
    let [mut birth, mut exit, mut kernel, mut user] = [FILETIME::default(); 4];
    if unsafe { GetProcessTimes(raw, &mut birth, &mut exit, &mut kernel, &mut user) } == 0 {
        return Err(PROCESS);
    }
    Ok(Some(Process {
        handle,
        started: ticks(birth),
    }))
}

fn info(file: &File) -> Check<BY_HANDLE_FILE_INFORMATION> {
    let mut stat = BY_HANDLE_FILE_INFORMATION::default();
    let raw = file.as_raw_handle();
    // SAFETY: stat has the exact Win32 layout, file stays open.
    if unsafe { GetFileType(raw) } != FILE_TYPE_DISK
        || unsafe { GetFileInformationByHandle(raw, &mut stat) } == 0
        || stat.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
    {
        return Err(DENIED);
    }
    Ok(stat)
}

fn valid_name(text: &str) -> bool {
    let upper = text
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end()
        .to_ascii_uppercase();
    !text.ends_with([' ', '.'])
        && !text.contains(':')
        && !matches!(
            upper.as_str(),
            "CON" | "NUL" | "PRN" | "AUX" | "CONIN$" | "CONOUT$"
        )
        && !["COM", "LPT"].iter().any(|prefix| {
            upper.strip_prefix(prefix).is_some_and(|s| {
                matches!(
                    s,
                    "0" | "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
                )
            })
        })
}

pub(super) struct Parent {
    path: PathBuf,
    // Pin every checked ancestor against rename until the watch and stamp
    // are acquired. None of these pins is retained while waiting.
    _pins: Vec<File>,
}

impl Parent {
    pub fn open(root: &Path, relative: &Path) -> Check<Self> {
        if !root.is_absolute()
            || relative.is_absolute()
            || relative.as_os_str().to_string_lossy().contains('~')
        {
            return Err(DENIED);
        }
        let path = root.join(relative);
        let mut components = path.components();
        let Some(Component::Prefix(prefix)) = components.next() else {
            return Err(DENIED);
        };
        let Prefix::Disk(drive) = prefix.kind() else {
            return Err(DENIED);
        };
        if components.next() != Some(Component::RootDir)
            || !components
                .all(|c| matches!(c,Component::Normal(s) if s.to_str().is_some_and(valid_name)))
        {
            return Err(DENIED);
        }
        let root = [drive as u16, 58, 92, 0];
        // SAFETY: NUL-terminated drive root, no UNC, device or mapped drives.
        if unsafe { GetDriveTypeW(root.as_ptr()) } != DRIVE_FIXED {
            return Err(DENIED);
        }
        let mut dirs = path.parent().ok_or(DENIED)?.ancestors().collect::<Vec<_>>();
        dirs.reverse();
        let mut pins = Vec::new();
        for dir in dirs {
            let pin = OpenOptions::new()
                .access_mode(if path.parent() == Some(dir) {
                    FILE_READ_ATTRIBUTES | FILE_LIST_DIRECTORY
                } else {
                    FILE_READ_ATTRIBUTES
                })
                .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
                .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
                .open(dir)
                .map_err(|_| DENIED)?;
            if info(&pin)?.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY == 0 {
                return Err(DENIED);
            }
            pins.push(pin);
        }
        Ok(Self { path, _pins: pins })
    }

    pub fn stamp(&self) -> Check<Option<Stamp>> {
        let file = match OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&self.path)
        {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(DENIED),
        };
        let stat = info(&file)?;
        if stat.nNumberOfLinks != 1 || stat.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY != 0 {
            return Err(DENIED);
        }
        Ok(Some(Stamp {
            volume: u64::from(stat.dwVolumeSerialNumber),
            file: pair(stat.nFileIndexHigh, stat.nFileIndexLow),
            size: pair(stat.nFileSizeHigh, stat.nFileSizeLow),
            modified: ticks(stat.ftLastWriteTime) as i64,
            fraction: 0,
        }))
    }

    pub fn watch(&self) -> Check<Watch> {
        let dir = OpenOptions::new()
            .access_mode(FILE_LIST_DIRECTORY | FILE_READ_ATTRIBUTES)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .custom_flags(
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_OVERLAPPED,
            )
            .open(self.path.parent().ok_or(DENIED)?)
            .map_err(|_| DENIED)?;
        info(&dir)?;
        let event = event()?;
        let op = OVERLAPPED {
            hEvent: event.as_raw_handle(),
            ..Default::default()
        };
        let mut watch = Watch {
            dir,
            event,
            pending: false,
            op: Box::new(UnsafeCell::new(op)),
            buf: Box::new(UnsafeCell::new([0; 4096])),
        };
        watch.arm()?;
        Ok(watch)
    }
}

pub(super) struct Watch {
    dir: File,
    event: OwnedHandle,
    pending: bool,
    // Stable addresses for the entire overlapped request, including cancellation.
    op: Box<UnsafeCell<OVERLAPPED>>,
    buf: Box<UnsafeCell<[u32; 4096]>>,
}
impl Watch {
    fn arm(&mut self) -> Check<()> {
        let mask = FILE_NOTIFY_CHANGE_FILE_NAME
            | FILE_NOTIFY_CHANGE_DIR_NAME
            | FILE_NOTIFY_CHANGE_SIZE
            | FILE_NOTIFY_CHANGE_LAST_WRITE
            | FILE_NOTIFY_CHANGE_CREATION
            | FILE_NOTIFY_CHANGE_ATTRIBUTES
            | FILE_NOTIFY_CHANGE_SECURITY;
        // SAFETY: both boxes are pinned by ownership, untouched until completion.
        if unsafe {
            ReadDirectoryChangesW(
                self.dir.as_raw_handle(),
                self.buf.get().cast(),
                size_of::<[u32; 4096]>() as u32,
                0,
                mask,
                null_mut(),
                self.op.get(),
                None,
            )
        } == 0
        {
            return Err(IO);
        }
        self.pending = true;
        Ok(())
    }
    pub fn wait(&mut self, ctx: &Context, signal: &Signal) -> Check<()> {
        if signal.ready(&self.event, ctx)? {
            let mut bytes = 0;
            // SAFETY: the event has signalled. A zero byte completion or
            // ERROR_NOTIFY_ENUM_DIR means overflow. Both require a fresh scan.
            let result = unsafe {
                GetOverlappedResult(self.dir.as_raw_handle(), self.op.get(), &mut bytes, 1)
            };
            self.pending = false;
            if result == 0
                && io::Error::last_os_error().raw_os_error() != Some(ERROR_NOTIFY_ENUM_DIR as i32)
            {
                return Err(IO);
            }
        }
        Ok(())
    }
}
impl Drop for Watch {
    fn drop(&mut self) {
        if self.pending {
            let mut bytes = 0;
            // SAFETY: drain even when CancelIoEx loses to a normal completion.
            // Never release the buffer while the kernel can still write it.
            unsafe {
                CancelIoEx(self.dir.as_raw_handle(), self.op.get());
                GetOverlappedResult(self.dir.as_raw_handle(), self.op.get(), &mut bytes, 1);
            }
        }
    }
}
