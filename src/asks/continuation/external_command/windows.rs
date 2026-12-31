//! A private kill-on-close job. Only NUL and the one output pipe cross the
//! handle boundary. No shell, daemon environment or inherited job handle.
use super::*;
use crate::platform::{private_fs, windows_job as job, windows_spawn};
use std::fs::OpenOptions;
use std::os::windows::{
    ffi::OsStrExt,
    fs::{MetadataExt, OpenOptionsExt},
    io::{AsRawHandle, FromRawHandle, OwnedHandle},
    process::ExitStatusExt,
};
use windows_sys::Win32::{
    Foundation::{HANDLE, WAIT_OBJECT_0},
    Storage::FileSystem::{FILE_FLAG_BACKUP_SEMANTICS, FILE_SHARE_READ, FILE_SHARE_WRITE},
    System::{JobObjects::IsProcessInJob, Threading::*},
};

pub(super) fn validate_path(path: &Path, executable: bool) -> Check<()> {
    use std::path::{Component, Prefix};
    let mut parts = path.components();
    let local = matches!(parts.next(), Some(Component::Prefix(prefix))
        if matches!(prefix.kind(), Prefix::Disk(_) | Prefix::VerbatimDisk(_)));
    if !local
        || !path.is_absolute()
        || parts.any(|part| part.as_os_str().encode_wide().any(|c| c == 58))
        || (executable
            && !path
                .extension()
                .is_some_and(|s| s.eq_ignore_ascii_case("exe")))
    {
        return Err(if executable {
            "commandNativeExecutableRequired"
        } else {
            "commandCwdUnverified"
        });
    }
    Ok(())
}

#[path = "windows_identity.rs"]
mod windows_identity;

fn environment() -> Check<Vec<u16>> {
    use std::os::windows::ffi::OsStringExt;
    use windows_sys::Win32::System::SystemInformation::GetSystemWindowsDirectoryW;
    let mut buffer = vec![0u16; 32768];
    // SAFETY: the OS receives the exact number of writable UTF-16 units.
    let len =
        unsafe { GetSystemWindowsDirectoryW(buffer.as_mut_ptr(), buffer.len() as u32) } as usize;
    if len == 0 || len >= buffer.len() {
        return Err("commandEnvironmentUnavailable");
    }
    let root = PathBuf::from(std::ffi::OsString::from_wide(&buffer[..len]));
    let temp = std::env::temp_dir();
    for path in [&root, &temp] {
        validate_path(path, false).map_err(|_| "commandEnvironmentUnavailable")?;
        if !path.is_dir() {
            return Err("commandEnvironmentUnavailable");
        }
    }
    // Fixed names in case-insensitive sort order. Never copy the daemon's
    // environment block, PATH, profile paths, provider variables or secrets.
    let mut block = Vec::new();
    for (key, path) in [
        ("SystemRoot=", &root),
        ("TEMP=", &temp),
        ("TMP=", &temp),
        ("windir=", &root),
    ] {
        block.extend(key.encode_utf16());
        block.extend(path.as_os_str().encode_wide());
        block.push(0);
    }
    block.push(0);
    Ok(block)
}

pub(super) fn same_identity(pid: u32) -> Check<()> {
    // SAFETY: query only the live handler. No credentials are adopted.
    unsafe {
        let raw = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
        if raw.is_null() {
            return Err(IDENTITY);
        }
        let process = OwnedHandle::from_raw_handle(raw);
        windows_identity::verify(process.as_raw_handle())?;
    }
    Ok(())
}

pub(super) fn pin(executable: &Path, cwd: &Path) -> Check<(File, File, Value)> {
    validate_path(executable, true)?;
    validate_path(cwd, false)?;
    let image = OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .open(executable)
        .map_err(|_| "commandExecutableUnavailable")?;
    let workdir = OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
        .open(cwd)
        .map_err(|_| "commandCwdUnverified")?;
    let meta = image.metadata().map_err(|_| CHANGED)?;
    if !meta.is_file() || !workdir.metadata().is_ok_and(|m| m.is_dir()) {
        return Err(CHANGED);
    }
    let id = |file: &File| {
        private_fs::identity(file)
            .map(|i| i.publication_key())
            .map_err(|_| CHANGED)
    };
    let proof = json!([
        id(&image)?,
        meta.file_size(),
        meta.last_write_time(),
        id(&workdir)?
    ]);
    Ok((image, workdir, proof))
}

fn quote(line: &mut Vec<u16>, arg: &std::ffi::OsStr) {
    if !line.is_empty() {
        line.push(32)
    }
    line.push(34);
    let mut count = 0;
    for ch in arg.encode_wide() {
        if ch == 92 {
            count += 1;
            continue;
        }
        line.extend(std::iter::repeat_n(
            92,
            if ch == 34 { 2 * count + 1 } else { count },
        ));
        count = 0;
        line.push(ch);
    }
    line.extend(std::iter::repeat_n(92, 2 * count));
    line.push(34);
}
pub(super) struct Worker(OwnedHandle);
impl Worker {
    pub(super) fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        let mut code = 0;
        let handle = self.0.as_raw_handle();
        // SAFETY: this worker owns the live process handle throughout the wait.
        unsafe {
            if WaitForSingleObject(handle, INFINITE) != WAIT_OBJECT_0
                || GetExitCodeProcess(handle, &mut code) == 0
            {
                return Err(std::io::Error::last_os_error());
            }
        }
        Ok(std::process::ExitStatus::from_raw(code))
    }
}

pub(super) struct Tree(OwnedHandle);
#[cfg(test)]
pub(super) fn job_collision_refused() -> bool {
    let name = format!("cutex-command-{}", uuid::Uuid::new_v4());
    let _owned = Tree::named(&name).unwrap();
    matches!(Tree::named(&name), Err(ISOLATION))
}
impl Tree {
    pub(super) fn create(_: &Path) -> Check<Self> {
        Self::named(&format!("cutex-command-{}", uuid::Uuid::new_v4()))
    }
    fn named(name: &str) -> Check<Self> {
        job::create_agent_job(name).map(Self).map_err(|_| ISOLATION)
    }
    pub(super) fn start(
        &self,
        launch: &policy::Launch,
        writer: std::io::PipeWriter,
    ) -> Check<Worker> {
        checked_operation!(ProcessStart, self.create_worker(launch, writer))
            .map_err(|_| "commandStartFailed")
    }
    fn create_worker(
        &self,
        launch: &policy::Launch,
        writer: std::io::PipeWriter,
    ) -> anyhow::Result<Worker> {
        let null = windows_spawn::inheritable(&File::open("NUL")?)?;
        let pipe = windows_spawn::inheritable(&File::from(OwnedHandle::from(writer)))?;
        let mut handles = [null.as_raw_handle(), pipe.as_raw_handle()];
        let mut jobs = [self.0.as_raw_handle()];
        let mut attributes = windows_spawn::Attributes::new(2)?;
        attributes.set(PROC_THREAD_ATTRIBUTE_HANDLE_LIST as usize, &mut handles)?;
        attributes.set(PROC_THREAD_ATTRIBUTE_JOB_LIST as usize, &mut jobs)?;
        let wide = |path: &Path| {
            path.as_os_str()
                .encode_wide()
                .chain([0])
                .collect::<Vec<_>>()
        };
        let exe = wide(&launch.executable);
        let cwd = wide(&launch.cwd);
        let mut line = Vec::new();
        for arg in &launch.argv {
            quote(&mut line, arg.as_ref());
        }
        line.push(0);
        let env = environment().map_err(anyhow::Error::msg)?;
        // SAFETY: every buffer and the handle/job attributes live through
        // CreateProcessW. The job is attached atomically, including on crash
        // before ResumeThread. Only resume after checking the actual image.
        unsafe {
            let mut startup: STARTUPINFOEXW = std::mem::zeroed();
            startup.StartupInfo.cb = std::mem::size_of_val(&startup) as u32;
            startup.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
            startup.StartupInfo.hStdInput = handles[0];
            startup.StartupInfo.hStdOutput = handles[1];
            startup.StartupInfo.hStdError = handles[1];
            startup.lpAttributeList = attributes.ptr();
            let mut info: PROCESS_INFORMATION = std::mem::zeroed();
            anyhow::ensure!(
                CreateProcessW(
                    exe.as_ptr(),
                    line.as_mut_ptr(),
                    std::ptr::null(),
                    std::ptr::null(),
                    1,
                    windows_spawn::DETACHED_CREATION_FLAGS | CREATE_SUSPENDED,
                    env.as_ptr().cast(),
                    cwd.as_ptr(),
                    &startup.StartupInfo,
                    &mut info
                ) != 0,
                "command start failed"
            );
            let process = OwnedHandle::from_raw_handle(info.hProcess);
            let thread = OwnedHandle::from_raw_handle(info.hThread);
            let mut attached = 0;
            if IsProcessInJob(process.as_raw_handle(), jobs[0], &mut attached) == 0 || attached == 0
            {
                TerminateProcess(process.as_raw_handle(), 1);
                anyhow::bail!("command job unavailable")
            }
            windows_identity::verify(process.as_raw_handle()).map_err(anyhow::Error::msg)?;
            let mut buf = vec![0u16; 32768];
            let mut len = buf.len() as u32;
            anyhow::ensure!(
                QueryFullProcessImageNameW(process.as_raw_handle(), 0, buf.as_mut_ptr(), &mut len)
                    != 0,
                "missing child image"
            );
            let actual = File::open(String::from_utf16(&buf[..len as usize])?)?;
            anyhow::ensure!(
                private_fs::identity(&actual)
                    .ok()
                    .is_some_and(|id| Some(id) == private_fs::identity(&launch.image).ok()),
                "image changed"
            );
            anyhow::ensure!(
                ResumeThread(thread.as_raw_handle()) == 1,
                "cannot resume child"
            );
            Ok(Worker(process))
        }
    }
    pub(super) fn stop(&self) -> Check<()> {
        job::terminate_job(&self.0).map_err(|_| ISOLATION)?;
        if !checked_operation!(
            ProcessWait,
            job::wait_for_job_empty(&self.0, Duration::from_secs(2))
        )
        .map_err(|_| ISOLATION)?
        {
            return Err(ISOLATION);
        }
        Ok(())
    }
}

pub(super) fn available() -> Check<()> {
    environment()?;
    Tree::create(Path::new("")).map(drop)
}
// The parent held the only job handle. Never open a named object by a stale
// name on recovery: the OS already killed that job on last handle close.
pub(super) fn recover(_: &Path) -> Check<()> {
    Ok(())
}
