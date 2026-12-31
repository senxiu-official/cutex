use super::*;
use std::fs::OpenOptions;
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::{
    fs::{MetadataExt, OpenOptionsExt},
    process::CommandExt,
};

const ROOT: &str = "/sys/fs/cgroup";
#[path = "guardian.rs"]
mod guardian;

pub(super) fn same_identity(pid: u32) -> Check<()> {
    let peer = format!("/proc/{pid}");
    let status = |dir: &str| fs::read_to_string(format!("{dir}/status")).map_err(|_| IDENTITY);
    let a = status("/proc/self")?;
    let b = status(&peer)?;
    // Equal filter counts do not establish equal seccomp programs. There is
    // no safe general-purpose way to copy the runtime's filters here.
    if !b
        .lines()
        .any(|s| s.strip_prefix("Seccomp:").is_some_and(|v| v.trim() == "0"))
    {
        return Err("commandSandboxUnsupported");
    }
    for tag in [
        "Uid:",
        "Gid:",
        "Groups:",
        "CapInh:",
        "CapPrm:",
        "CapEff:",
        "CapBnd:",
        "CapAmb:",
        "Seccomp:",
        "Seccomp_filters:",
    ] {
        let value = a.lines().find(|s| s.starts_with(tag)).ok_or(IDENTITY)?;
        if !b.lines().any(|s| s == value) {
            return Err(IDENTITY);
        }
    }
    for ns in ["user", "mnt", "net", "pid", "ipc"] {
        let link = |dir: &str| fs::read_link(format!("{dir}/ns/{ns}")).map_err(|_| IDENTITY);
        if link("/proc/self")? != link(&peer)? {
            return Err(IDENTITY);
        }
    }
    if fs::read("/proc/self/attr/current").map_err(|_| IDENTITY)?
        != fs::read(format!("{peer}/attr/current")).map_err(|_| IDENTITY)?
    {
        return Err(IDENTITY);
    }
    Ok(())
}

pub(super) fn pin(executable: &Path, cwd: &Path) -> Check<(File, File, Value)> {
    let mut image = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(executable)
        .map_err(|_| "commandExecutableUnavailable")?;
    let workdir = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(cwd)
        .map_err(|_| "commandCwdUnverified")?;
    let exe = image.metadata().map_err(|_| CHANGED)?;
    let dir = workdir.metadata().map_err(|_| CHANGED)?;
    let mut magic = [0; 4];
    if !exe.is_file()
        || exe.mode() & 0o111 == 0
        || exe.mode() & 0o6000 != 0
        || image.read_exact(&mut magic).is_err()
        || magic != *b"\x7fELF"
    {
        return Err("commandNativeExecutableRequired");
    }
    Ok((
        image,
        workdir,
        json!([
            exe.dev(),
            exe.ino(),
            exe.len(),
            exe.ctime(),
            exe.ctime_nsec(),
            dir.dev(),
            dir.ino()
        ]),
    ))
}

fn parent() -> Check<PathBuf> {
    let groups = fs::read_to_string("/proc/self/cgroup").map_err(|_| ISOLATION)?;
    let relative = groups
        .lines()
        .find_map(|line| line.strip_prefix("0::/"))
        .ok_or(ISOLATION)?;
    if Path::new(relative)
        .components()
        .any(|part| !matches!(part, std::path::Component::Normal(_)))
    {
        return Err(ISOLATION);
    }
    let path = Path::new(ROOT).join(relative);
    let file = File::open(&path).map_err(|_| ISOLATION)?;
    let mut stat = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: the file is live and stat is read only on successful fstatfs.
    if unsafe { libc::fstatfs(file.as_raw_fd(), stat.as_mut_ptr()) } != 0
        || unsafe { stat.assume_init() }.f_type != libc::CGROUP2_SUPER_MAGIC
    {
        return Err(ISOLATION);
    }
    Ok(path)
}

pub(super) fn available() -> Check<()> {
    let parent = parent()?;
    let name = parent.join(format!(".cutex-command-probe-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&name).map_err(|_| ISOLATION)?;
    let usable = control(&name, "cgroup.procs").is_ok() && control(&name, "cgroup.kill").is_ok();
    fs::remove_dir(name).map_err(|_| ISOLATION)?;
    if usable {
        Ok(())
    } else {
        Err(ISOLATION)
    }
}

fn control(group: &Path, name: &str) -> Check<File> {
    OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(group.join(name))
        .map_err(|_| ISOLATION)
}
fn name(dir: &Path) -> Check<String> {
    Ok(format!(
        "cutex-command-{}",
        dir.file_name().and_then(|s| s.to_str()).ok_or(IO)?
    ))
}

#[derive(Serialize, Deserialize)]
struct Record {
    path: PathBuf,
    dev: u64,
    ino: u64,
}

pub(super) struct Tree {
    _guardian: guardian::Guardian,
    record: Record,
    // Pin both controls before any child is started.
    members: File,
    kill: File,
}

impl Tree {
    pub(super) fn create(dir: &Path) -> Check<Self> {
        let path = parent()?.join(name(dir)?);
        fs::create_dir(&path).map_err(|_| ISOLATION)?;
        let result = (|| {
            let metadata = path.symlink_metadata().map_err(|_| ISOLATION)?;
            let record = Record {
                path: path.clone(),
                dev: metadata.dev(),
                ino: metadata.ino(),
            };
            let members = control(&path, "cgroup.procs")?;
            let kill = control(&path, "cgroup.kill")?;
            crate::config::atomic::write_private_pretty_json_atomic(
                &dir.join("tree.json"),
                &record,
                "command group",
            )
            .map_err(|_| IO)?;
            Ok(Self {
                _guardian: guardian::Guardian::arm(&kill, &path)?,
                record,
                members,
                kill,
            })
        })();
        if result.is_err() {
            let _ = fs::remove_dir(path);
        }
        result
    }

    pub(super) fn command(&self, launch: &policy::Launch) -> Check<Command> {
        let mut cmd = Command::new(&launch.executable);
        let image = launch.image.as_raw_fd();
        let args = launch
            .argv
            .iter()
            .map(|arg| {
                std::ffi::CString::new(arg.as_bytes()).map_err(|_| "commandInvalidArguments")
            })
            .collect::<Check<Vec<_>>>()?;
        if !(1..=128).contains(&args.len()) {
            return Err("commandInvalidArguments");
        }
        let members = self.members.as_raw_fd();
        let cwd = launch.workdir.as_raw_fd();
        let owner = std::process::id() as libc::pid_t;
        // SAFETY: only async-signal-safe syscalls after fork. The borrowed
        // descriptors remain open in Tree and Launch through spawn. Writing 0
        // migrates this child before executing any requested code.
        unsafe {
            cmd.pre_exec(move || {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0) != 0
                    || libc::getppid() != owner
                    || libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0
                    || libc::syscall(
                        libc::SYS_close_range,
                        3u32,
                        u32::MAX,
                        libc::CLOSE_RANGE_CLOEXEC,
                    ) != 0
                    || libc::fchdir(cwd) != 0
                    || libc::write(members, b"0".as_ptr().cast(), 1) != 1
                {
                    return Err(io::Error::from_raw_os_error(libc::EPERM));
                }
                // Calling execvp on a malformed image can fall back to the
                // shell. Execute only this pinned descriptor, with exactly
                // the original argv and a fixed system-only PATH. On error
                // always take Command's spawn error path.
                let mut argv = [std::ptr::null::<libc::c_char>(); 129];
                for (slot, arg) in argv.iter_mut().zip(&args) {
                    *slot = arg.as_ptr();
                }
                let env = [c"PATH=/usr/bin:/bin".as_ptr(), std::ptr::null()];
                libc::syscall(
                    libc::SYS_execveat,
                    image,
                    c"".as_ptr(),
                    argv.as_ptr(),
                    env.as_ptr(),
                    libc::AT_EMPTY_PATH,
                );
                Err(io::Error::last_os_error())
            });
        }
        Ok(cmd)
    }

    pub(super) fn start(&self, cmd: &mut Command) -> Check<Child> {
        checked_operation!(ProcessStart, cmd.spawn()).map_err(|_| "commandStartFailed")
    }

    pub(super) fn stop(&self) -> Check<()> {
        remove(&self.record, &self.kill)
    }
}

fn remove(record: &Record, mut kill: &File) -> Check<()> {
    if !matches(&record.path, record)? {
        return Ok(());
    }
    kill.write_all(b"1").map_err(|_| ISOLATION)?;
    let end = Instant::now() + Duration::from_secs(2);
    loop {
        match fs::remove_dir(&record.path) {
            Ok(()) => return Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) if e.raw_os_error() == Some(libc::EBUSY) && Instant::now() < end => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(_) => return Err(ISOLATION),
        }
    }
}

fn matches(path: &Path, record: &Record) -> Check<bool> {
    match path.symlink_metadata() {
        Ok(meta) if meta.is_dir() && meta.dev() == record.dev && meta.ino() == record.ino => {
            Ok(true)
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        _ => Err(ISOLATION),
    }
}

impl Drop for Tree {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

pub(super) fn recover(dir: &Path) -> Check<()> {
    let record: Record = read_json(&dir.join("tree.json")).ok_or(ISOLATION)?;
    if !record.path.starts_with(ROOT)
        || !record.path.ends_with(name(dir)?)
        || record
            .path
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err(ISOLATION);
    }
    if !matches(&record.path, &record)? {
        return Ok(());
    }
    let kill = control(&record.path, "cgroup.kill")?;
    remove(&record, &kill)
}
