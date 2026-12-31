//! A release-bound entry point. No URL, key, command or archive supplied by the caller.
mod capacity;
mod operation;
use super::{
    archive, control, integrity, keys,
    layout::Layout,
    manifest::{self, MigrationClass, Mode, ReleaseManifest},
    minisign::{self, PublicKey},
    service::{self, Exec, InstallOptions, RealExec, ServiceNames},
    source::{Source, DEFAULT_SOURCE},
    stage::{self, LocalRuntimes, MANIFEST_FILE},
    state::{self, OperationLock, PackageRun, Phase, Run, Settings, State},
};
use crate::build_info;
use anyhow::{bail, ensure, Context, Result};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    time::Duration,
};

struct Target<'a> {
    release: &'a str,
    commit: &'a str,
    source: &'a Source,
    keys: &'a [PublicKey],
    probe: &'a dyn Fn(&Path, &[&str]) -> Result<String>,
}

/// Snapshot of a signed archive, passed to installation only after the probes agree.
/// A caller-supplied service install label cannot authorize a renamed pair.
pub(super) struct VerifiedPayload<'a> {
    release: &'a str,
    manifest: &'a [u8],
    signature: &'a str,
    archive_sha256: &'a str,
    files: std::collections::BTreeMap<String, String>,
}

impl VerifiedPayload<'_> {
    pub(super) fn verify(&self, dir: &Path, release: &str) -> Result<()> {
        ensure!(release == self.release, "安装版本与已验证清单不符");
        ensure!(
            integrity::file_hashes_in_for_release(dir, release)? == self.files
                && fs::read(dir.join(MANIFEST_FILE))? == self.manifest
                && fs::read(dir.join("manifest.json.minisig"))? == self.signature.as_bytes(),
            "安装文件已改变"
        );
        Ok(())
    }

    pub(super) fn record(&self, layout: &Layout, release: &str) -> Result<()> {
        self.verify(&layout.release_dir(release), release)?;
        integrity::record(
            layout,
            release,
            integrity::SOURCE_STAGE,
            self.files.clone(),
            Some(self.manifest),
            Some(self.archive_sha256),
        )
    }
}

/// A dangling link is evidence of an existing object too. Only a genuinely
/// missing path may select the default source or an empty upgrade state.
fn ordinary(path: &Path, directory: bool) -> Result<bool> {
    let meta = match fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e.into()),
    };
    #[cfg(windows)]
    ensure!(
        std::os::windows::fs::MetadataExt::file_attributes(&meta) & 0x400 == 0,
        "安装记录包含重解析点"
    );
    ensure!(
        if directory {
            meta.is_dir()
        } else {
            meta.is_file()
        },
        "安装目录或文件类型异常"
    );
    Ok(true)
}

const RESTORING: &str = "pendingOnlineRestoration";

fn check_run(run: &Run, following: bool) -> Result<()> {
    super::layout::ensure_label(&run.run_id, "run")?;
    // Quiescing publishes the restoration obligation after each offline RPC.
    // Only a reader following the live apply may observe it as progress.
    let valid = run.extra.get(RESTORING).is_none_or(|pending| {
        following
            && run.kind == state::RunKind::Apply
            && run.mode == Mode::Full
            && (run.requested_by.as_deref() == Some("bootstrap")
                || run.package_run == PackageRun::During)
            && run.phase != Phase::Queued
            && !run.phase.terminal()
            && run.finished_at.is_none()
            && pending.as_array().is_some_and(|ids| {
                !ids.is_empty() && ids.iter().all(|id| id.as_str().is_some_and(|s| !s.is_empty()))
            })
    });
    ensure!(
        run.phase != Phase::NeedsOwner && run.needs_owner.is_none() && valid,
        "上次升级需要恢复，请先核对运行码 {}",
        run.run_id
    );
    Ok(())
}

fn read_update(layout: &Layout, expected: &Run) -> Result<Run> {
    read_receipts(layout, expected, true)
}

fn read_receipts(layout: &Layout, expected: &Run, recheck: bool) -> Result<Run> {
    ordinary(&layout.runs_dir(), true)?;
    ordinary(&layout.run_dir(&expected.run_id), true)?;
    let latest = State::try_load(layout)?.run;
    let saved = state::try_read_run(layout, &expected.run_id)?;
    let current = latest.filter(|r| r.run_id == expected.run_id);
    for observed in current.iter().chain(&saved) {
        ensure!(
            control::transaction::same_plan(expected, observed),
            "升级记录不一致，运行码 {}",
            expected.run_id
        );
        check_run(observed, true)?;
    }
    if current.iter().chain(&saved).any(|r| r.extra.contains_key(RESTORING)) {
        // A successor's lock cannot vouch for an old run.json. Neither a
        // stale PID nor an abandoned checkpoint grants recovery authority.
        let live = saved.is_some()
            && current.as_ref().and_then(|r| r.runner_pid)
                .and_then(crate::platform::process::process_liveness) == Some(true)
            && OperationLock::try_held(layout)?;
        if !live && recheck {
            // The runner could have published its final receipt and exited
            // between reading state.json and probing the operation lock.
            return read_receipts(layout, expected, false);
        }
        ensure!(live, "上次升级需要恢复，请先核对运行码 {}", expected.run_id);
    }
    // record_run publishes state first. Use run.json if a later operation
    // has already replaced the state pointer. Never reconcile a different run.
    current
        .or(saved)
        .with_context(|| format!("无法读取升级记录，运行码 {}", expected.run_id))
}

fn pending(layout: &Layout, target: &str) -> Result<Option<Run>> {
    ensure!(
        layout.base.is_absolute()
            && ordinary(&layout.base, true)?
            && ordinary(&layout.install_record_path(), false)?,
        "缺少受管安装记录"
    );
    ensure!(
        !ordinary(&layout.base.join(FAILED_MARKER), false)?,
        "上次新装失败，请核对安装记录后修复"
    );
    ordinary(&layout.upgrade_dir(), true)?;
    ordinary(&layout.lock_path(), false)?;
    ordinary(&layout.state_path(), false)?;
    let state = State::try_load(layout).context("升级状态损坏")?;
    let Some(run) = state.run else {
        return Ok(None);
    };
    check_run(&run, true)?;
    if run.phase.terminal() {
        return Ok(None);
    }
    ensure!(
        run.kind == state::RunKind::Apply && run.to_release == target,
        "已有其他升级进行中 {}",
        run.run_id
    );
    if run.extra.contains_key(RESTORING) {
        return read_update(layout, &run).map(Some);
    }
    Ok(Some(run))
}

fn public_source(layout: &Layout, default: &Source) -> Result<Source> {
    let installed = layout.verify_install()?;
    ensure!(ordinary(&layout.releases_dir(), true)?, "缺少安装记录");
    stage::require_public_upgrade(layout)?;
    ordinary(&layout.settings_path(), false)?;
    let settings = Settings::try_load(layout)?;
    let channel = if settings.channel.is_empty() && installed.channel.is_empty() {
        build_info::channel()
    } else if settings.channel.is_empty() {
        &installed.channel
    } else {
        &settings.channel
    };
    ensure!(
        build_info::normalize_channel(channel) == Some("release"),
        "此引导程序仅支持公开通道"
    );
    // The launcher is always verified at its compiled root. The installation
    // may explicitly pin a different public mirror, including an offline one.
    match settings.source {
        Some(source) => Source::parse(&source).context("已配置的升级源无效"),
        None => Ok(default.clone()),
    }
}

fn probe_program(exe: &Path, args: &[&str]) -> Result<String> {
    stage::run_probe(exe, args, Duration::from_secs(60))
}

impl Target<'_> {
    fn verify_launcher(&self, exe: &Path) -> Result<()> {
        manifest::check_release_label(self.release)?;
        let name = format!(
            "cutex-bootstrap-{}{}.minisig",
            manifest::platform_key(),
            std::env::consts::EXE_SUFFIX
        );
        let sig = self
            .source
            .fetch(&manifest::release_tag(self.release), &name, 4096)?;
        minisign::verify_file(self.keys, exe, std::str::from_utf8(&sig)?)
            .context("引导程序签名无效，请从官方发布页重新下载")?;
        Ok(())
    }

    fn check(&self, m: &ReleaseManifest) -> Result<()> {
        m.validate("release")?;
        ensure!(
            self.commit.len() == 40
                && self.commit.bytes().all(|c| c.is_ascii_hexdigit())
                && m.cutex.release == self.release
                && m.cutex.commit == self.commit,
            "发布版本或源码提交不匹配"
        );
        m.cutex_artifact()?;
        Ok(())
    }

    fn verify_pair(&self, layout: &Layout, release: &str) -> Result<()> {
        let record_path = integrity::record_path(layout, release);
        ensure!(
            ordinary(&layout.release_dir(release), true)?
                && ordinary(record_path.parent().unwrap(), true)?
                && ordinary(&record_path, false)?,
            "缺少文件校验记录"
        );
        integrity::verify_executable(layout, self.keys, release)?;
        let record = integrity::read(layout, release).context("缺少文件校验记录")?;
        ensure!(
            matches!(
                record.source.as_str(),
                integrity::SOURCE_STAGE | integrity::SOURCE_SERVICE_INSTALL
            ) && record.files == integrity::file_hashes(layout, release)?,
            "安装文件与记录不符"
        );
        Ok(())
    }

    fn verify_target(&self, layout: &Layout) -> Result<()> {
        self.check(&stage::staged_manifest(layout, self.keys, self.release)?)?;
        self.verify_pair(layout, self.release)
    }

    fn prepare(&self, layout: &Layout, local: &LocalRuntimes) -> Result<()> {
        if let Some(run) = pending(layout, self.release)? {
            bail!("已有升级进行中 {}", run.run_id)
        }
        let source = public_source(layout, self.source)?;
        let _guard = OperationLock::try_acquire(layout)?.context("正在执行另一项升级")?;
        if let Some(run) = pending(layout, self.release)? {
            bail!("已有升级进行中 {}", run.run_id)
        }
        ensure!(
            source == public_source(layout, self.source)?,
            "升级来源已改变"
        );
        let current = &layout.active_release()?;
        self.verify_pair(layout, current)
            .context("无法验证回退版本，已保留原安装")?;
        let staged = stage::stage_checked(
            layout,
            &source,
            self.keys,
            "release",
            self.release,
            local,
            |m| {
                self.check(m)?;
                let plan = manifest::classify(m, Some(current), stage::runtime_changes(m, local))?;
                ensure!(
                    plan.below_floor.is_none(),
                    "请先升级到最低兼容版本 {:?}",
                    plan.below_floor
                );
                ensure!(
                    plan.class != MigrationClass::OneWay,
                    "目标包含不可回退的迁移，未执行升级"
                );
                Ok(())
            },
        )?;
        ensure!(
            staged.preflight_ok,
            "升级预检失败，原服务未停止。请核对空间、版本与数据库。失败项 {:?}",
            staged
                .preflight
                .iter()
                .filter(|c| !c.ok)
                .map(|c| &c.name)
                .collect::<Vec<_>>()
        );
        self.verify_target(layout)
    }

    fn upgrade(&self, layout: &Layout) -> Result<()> {
        if let Some(run) = pending(layout, self.release)? {
            follow(layout, run, self.keys)?;
            public_source(layout, self.source)?;
            return self.verify_target(layout);
        }
        public_source(layout, self.source)?;
        if layout.active_release()? == self.release {
            self.verify_target(layout)?;
            println!("已安装目标版本 {}", self.release);
            return Ok(());
        }
        self.prepare(layout, &LocalRuntimes::read())?;
        let run = control::prepare_apply(
            layout,
            self.keys,
            &control::ApplyRequest {
                release: Some(self.release.to_owned()),
                mode: Some(Mode::Full),
                package_run: Some(PackageRun::None),
                requested_by: Some("bootstrap".into()),
                ..Default::default()
            },
        )?;
        println!(
            "运行码 {}。将等待当前工作完成，自动处理在线会话，期间桌面可能断连。",
            run.run_id
        );
        ensure!(
            run.kind == state::RunKind::Apply && run.to_release == self.release,
            "已有其他升级进行中 {}",
            run.run_id
        );
        follow(layout, control::start(layout, self.keys, run)?, self.keys)?;
        self.verify_target(layout)
    }

    fn with_payload(
        &self,
        layout: &Layout,
        units: Option<&Path>,
        install: impl FnOnce(&InstallOptions, &VerifiedPayload<'_>) -> Result<()>,
    ) -> Result<()> {
        let (m, bytes, signature) = stage::fetch_manifest(
            self.source,
            self.keys,
            "release",
            &manifest::release_tag(self.release),
            None,
        )?;
        self.check(&m)?;
        let pair = m.cutex_program_pair()?;
        let artifact = m.cutex_artifact()?;
        let parent = layout.base.parent().context("安装路径无效")?;
        stage::space::require_space(parent, capacity::download_budget(artifact.size)?)?;
        fs::create_dir_all(parent)?;
        let temp = parent.join(format!(".cutex-download-{}", uuid::Uuid::new_v4()));
        private_dir(&temp)?;
        let result = (|| {
            let archive = temp.join("pair.tar.gz");
            self.source.download(
                artifact.tag.as_ref().unwrap_or(&m.tag()),
                &artifact.name,
                &archive,
                artifact.size,
                &artifact.sha256,
            )?;
            let src = temp.join("verified");
            let entries = archive::unpack_tar_gz_file_with_budget(
                &archive,
                &src,
                stage::space::unpack_budget(&temp)?,
            )?;
            pair.verify_archive(&entries)?;
            let payload = VerifiedPayload {
                release: self.release,
                manifest: &bytes,
                signature: &signature,
                archive_sha256: &artifact.sha256,
                files: integrity::file_hashes_in_for_release(&src, self.release)?,
            };
            fs::write(src.join(MANIFEST_FILE), &bytes)?;
            fs::write(src.join("manifest.json.minisig"), &signature)?;
            let exe = src.join(pair.main_name());
            let probe = |args: &[&str]| (self.probe)(&exe, args);
            let version = probe(&["--version"])?;
            ensure!(
                version
                    .trim_end()
                    .ends_with(&format!("({}, {})", self.release, &self.commit[..7])),
                "程序与清单不匹配"
            );
            let status: serde_json::Value =
                serde_json::from_str(&probe(&["upgrade", "selftest", "--json"])?)?;
            ensure!(status["ok"] == true, "新版本自检失败");
            payload.verify(&src, self.release)?;
            let opts = InstallOptions {
                base: layout.base.clone(),
                source_dir: src,
                channel: "release".into(),
                no_start: true,
                dry_run: false,
                force: false,
                release: self.release.into(),
                unit_dir: units.map(Path::to_owned),
                names: ServiceNames::for_install()?,
                // The default home only (`run` refuses a custom one). The units clear
                // CUTEX_HOME, so a systemd --user environment (environment.d) cannot point
                // the services at a home this launcher did not check and seed. Not the
                // absolute path: a service manager with another spelling of HOME would
                // read it as an independent instance, which refuses the default ports.
                cutex_home: Some(PathBuf::new()),
            };
            install(&opts, &payload)
        })();
        let _ = fs::remove_dir_all(temp);
        result
    }
}

fn private_dir(path: &Path) -> Result<()> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(path)?;
    #[cfg(windows)]
    crate::platform::private_fs::secure_directory(path)?;
    Ok(())
}

fn follow(layout: &Layout, run: Run, keys: &[PublicKey]) -> Result<()> {
    follow_with(layout, run, keys, || {
        std::thread::sleep(Duration::from_secs(1));
        Ok(())
    })
}

fn follow_with(
    layout: &Layout,
    mut run: Run,
    keys: &[PublicKey],
    mut wait: impl FnMut() -> Result<()>,
) -> Result<()> {
    use crate::config::identity::{Decision, Intent, Origin, Request};
    let mut req = Request::current(Intent::Recover)?;
    req.run_id = Some(run.run_id.clone());
    let mut last = None;
    loop {
        check_run(&run, true)?;
        ensure!(
            run.kind == state::RunKind::Apply,
            "已有其他升级进行中 {}",
            run.run_id
        );
        if last != Some(run.phase) {
            println!("{}  {}", run.run_id, run.phase.as_str());
            last = Some(run.phase);
        }
        if run.phase.terminal() {
            ensure!(
                run.phase == Phase::Committed,
                "升级未完成，状态 {}，运行码 {}",
                run.phase.as_str(),
                run.run_id
            );
            ensure!(
                layout.active_release()? == run.to_release,
                "当前安装与完成记录不一致"
            );
            return Ok(());
        }
        wait()?;
        if !OperationLock::try_held(layout)? {
            // The runner may have committed since the previous poll. Read
            // the receipt before considering recovery of a quiesced host.
            if run.extra.contains_key(RESTORING) {
                run = read_update(layout, &run)?;
                continue;
            }
            match super::identity::plan(&req)? {
                Decision::Resume(r) => {
                    ensure!(
                        r.run_id == run.run_id
                            && r.to_release == run.to_release
                            && r.from_release == run.from_release
                            && r.origin == Origin::Public,
                        "升级计划不一致，运行码 {}",
                        run.run_id
                    );
                    run = control::resume(layout, keys, &r.run_id)?;
                    continue;
                }
                Decision::Blocked(reason) => {
                    bail!("原升级需要恢复 ({reason:?})，运行码 {}", run.run_id)
                }
                _ => {}
            }
        }
        run = read_update(layout, &run)?;
    }
}

pub fn run() -> Result<()> {
    ensure!(
        cfg!(any(windows, target_os = "linux")) && std::env::consts::ARCH == "x86_64",
        "仅支持 Windows/Linux x64"
    );
    ensure!(
        std::env::args_os().len() == 1,
        "请直接运行引导程序，无需命令参数"
    );
    ensure!(
        build_info::channel() == "release" && !cfg!(debug_assertions),
        "需要官方发行构建"
    );
    let source = Source::parse(DEFAULT_SOURCE)?;
    let keys = keys::trusted_keys();
    let target = Target {
        release: build_info::RELEASE.context("缺少版本")?,
        commit: build_info::COMMIT.context("缺少提交")?,
        source: &source,
        keys: &keys,
        probe: &probe_program,
    };
    println!("TethysUNE Core {} · 校验引导程序和发行包", target.release);
    target.verify_launcher(&std::env::current_exe()?)?;
    use crate::config::identity::{Intent, Request};
    let request = Request::current(Intent::Install)?;
    let probe = |layout: &Layout| {
        use super::runner::Host;
        super::host::RealHost::for_install(layout, layout.base.join(".bootstrap-cancel"))
            .and_then(|host| host.snapshot())
    };
    let ready = Ready {
        wait: Duration::from_secs(90),
        probe: &probe,
    };
    operation::Installer {
        request: &request,
        exec: &RealExec,
        ready: &ready,
        units: None,
        require_space: &stage::space::require_space,
    }
    .dispatch(&target)
}

struct FreshHomes<'a> {
    active: &'a Path,
    user: &'a Path,
}

/// How a new install starts its services and decides they are up.
struct Ready<'a> {
    /// How long the management service may take to answer.
    wait: Duration,
    /// One readiness check of the started management service.
    probe: &'a dyn Fn(&Layout) -> Result<super::runner::Snapshot>,
}

impl Ready<'_> {
    fn verify(&self, t: &Target<'_>, layout: &Layout) -> Result<()> {
        let deadline = std::time::Instant::now() + self.wait;
        loop {
            match (self.probe)(layout) {
                Ok(snapshot) => {
                    ensure!(
                        snapshot.runs_release(t.release)
                            && snapshot.commit.as_deref() == Some(t.commit),
                        "启动的服务与安装版本不符"
                    );
                    return Ok(());
                }
                Err(e) if std::time::Instant::now() >= deadline => {
                    return Err(e.context("管理服务启动超时"))
                }
                Err(_) => std::thread::sleep(Duration::from_secs(1)),
            }
        }
    }
}

const CONFIG_FILE: &str = "config.json";
const CODEX_HOME: &str = "codex-home";
const CODEX_CONFIG: &str = "config.toml";

/// What [`seed_home`] wrote into the (checked, empty or missing) data home before the
/// first start. The token values stay in memory only to undo exactly this write.
struct Seed {
    home: PathBuf,
    created_home: bool,
    created_codex: bool,
    created_toml: bool,
    config: Vec<u8>,
    tokens: [(&'static str, String); 2],
}

/// Create `path` with `bytes` unless it exists: owner-only from the first byte, written
/// in full beside it, then linked into place (a link never replaces an existing file).
fn write_private_new(path: &Path, bytes: &[u8]) -> Result<()> {
    let temp = path.with_file_name(format!(
        ".{}.{}.new",
        CONFIG_FILE,
        uuid::Uuid::new_v4().simple()
    ));
    #[cfg(windows)]
    let mut file = crate::platform::private_fs::create_new_private_file(&temp)
        .with_context(|| format!("无法创建私有文件 {}", temp.display()))?;
    #[cfg(unix)]
    let mut file = {
        use std::os::unix::fs::OpenOptionsExt;
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temp)
            .with_context(|| format!("无法创建私有文件 {}", temp.display()))?
    };
    let result = file
        .write_all(bytes)
        .and_then(|()| file.sync_all())
        .map_err(anyhow::Error::from)
        .and_then(|()| {
            drop(file);
            fs::hard_link(&temp, path).map_err(|e| match e.kind() {
                std::io::ErrorKind::AlreadyExists => {
                    anyhow::anyhow!("{} 已存在，未覆盖", path.display())
                }
                _ => anyhow::Error::new(e).context(format!(
                    "无法创建 {}：数据目录所在的文件系统需要支持硬链接（FAT、exFAT 和部分网络盘不支持）",
                    path.display()
                )),
            })
        });
    let _ = fs::remove_file(&temp);
    result
}

/// The first configuration of a new data home, as `cutex instance init` makes its two
/// credentials (config/instance.rs): a Management root token, which the installer's
/// readiness check, `cutex management pair` and the desktop's local discovery need, and a
/// different Agent Bus token, so the bus (started first) and the Management API agree.
/// No ports: the default home serves the default ports. Nothing is printed.
fn seed_home(home: &Path) -> Result<Seed> {
    let created_home = !home.try_exists()?;
    if created_home {
        private_dir(home).with_context(|| format!("无法创建数据目录 {}", home.display()))?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let metadata = fs::symlink_metadata(home)?;
        ensure!(
            metadata.is_dir()
                && metadata.uid() == unsafe { libc::geteuid() }
                && metadata.mode() & 0o077 == 0,
            "bootstrap data directory must be private and owned by the current user"
        );
    }
    #[cfg(windows)]
    crate::platform::private_fs::secure_directory(home)
        .with_context(|| format!("无法设置数据目录权限 {}", home.display()))?;
    let management = crate::config::instance::generate_secret("management");
    let bus = format!(
        "cutex-agent-{}",
        crate::config::instance::generate_secret("agent-bus")
    );
    ensure!(management != bus, "生成的凭据相同");
    let config = serde_json::to_vec_pretty(&serde_json::json!({
        "agent_bus_enabled": true,
        "agent_bus_token": bus,
        "management_api_token": management,
    }))?;
    let mut seed = Seed {
        home: home.to_owned(),
        created_home,
        created_codex: false,
        created_toml: false,
        config,
        tokens: [
            ("management_api_token", management),
            ("agent_bus_token", bus),
        ],
    };
    let result = (|| -> Result<()> {
        write_private_new(&home.join(CONFIG_FILE), &seed.config)?;
        let codex = home.join(CODEX_HOME);
        if !ordinary(&codex, true)? {
            private_dir(&codex)?;
            seed.created_codex = true;
        }
        let toml = codex.join(CODEX_CONFIG);
        if !ordinary(&toml, false)? {
            fs::File::create_new(&toml)?;
            seed.created_toml = true;
        }
        Ok(())
    })();
    if let Err(error) = result {
        return Err(match unseed(&seed) {
            Ok(()) => error,
            Err(undo) => error.context(format!("未能撤回首次配置：{undo:#}")),
        });
    }
    Ok(seed)
}

/// Undo [`seed_home`] after a failed install: our config is removed when unchanged; a
/// config the service rewrote keeps its other settings but loses the two credentials
/// this installer made (they belong to services that no longer exist); the empty
/// `codex-home/config.toml` and the directories this installer created go when still empty.
/// Keep all other service writes at their original paths.
fn unseed(seed: &Seed) -> Result<()> {
    let config = seed.home.join(CONFIG_FILE);
    ensure!(ordinary(&seed.home, true)?, "数据目录已改变");
    ordinary(&config, false)?;
    match fs::read(&config) {
        Ok(bytes) if bytes == seed.config => fs::remove_file(&config)?,
        Ok(bytes) => {
            if let Ok(serde_json::Value::Object(mut map)) =
                serde_json::from_slice::<serde_json::Value>(&bytes)
            {
                let before = map.len();
                for (key, value) in &seed.tokens {
                    if map.get(*key).and_then(|v| v.as_str()) == Some(value.as_str()) {
                        map.remove(*key);
                    }
                }
                if map.len() != before {
                    crate::config::atomic::write_private_bytes_atomic(
                        &config,
                        &serde_json::to_vec_pretty(&serde_json::Value::Object(map))?,
                    )?;
                }
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e).with_context(|| format!("无法读取 {}", config.display())),
    }
    let codex = seed.home.join(CODEX_HOME);
    let toml = codex.join(CODEX_CONFIG);
    if seed.created_toml
        && ordinary(&codex, true)?
        && ordinary(&toml, false)?
        && fs::metadata(&toml)?.len() == 0
    {
        fs::remove_file(&toml)?;
    }
    let empty = |dir: &Path| fs::read_dir(dir).is_ok_and(|mut entries| entries.next().is_none());
    if seed.created_codex && empty(&codex) {
        fs::remove_dir(&codex)?;
    }
    if seed.created_home && empty(&seed.home) {
        fs::remove_dir(&seed.home)?;
    }
    Ok(())
}

const FAILED_MARKER: &str = ".cutex-bootstrap-failed";

fn has_data(home: &Path) -> Result<bool> {
    let meta = match fs::symlink_metadata(home) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        result => result.with_context(|| format!("无法检查数据目录 {}", home.display()))?,
    };
    #[cfg(windows)]
    let link = std::os::windows::fs::MetadataExt::file_attributes(&meta) & 0x400 != 0;
    #[cfg(not(windows))]
    let link = meta.is_symlink();
    ensure!(
        !link && meta.is_dir(),
        "数据目录 {} 不是普通目录，已停止新装",
        home.display()
    );
    Ok(fs::read_dir(home)
        .and_then(|mut entries| entries.next().transpose())
        .with_context(|| format!("无法读取数据目录 {}", home.display()))?
        .is_some())
}

fn check_fresh_homes(homes: &FreshHomes<'_>) -> Result<()> {
    // Service managers need not inherit the launcher's environment.
    for home in [
        homes.active,
        &homes.user.join(".cutex"),
        &homes.user.join(".tethys-une"),
        &homes.user.join(".codez-cli"),
        &homes.user.join(".codex-codez"),
    ] {
        if has_data(home)? {
            ensure!(
                !home.join(FAILED_MARKER).try_exists()?,
                "数据目录 {} 有上次新装失败的残留。请保留现场并核对原运行码。",
                home.display()
            );
            bail!("数据目录 {} 已有数据。已停止新装，未启动服务或迁移数据。已有手动部署请沿用原升级方式，或先自行备份并改用空数据目录。", home.display());
        }
    }
    Ok(())
}

/// Preserve the original installation root, including the lock and evidence.
/// Moving an entire home after a failed start can hide an existing instance
/// and make the next bootstrap silently create different credentials.
fn preserve_failed_install(base: &Path) -> Result<()> {
    ensure!(ordinary(base, true)?, "安装目录已改变");
    write_private_new(&base.join(FAILED_MARKER), b"needs-owner\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::upgrade::{minisign::test_key::TestKey, stage::fixtures::*};

    // The Windows service checks consult the process environment even when
    // the installer has an explicit user home and a fake task scheduler.
    #[cfg(windows)]
    fn isolate_app_data(root: &Path) -> impl Drop {
        use std::{env, ffi::OsString};

        struct Restore([(&'static str, Option<OsString>); 3]);
        impl Drop for Restore {
            fn drop(&mut self) {
                for (key, value) in &self.0 {
                    match value {
                        Some(value) => env::set_var(key, value),
                        None => env::remove_var(key),
                    }
                }
            }
        }

        let local = root.join("AppData").join("Local");
        let roaming = root.join("AppData").join("Roaming");
        fs::create_dir_all(&local).unwrap();
        fs::create_dir_all(&roaming).unwrap();
        let restore = Restore(
            ["LOCALAPPDATA", "APPDATA", "RUNTIME_HOST_STATE_DIR"]
                .map(|key| (key, env::var_os(key))),
        );
        env::set_var("LOCALAPPDATA", local);
        env::set_var("APPDATA", roaming);
        // Even an empty override signals a private runtime-host.
        env::remove_var("RUNTIME_HOST_STATE_DIR");
        restore
    }

    fn fixture(f: impl FnOnce(&Target<'_>, &Path, &TestKey, &ReleaseManifest)) {
        fixture_for("r241", f)
    }

    fn fixture_for(release: &str, f: impl FnOnce(&Target<'_>, &Path, &TestKey, &ReleaseManifest)) {
        #[cfg(windows)]
        let _lock = crate::config::paths::test_home_env_lock();
        let root = temp("bootstrap");
        #[cfg(windows)]
        let app_data = isolate_app_data(&root);
        let key = TestKey::new(43);
        let keys = [key.public()];
        let m = publish(&root, &key, release, 42, None, |_| {}).manifest;
        let source = Source::Dir { root: root.clone() };
        // Windows cannot execute the shell payload used in these signed test archives.
        #[cfg(windows)]
        let probe = |exe: &Path, args: &[&str]| -> Result<String> {
            ensure!(
                fs::read(exe)? == fake_cutex(release, &m.cutex.commit, true),
                "unexpected fixture"
            );
            match args {
                ["--version"] => Ok(format!("cutex 0.1.0 ({release}, {})", &m.cutex.commit[..7])),
                ["upgrade", "selftest", "--json"] => Ok(r#"{"ok":true}"#.into()),
                _ => bail!("unexpected probe"),
            }
        };
        #[cfg(not(windows))]
        let probe = probe_program;
        let target = Target {
            release,
            commit: &m.cutex.commit,
            source: &source,
            keys: &keys,
            probe: &probe,
        };
        f(&target, &root, &key, &m);
        #[cfg(windows)]
        drop(app_data);
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn fresh_refuses_existing_state_without_touching_it() {
        fixture(|_, root, _, _| {
            let layout = Layout::at(root.join("new"));
            let custom = root.join("custom");
            let homes = FreshHomes {
                active: &custom,
                user: root,
            };
            for name in [
                "custom",
                ".tethys-une",
                ".cutex",
                ".codez-cli",
                ".codex-codez",
            ] {
                let data = root.join(name);
                fs::create_dir(&data).unwrap();
                check_fresh_homes(&homes).unwrap();
                let file = data.join(".existing");
                fs::write(&file, b"keep").unwrap();
                let error = check_fresh_homes(&homes).unwrap_err();
                assert!(error.to_string().contains("原升级方式"), "{error:#}");
                assert!(!layout.base.exists());
                assert_eq!(fs::read(&file).unwrap(), b"keep");
                assert_eq!(fs::read_dir(&data).unwrap().count(), 1);
                fs::remove_file(file).unwrap();
                let child = data.join("empty");
                fs::create_dir(&child).unwrap();
                assert!(check_fresh_homes(&homes).is_err());
                fs::remove_dir(child).unwrap();
            }
        });
    }

    #[test]
    fn failed_start_keeps_roots_and_blocks_silent_replacement() {
        fixture(|t, root, _, _| {
            let layout = installed_layout("r240", 41);
            let data = root.join(".tethys-une");
            let legacy = root.join(".cutex");
            for home in [&data, &legacy] {
                fs::create_dir(home).unwrap();
                fs::write(home.join("state"), b"keep").unwrap();
            }
            preserve_failed_install(&layout.base).unwrap();
            assert!(t
                .upgrade(&layout)
                .unwrap_err()
                .to_string()
                .contains("上次新装失败"));
            assert_eq!(layout.active_release().unwrap(), "r240");
            for home in [&data, &legacy] {
                assert_eq!(fs::read(home.join("state")).unwrap(), b"keep");
            }
        });
    }

    #[test]
    fn pre_start_failure_leaves_newly_arrived_data_in_place() {
        let root = temp("failed-before-start");
        let data = root.join(".cutex");
        let homes = FreshHomes {
            active: &data,
            user: &root,
        };
        let base = root.join("app");
        fs::create_dir(&base).unwrap();
        check_fresh_homes(&homes).unwrap();
        fs::create_dir(&data).unwrap();
        fs::write(data.join("other"), b"keep").unwrap();
        preserve_failed_install(&base).unwrap();
        assert_eq!(fs::read(data.join("other")).unwrap(), b"keep");
        fs::File::create_new(data.join(FAILED_MARKER)).unwrap();
        assert!(check_fresh_homes(&homes)
            .unwrap_err()
            .to_string()
            .contains("上次新装失败"));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn fresh_rejects_non_directory_and_links() {
        let root = temp("fresh-link");
        let file = root.join("state");
        fs::write(&file, b"keep").unwrap();
        assert!(has_data(&file).is_err());
        let link = root.join("linked");
        let target = root.join("empty");
        fs::create_dir(&target).unwrap();
        crate::platform::shared_assets::link_directory(&target, &link).unwrap();
        assert!(has_data(&link).is_err());
        #[cfg(windows)]
        fs::remove_dir(&link).unwrap();
        #[cfg(unix)]
        fs::remove_file(&link).unwrap();
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn launcher_requires_signature_for_exact_bytes() {
        fixture(|t, root, key, _| {
            let exe = root.join("installer");
            fs::write(&exe, b"launcher").unwrap();
            let sig = root.join("cutex-r241").join(format!(
                "cutex-bootstrap-{}{}.minisig",
                manifest::platform_key(),
                std::env::consts::EXE_SUFFIX
            ));
            assert!(t.verify_launcher(&exe).is_err());
            fs::write(&sig, key.sign(b"launcher", true, "bootstrap")).unwrap();
            t.verify_launcher(&exe).unwrap();
            fs::write(&exe, b"changed").unwrap();
            assert!(t.verify_launcher(&exe).is_err());
        });
    }
    #[test]
    fn fresh_probe_requires_exact_release_and_successful_selftest() {
        fixture(|t, root, _, _| {
            let layout = Layout::at(root.join("apps"));
            for release in ["r2410", "r241"] {
                let probe = |_: &Path, args: &[&str]| -> Result<String> {
                    if args == ["--version"] {
                        return Ok(format!("0.3.0 ({release}, {})", &t.commit[..7]));
                    }
                    ensure!(release == "r241", "unexpected probe");
                    Ok(r#"{"ok":false}"#.into())
                };
                let target = Target {
                    probe: &probe,
                    ..*t
                };
                let err = target
                    .with_payload(&layout, None, |_, _| panic!("unexpected registration"))
                    .unwrap_err();
                let reason = if release == "r241" {
                    "自检失败"
                } else {
                    "程序与清单不匹配"
                };
                assert!(err.to_string().contains(reason), "{err:#}");
                assert!(!layout.base.exists());
            }
        });
    }
    #[test]
    fn signed_bootstrap_rejects_wrong_missing_mixed_or_duplicate_programs_before_probing() {
        use crate::upgrade::archive::writer::{tar_gz, Item};
        use crate::upgrade::program_pair::ProgramPair;

        let old = ProgramPair::for_release("0.3.1").unwrap();
        let new = ProgramPair::for_release("0.3.2").unwrap();
        for (release, names) in [
            ("0.3.1", new.names().to_vec()),
            ("0.3.2", old.names().to_vec()),
            ("0.3.2", vec![new.main_name()]),
            ("0.3.2", vec![new.facade_name()]),
            (
                "0.3.2",
                vec![new.main_name(), new.facade_name(), old.main_name()],
            ),
            (
                "0.3.2",
                vec![new.main_name(), new.facade_name(), new.main_name()],
            ),
        ] {
            fixture_for(release, |t, root, key, _| {
                let entries: Vec<_> = names
                    .iter()
                    .map(|name| Item::File {
                        path: name,
                        data: b"synthetic",
                        mode: 0o755,
                    })
                    .collect();
                let bytes = tar_gz(&entries);
                publish(root, key, release, 42, None, |m| {
                    let dir = root.join(m.tag());
                    let artifact = m
                        .cutex
                        .artifacts
                        .get_mut(&manifest::platform_key())
                        .unwrap();
                    fs::write(dir.join(&artifact.name), &bytes).unwrap();
                    artifact.sha256 = manifest::sha256_hex(&bytes);
                    artifact.size = bytes.len() as u64;
                });
                let layout = Layout::at(root.join("apps"));
                let target = Target {
                    probe: &|_, _| panic!("must reject archive before probing"),
                    ..*t
                };
                let err = target
                    .with_payload(&layout, None, |_, _| panic!("unexpected registration"))
                    .unwrap_err();
                assert!(format!("{err:#}").contains("backend program"), "{err:#}");
                assert!(!layout.base.exists());
            });
        }
    }

    #[test]
    fn renamed_bootstrap_rechecks_both_programs_after_probing() {
        fixture_for("0.3.2", |t, root, _, m| {
            let pair = m.cutex_program_pair().unwrap();
            let probe = |exe: &Path, args: &[&str]| -> Result<String> {
                assert_eq!(exe.file_name().unwrap(), pair.main_name());
                if args == ["--version"] {
                    return Ok(format!("TethysUNE Core (0.3.2, {})", &t.commit[..7]));
                }
                assert_eq!(args, ["upgrade", "selftest", "--json"]);
                fs::write(exe.with_file_name(pair.facade_name()), b"replaced")?;
                Ok(r#"{"ok":true}"#.into())
            };
            let target = Target {
                probe: &probe,
                ..*t
            };
            let layout = Layout::at(root.join("apps"));
            let err = target
                .with_payload(&layout, None, |_, _| panic!("unexpected registration"))
                .unwrap_err();
            assert!(err.to_string().contains("安装文件已改变"), "{err:#}");
            assert!(!layout.base.exists());
        });
    }

    #[test]
    fn invalid_manifest_or_payload_never_installs() {
        fixture(|t, root, _, m| {
            let base = Layout::at(root.join("new"));
            let tag = root.join(m.tag());
            for file in [
                &m.cutex_artifact().unwrap().name[..],
                "manifest.json.minisig",
            ] {
                fs::write(tag.join(file), b"not signed content").unwrap();
                assert!(t
                    .with_payload(&base, None, |_, _| panic!("unverified payload"))
                    .is_err());
                assert!(!base.base.exists());
            }
        });
    }
    #[test]
    fn wrong_commit_sequence_and_one_way_are_refused() {
        fixture(|t, root, key, m| {
            let layout = installed_layout("r240", 41);
            let local = LocalRuntimes::default();
            assert!(Target {
                commit: &"a".repeat(40),
                ..*t
            }
            .prepare(&layout, &local)
            .is_err());
            publish(root, key, "r241", 40, None, |_| {});
            assert!(t.prepare(&layout, &local).is_err());
            publish(root, key, "r241", 42, None, |p| {
                p.cutex.migrations.push(manifest::fixtures::migration(
                    "unsafe",
                    "r241",
                    MigrationClass::OneWay,
                ))
            });
            assert!(t
                .prepare(&layout, &local)
                .unwrap_err()
                .to_string()
                .contains("不可回退"));
            assert!(!layout.release_dir(&m.cutex.release).exists());
            assert_eq!(layout.active_release().unwrap(), "r240");
        });
    }
    #[test]
    fn only_follow_the_same_unblocked_apply() {
        fixture(|t, _, _, _| {
            let layout = installed_layout("r240", 41);
            let mut run = Run::new(
                state::RunKind::Apply,
                "r240",
                t.release,
                Mode::Full,
                MigrationClass::ReloadSafe,
                60,
                PackageRun::None,
            );
            let save = |r: &Run| {
                State {
                    run: Some(r.clone()),
                    ..State::default()
                }
                .save(&layout)
                .unwrap()
            };
            save(&run);
            assert_eq!(
                pending(&layout, t.release).unwrap().unwrap().run_id,
                run.run_id
            );
            assert!(pending(&layout, "r242")
                .unwrap_err()
                .to_string()
                .contains(&run.run_id));
            run.kind = state::RunKind::Rollback;
            save(&run);
            assert!(t
                .upgrade(&layout)
                .unwrap_err()
                .to_string()
                .contains(&run.run_id));
            run.kind = state::RunKind::Apply;
            run.extra
                .insert("pendingOnlineRestoration".into(), true.into());
            save(&run);
            assert!(t
                .upgrade(&layout)
                .unwrap_err()
                .to_string()
                .contains(&run.run_id));
            run.extra.clear();
            run.phase = Phase::NeedsOwner;
            save(&run);
            assert!(t
                .upgrade(&layout)
                .unwrap_err()
                .to_string()
                .contains(&run.run_id));
            assert!(!layout.lock_path().exists());
        });
    }

    #[test]
    fn follow_is_read_only_across_a_new_state_pointer() {
        let layout = installed_layout("r240", 41);
        let mut run = Run::new(
            state::RunKind::Apply,
            "r239",
            "r240",
            Mode::Full,
            MigrationClass::ReloadSafe,
            60,
            PackageRun::None,
        );
        run.enter(Phase::Committed, None);
        state::record_run(&layout, &run).unwrap();
        let mut next = Run::new(
            state::RunKind::Apply,
            "r240",
            "r241",
            Mode::Full,
            MigrationClass::ReloadSafe,
            60,
            PackageRun::None,
        );
        next.created_at = "invalid".into();
        state::record_run(&layout, &next).unwrap();
        let before = fs::read(layout.state_path()).unwrap();
        assert_eq!(read_update(&layout, &run).unwrap(), run);
        assert_eq!(before, fs::read(layout.state_path()).unwrap());
        let mut bad = run.clone();
        bad.to_release = "r242".into();
        fs::write(
            layout.run_dir(&run.run_id).join("run.json"),
            serde_json::to_vec(&bad).unwrap(),
        )
        .unwrap();
        assert!(read_update(&layout, &run).is_err());
        fs::remove_dir_all(&layout.base).unwrap();
    }

    #[test]
    fn bad_state_or_channel_does_not_start_even_same_version_repair() {
        fixture(|t, _, _, _| {
            let layout = installed_layout(t.release, 42);
            for bytes in [b"{".as_slice(), br#"{"schema":"unknown"}"#] {
                fs::write(layout.state_path(), bytes).unwrap();
                assert!(t
                    .upgrade(&layout)
                    .unwrap_err()
                    .to_string()
                    .contains("升级状态"));
                assert_eq!(fs::read(layout.state_path()).unwrap(), bytes);
            }
            fs::remove_file(layout.state_path()).unwrap();
            for channel in ["main", "typo"] {
                Settings {
                    channel: channel.into(),
                    ..Settings::default()
                }
                .save(&layout)
                .unwrap();
                assert!(t
                    .upgrade(&layout)
                    .unwrap_err()
                    .to_string()
                    .contains("公开通道"));
            }
            assert!(!layout.lock_path().exists());
        });
    }

    #[cfg(unix)]
    #[test]
    fn reject_foreign_selector_and_dangling_records() {
        use std::os::unix::fs::symlink;
        fixture(|t, root, _, _| {
            let layout = installed_layout("r240", 41);
            for path in [
                layout.settings_path(),
                layout.state_path(),
                layout.lock_path(),
            ] {
                symlink(root.join("absent"), &path).unwrap();
                assert!(t.upgrade(&layout).is_err());
                fs::remove_file(&path).unwrap();
            }
            fs::remove_file(layout.current_link()).unwrap();
            symlink(root.join("r240"), layout.current_link()).unwrap();
            assert!(t.upgrade(&layout).is_err());
            assert!(!layout.lock_path().exists());
            assert!(!root.join("absent").exists());
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn pinned_mirror_must_supply_the_release() {
        fixture(|t, root, _, _| {
            let layout = installed_layout("r240", 41);
            let local = LocalRuntimes::default();
            let missing = Source::Dir {
                root: root.join("missing"),
            };
            Settings {
                source: Some(missing.display()),
                ..Settings::default()
            }
            .save(&layout)
            .unwrap();
            assert!(t.prepare(&layout, &local).is_err());
            assert!(!layout.release_dir(t.release).exists());
            Settings {
                source: Some(t.source.display()),
                ..Settings::default()
            }
            .save(&layout)
            .unwrap();
            let before = fs::read(layout.settings_path()).unwrap();
            Target {
                source: &missing,
                ..*t
            }
            .prepare(&layout, &local)
            .unwrap();
            assert_eq!(before, fs::read(layout.settings_path()).unwrap());
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn signed_managed_stage_leaves_old_selection_and_settings_intact() {
        fixture(|t, _, _, _| {
            let layout = installed_layout("r240", 41);
            let mut settings = Settings::default();
            settings.extra.insert("ownerPreference".into(), true.into());
            settings.save(&layout).unwrap();
            let modules = layout.base.join("components/state.json");
            fs::create_dir_all(modules.parent().unwrap()).unwrap();
            let bytes = br#"{"modules":{"first":{"enabled":true},"second":{"enabled":false}}}"#;
            fs::write(&modules, bytes).unwrap();
            let old = fs::read(layout.settings_path()).unwrap();
            t.prepare(&layout, &LocalRuntimes::default()).unwrap();
            assert_eq!(layout.active_release().unwrap(), "r240");
            assert_eq!(old, fs::read(layout.settings_path()).unwrap());
            assert_eq!(bytes.as_slice(), fs::read(modules).unwrap());
            integrity::verify_executable(&layout, t.keys, t.release).unwrap();
            fs::write(layout.release_executable(t.release), b"tampered").unwrap();
            assert!(integrity::verify_executable(&layout, t.keys, t.release).is_err());
        });
    }

    fn config_map(home: &Path) -> serde_json::Map<String, serde_json::Value> {
        match serde_json::from_slice(&fs::read(home.join(CONFIG_FILE)).unwrap()).unwrap() {
            serde_json::Value::Object(map) => map,
            other => panic!("config is not an object: {other}"),
        }
    }

    /// A seeded data home as the services, `cutex management pair` and the desktop's
    /// local discovery read it: two different credentials, owner-only, default ports.
    fn assert_seeded(home: &Path) -> [String; 2] {
        let path = home.join(CONFIG_FILE);
        let config: crate::profiles::model::CodezConfig =
            serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        let root = crate::management::service::management_root_credential(&config, None)
            .expect("the management credential the readiness check and pairing need")
            .to_owned();
        let bus = config
            .agent_bus_token
            .clone()
            .expect("agent bus credential");
        assert_ne!(root, bus);
        assert!(root.len() == 64 && root.bytes().all(|b| b.is_ascii_hexdigit()));
        assert!(bus.starts_with("cutex-agent-") && bus.len() == 12 + 64);
        let map = config_map(home);
        for port in ["management_port", "agent_bus_port"] {
            assert!(
                !map.contains_key(port),
                "the default home serves the default ports"
            );
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
            assert_eq!(fs::metadata(home).unwrap().permissions().mode() & 0o077, 0);
        }
        #[cfg(windows)]
        crate::platform::private_fs::validate_private_file(&fs::File::open(&path).unwrap())
            .expect("owner-only config");
        assert!(home.join(CODEX_HOME).join(CODEX_CONFIG).is_file());
        [root, bus]
    }

    #[cfg(unix)]
    #[test]
    fn seed_rejects_a_shared_directory_before_writing_anything() {
        use std::os::unix::fs::PermissionsExt;
        let root = temp("shared-seed");
        let home = root.join(".cutex");
        fs::create_dir(&home).unwrap();
        fs::set_permissions(&home, fs::Permissions::from_mode(0o775)).unwrap();
        assert!(seed_home(&home).is_err());
        assert!(fs::read_dir(&home).unwrap().next().is_none());
        assert_eq!(fs::metadata(&home).unwrap().permissions().mode() & 0o777, 0o775);
        fs::remove_dir(&home).unwrap();
        fs::remove_dir(&root).unwrap();
    }

    #[test]
    fn seed_writes_two_private_credentials_once_and_undo_removes_only_its_own() {
        let root = temp("seed");
        let home = root.join(".cutex");
        let seed = seed_home(&home).unwrap();
        let tokens = assert_seeded(&home);
        let bytes = fs::read(home.join(CONFIG_FILE)).unwrap();
        // A config that appears first is never replaced, and a second seed undoes only
        // what it made itself.
        let error = write_private_new(&home.join(CONFIG_FILE), b"{}").unwrap_err();
        assert!(error.to_string().contains("已存在，未覆盖"), "{error:#}");
        assert!(seed_home(&home).is_err());
        assert_eq!(fs::read(home.join(CONFIG_FILE)).unwrap(), bytes);
        assert!(home.join(CODEX_HOME).join(CODEX_CONFIG).is_file());
        assert_eq!(
            fs::read_dir(&home).unwrap().count(),
            2,
            "no temporary file is left"
        );
        unseed(&seed).unwrap();
        assert!(!home.exists());

        // A pre-existing empty home stays; a config the service rewrote keeps its other
        // settings and loses only the two credentials this seed made.
        // Production creates the directory before recording the instance ID.
        private_dir(&home).unwrap();
        let seed = seed_home(&home).unwrap();
        let fresh = assert_seeded(&home);
        assert!(fresh[0] != tokens[0] && fresh[1] != tokens[1]);
        unseed(&seed).unwrap();
        assert!(home.is_dir() && fs::read_dir(&home).unwrap().next().is_none());
        let seed = seed_home(&home).unwrap();
        let mut map = config_map(&home);
        map.insert("instance_id".into(), "kept".into());
        fs::write(home.join(CONFIG_FILE), serde_json::to_vec(&map).unwrap()).unwrap();
        fs::write(home.join("state.db"), b"kept").unwrap();
        unseed(&seed).unwrap();
        let left = config_map(&home);
        assert_eq!(
            left.get("instance_id").and_then(|v| v.as_str()),
            Some("kept")
        );
        assert!(
            !left.contains_key("management_api_token") && !left.contains_key("agent_bus_token")
        );
        assert!(!home.join(CODEX_HOME).exists());
        fs::remove_dir_all(root).unwrap();
    }

    mod installation;
    mod online;
}
