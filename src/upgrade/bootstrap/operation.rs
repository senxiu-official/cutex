//! Public default-install ownership and restart routing.
use super::*;
use crate::config::identity::{Binding, Decision, Origin, Request, Root, RunRef, Scope};
use crate::upgrade::{
    aliases,
    identity::{self, Claim, Evidence, Lease, Outcome, Step},
    service_identity,
};

fn installed(b: &Binding) -> Result<Layout> {
    ensure!(
        b.scope == Scope::Default && b.origin == Origin::Public,
        "仅支持默认受管公开安装"
    );
    let root = b.install.as_ref().context("缺少已验证的安装根")?;
    ensure!(
        ordinary(&root.path, true)?
            && Root::open(&root.path)? == *root
            && Root::open(&b.data.path)? == b.data
            && crate::config::identity::read_instance_id(&b.data.path)?.as_deref()
                == Some(b.instance_id.as_str()),
        "安装或实例身份已改变"
    );
    Ok(Layout::at(&root.path))
}

// The pending install path may use the native OS spelling while Root::open
// returns a verbatim Windows path. Validate both before comparing identities.
fn same_installation(binding: &Binding, layout: &Layout) -> Result<bool> {
    let actual = installed(binding)?;
    Ok(crate::upgrade::layout::checked_directory(&layout.base)?
        && Root::open(&actual.base)? == Root::open(&layout.base)?)
}

fn new_run(t: &Target<'_>, binding: Option<Binding>) -> RunRef {
    RunRef {
        run_id: format!("upg-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]),
        from_release: if binding.is_some() {
            t.release.into()
        } else {
            String::new()
        },
        to_release: t.release.into(),
        origin: Origin::Public,
        binding,
    }
}

pub(super) struct Installer<'a> {
    pub request: &'a Request,
    pub exec: &'a dyn Exec,
    pub ready: &'a Ready<'a>,
    pub units: Option<&'a Path>,
    pub require_space: capacity::Require<'a>,
}

impl Installer<'_> {
    pub(super) fn dispatch(&self, t: &Target<'_>) -> Result<()> {
        let decision = identity::plan_with(self.request, self.exec)?;
        match decision {
            Decision::Blocked(reason) => {
                if let Some(run) = crate::config::identity::projection(&self.request.user_home)?
                    .1
                    .filter(|run| run.origin == Origin::Public)
                {
                    bail!("请先核对原操作，运行码 {} ({reason:?})", run.run_id)
                }
                bail!("不能确认唯一受管安装或尚需恢复，已停止 ({reason:?})")
            }
            Decision::Existing(b) => {
                if b.install.is_none() {
                    ensure!(
                        b.scope == Scope::Default && b.origin != Origin::PrivateKit,
                        "无法修复独立部署"
                    );
                    return self.execute(t, &new_run(t, None));
                }
                let layout = installed(&b)?;
                if let Some(run) = pending(&layout, t.release)? {
                    follow(&layout, run, t.keys)?;
                    public_source(&layout, t.source)?;
                    return t.verify_target(&layout);
                }
                public_source(&layout, t.source)?;
                if layout.active_release()? != t.release {
                    return t.upgrade(&layout);
                }
                t.verify_target(&layout)?;
                self.execute(t, &new_run(t, Some(b)))
            }
            Decision::Fresh(plan) => {
                ensure!(
                    plan.scope == Scope::Default
                        && self.request.install_base().is_none()
                        && plan.install.is_some()
                        && identity::default_slot(&self.request.user_home, &plan.data)?,
                    "只允许新装默认实例"
                );
                let base = plan.install.as_ref().unwrap();
                ensure!(
                    base.is_absolute() && !ordinary(base, true)? && !ordinary(&plan.data, true)?,
                    "已有安装或数据目录，请先核对原实例"
                );
                check_fresh_homes(&FreshHomes {
                    active: &plan.data,
                    user: &self.request.user_home,
                })?;
                self.execute(t, &new_run(t, None))
            }
            Decision::Follow(run) => self.follow(t, &run, false),
            Decision::Resume(run) => self.follow(t, &run, true),
        }
    }

    fn follow(&self, t: &Target<'_>, run: &RunRef, resume: bool) -> Result<()> {
        super::super::layout::ensure_label(&run.run_id, "run")?;
        ensure!(
            run.origin == Origin::Public && run.to_release == t.release,
            "已有其他操作，运行码 {}",
            run.run_id
        );
        if run.from_release.is_empty() || run.from_release == t.release {
            return self.execute(t, run);
        }
        let b = run.binding.as_ref().context("缺少升级对应的实例")?;
        let layout = installed(b)?;
        let current = match state::try_read_run(&layout, &run.run_id)?.or(State::try_load(&layout)?
            .run
            .filter(|r| r.run_id == run.run_id))
        {
            Some(r) => r,
            None => identity::reserved_runner_for(self.request, &layout)?
                .filter(|r| r.run_id == run.run_id)
                .context("缺少升级状态")?,
        };
        check_run(&current, !resume)?;
        ensure!(
            current.kind == state::RunKind::Apply
                && current.run_id == run.run_id
                && current.from_release == run.from_release
                && current.to_release == t.release,
            "升级记录不一致，运行码 {}",
            run.run_id
        );
        let current = if resume {
            control::resume(&layout, t.keys, &run.run_id)?
        } else if current.extra.contains_key(RESTORING) {
            let prepared = identity::reserved_runner_for(self.request, &layout)?
                .context("缺少升级计划")?;
            ensure!(
                control::transaction::same_plan(&prepared, &current),
                "升级计划不一致，运行码 {}",
                run.run_id
            );
            read_update(&layout, &prepared)?
        } else {
            current
        };
        follow(&layout, current, t.keys)?;
        public_source(&layout, t.source)?;
        t.verify_target(&layout)
    }

    fn execute(&self, t: &Target<'_>, run: &RunRef) -> Result<()> {
        let mut run = run.clone();
        let mut reported = false;
        let mut lease = loop {
            match identity::claim_with(self.request, &run, self.exec)? {
                Claim::Execute(lease) => break lease,
                Claim::Blocked(reason) => {
                    bail!("无法接管安装操作 ({reason:?})，运行码 {}", run.run_id)
                }
                Claim::Follow(active) => {
                    ensure!(
                        active.origin == Origin::Public
                            && active.to_release == t.release
                            && active.from_release == run.from_release,
                        "已有其他操作，运行码 {}",
                        active.run_id
                    );
                    if !reported {
                        println!("正在跟随安装操作 {}", active.run_id);
                        reported = true;
                    }
                    // A new install has no runner-side Run. The registry may be
                    // locked even before the installation lock can exist.
                    let mut retry = self.request.clone();
                    retry.run_id = Some(active.run_id.clone());
                    loop {
                        std::thread::sleep(Duration::from_secs(1));
                        match identity::plan_with(&retry, self.exec)? {
                            Decision::Follow(r)
                                if r.run_id == active.run_id
                                    && r.to_release == active.to_release =>
                            {
                                continue
                            }
                            Decision::Resume(r)
                                if r.run_id == active.run_id
                                    && r.origin == active.origin
                                    && r.from_release == active.from_release
                                    && r.to_release == active.to_release =>
                            {
                                run = r;
                                break;
                            }
                            Decision::Existing(b) => {
                                let layout = installed(&b)?;
                                public_source(&layout, t.source)?;
                                ensure!(
                                    layout.active_release()? == t.release,
                                    "原安装未完成，运行码 {}",
                                    active.run_id
                                );
                                t.verify_target(&layout)?;
                                return aliases::verify(&layout);
                            }
                            _ => bail!("请检查原安装操作，运行码 {}", active.run_id),
                        }
                    }
                }
            }
        };
        println!("安装运行码 {}", run.run_id);
        let base = lease.install_path().context("未预留安装根")?.to_owned();
        let data = lease.data_path().to_owned();
        let layout = Layout::at(base);
        let homes = FreshHomes {
            active: &data,
            user: &self.request.user_home,
        };
        if let Some(decision) = lease.decision() {
            ensure!(
                decision == Outcome::Committed,
                "原安装需要核对，运行码 {}",
                run.run_id
            );
            let b = lease.binding().context("缺少已提交绑定")?;
            ensure!(
                same_installation(b, &layout)? && layout.active_release()? == t.release,
                "已提交安装发生改变"
            );
            t.verify_target(&layout)?;
            aliases::verify(&layout)?;
            return lease.finish();
        }
        let mut op = Operation {
            lease: &mut lease,
            id: &run.run_id,
        };
        let result = if run.from_release.is_empty() {
            self.fresh(t, &layout, &homes, &mut op)
        } else {
            self.repair(t, &run, &layout, &mut op)
        };
        if let Err(error) = result {
            if op.lease.decision().is_none() {
                if run.from_release.is_empty()
                    && !ordinary(&layout.base, true)?
                    && !ordinary(&data, true)?
                {
                    op.lease.abort()?;
                    op.lease.finish()?;
                } else {
                    op.lease.mark_needs_owner()?;
                }
            }
            return Err(error.context(format!("安装未完成，运行码 {}", run.run_id)));
        }
        op.lease.finish()
    }

    fn repair(
        &self,
        t: &Target<'_>,
        run: &RunRef,
        layout: &Layout,
        op: &mut Operation<'_>,
    ) -> Result<()> {
        let binding = run.binding.as_ref().context("缺少待修复的实例")?;
        ensure!(
            same_installation(binding, layout)?
                && layout.active_release()? == t.release
                && pending(layout, t.release)?.is_none(),
            "已有其他操作或版本已改变"
        );
        public_source(layout, t.source)?;
        t.verify_target(layout)?;
        let group = service_identity::verify(layout, self.exec)?;
        service_identity::recheck(&group, self.exec)?;
        op.snapshot(layout)?;
        let result = (|| -> Result<()> {
            op.apply(layout)?;
            service_identity::recheck(&group, self.exec)?;
            ensure!(same_installation(binding, layout)?, "实例已改变");
            t.verify_target(layout)?;
            op.commit(t.commit)
        })();
        if result.is_err() && op.lease.decision().is_none() {
            op.rollback_links(layout)?;
            op.lease
                .finish_rollback(&Evidence::new("aliases", "restored", t.commit))?;
            op.lease.finish()?;
        }
        result
    }
}

pub(super) struct Operation<'a> {
    pub lease: &'a mut Lease,
    pub id: &'a str,
}

impl Operation<'_> {
    pub fn snapshot(&mut self, layout: &Layout) -> Result<()> {
        aliases::preflight(layout)?;
        let ev = Evidence::new("aliases", "snapshot", self.id);
        if self.lease.checkpoint(Step::Snapshot, "aliases", "snapshot")
            != Some(identity::Checkpoint::Done)
        {
            self.lease.before(Step::Snapshot, &ev)?;
        }
        aliases::snapshot(layout, self.id)?;
        self.lease.after(Step::Snapshot, &ev)
    }

    pub fn apply(&mut self, layout: &Layout) -> Result<()> {
        let ev = Evidence::new("aliases", "apply", self.id);
        if self.lease.checkpoint(Step::Switch, "aliases", "apply")
            == Some(identity::Checkpoint::Done)
        {
            return aliases::verify(layout);
        }
        self.lease.before(Step::Switch, &ev)?;
        aliases::apply(layout, self.id)?;
        aliases::verify(layout)?;
        self.lease.after(Step::Switch, &ev)
    }

    pub fn rollback_links(&mut self, layout: &Layout) -> Result<()> {
        let ev = Evidence::new("aliases", "rollback", self.id);
        self.lease.before(Step::Rollback, &ev)?;
        aliases::rollback(layout, self.id)?;
        self.lease.after(Step::Rollback, &ev)
    }

    pub fn commit(&mut self, commit: &str) -> Result<()> {
        self.lease
            .commit(&Evidence::new("installation", "verified", commit))
    }
}

impl Installer<'_> {
    fn fresh(
        &self,
        t: &Target<'_>,
        layout: &Layout,
        homes: &FreshHomes<'_>,
        op: &mut Operation<'_>,
    ) -> Result<()> {
        use crate::config::identity::publish_instance_id;
        use identity::Checkpoint::{Done, Intent};
        let id = op.lease.install_id().context("未预留安装标识")?.to_owned();
        let instance = op.lease.instance_id().to_owned();
        let retained = crate::config::identity::projection(homes.user)?
            .0
            .filter(|b| b.install.is_none());
        let check_data = || -> Result<()> {
            if let Some(b) = &retained {
                ensure!(
                    b.scope == Scope::Default
                        && b.origin != Origin::PrivateKit
                        && b.data == Root::open(homes.active)?
                        && crate::config::identity::read_instance_id(homes.active)?.as_deref()
                            == Some(&b.instance_id)
                        && ordinary(&homes.active.join(CONFIG_FILE), false)?,
                    "保留的实例数据不匹配"
                );
                return Ok(());
            }
            check_fresh_homes(homes)
        };
        ensure!(
            retained.is_some() || identity::default_slot(homes.user, homes.active)?,
            "实例目录与预留不符"
        );
        ensure!(
            op.lease
                .checkpoint(Step::Rollback, "services", "remove")
                .is_none()
                && op
                    .lease
                    .checkpoint(Step::Rollback, "aliases", "rollback")
                    .is_none(),
            "原安装处于回退阶段，请核对服务与入口"
        );
        let mut registered = false;
        let mut seed = None;
        let mut applied = false;
        let result = (|| -> Result<()> {
            let setup = op.lease.checkpoint(Step::Switch, "services", "register");
            if setup.is_none() {
                check_data()?;
                aliases::preflight(layout)?;
            }
            let digest = Evidence::new("launcher", "commit", t.commit);
            if op
                .lease
                .checkpoint(Step::Stage, "launcher", "commit")
                .is_none()
            {
                op.lease.before(Step::Stage, &digest)?;
            }
            ensure!(op.lease.matches(Step::Stage, &digest), "启动器与原操作不符");
            if setup.is_some() {
                op.lease.attach_install(layout)?;
                t.verify_target(layout)?;
                ensure!(
                    layout
                        .verify_install()?
                        .extra
                        .get("installId")
                        .and_then(|v| v.as_str())
                        == Some(id.as_str()),
                    "原安装标识不符"
                );
                ensure!(
                    !ordinary(&layout.base.join(FAILED_MARKER), false)?,
                    "原安装需要人工核对"
                );
                let evidence = Evidence::new("services", "register", &id);
                ensure!(
                    op.lease.matches(Step::Switch, &evidence),
                    "原注册与安装标识不符"
                );
                if setup == Some(Intent) {
                    service_identity::verify(layout, self.exec)?;
                    op.lease.after(Step::Switch, &evidence)?;
                }
            } else {
                t.with_payload(layout, self.units, |plan, payload| {
                    let fingerprint = manifest::sha256_hex(payload.manifest);
                    let stage = Evidence::new("release", "stage", &fingerprint);
                    if op
                        .lease
                        .checkpoint(Step::Stage, "release", "stage")
                        .is_none()
                    {
                        op.lease.before(Step::Stage, &stage)?;
                    }
                    ensure!(op.lease.matches(Step::Stage, &stage), "发行包与原操作不符");
                    service::install_with_payload(
                        &InstallOptions {
                            dry_run: true,
                            ..plan.clone()
                        },
                        self.exec,
                        Some(&id),
                        Some(payload),
                    )?;
                    op.lease.after(Step::Stage, &stage)?;
                    op.lease.after(Step::Stage, &digest)?;
                    let root = Evidence::new("installation", "create", &id);
                    match op.lease.checkpoint(Step::Stage, "installation", "create") {
                        Some(Done) => op.lease.attach_install(layout)?,
                        _ => {
                            check_data()?;
                            op.lease.before(Step::Stage, &root)?;
                            private_dir(&layout.base).context("拒绝覆盖已有安装目录")?;
                            op.lease.attach_install(layout)?;
                            op.lease.after(Step::Stage, &root)?;
                        }
                    }
                    op.snapshot(layout)?;
                    let evidence = Evidence::new("services", "register", &id);
                    op.lease.before(Step::Switch, &evidence)?;
                    capacity::destinations(layout, homes, Some(plan), self.require_space)?;
                    service::install_with_payload(plan, self.exec, Some(&id), Some(payload))?;
                    registered = true;
                    t.verify_target(layout)?;
                    ensure!(
                        layout
                            .verify_install()?
                            .extra
                            .get("installId")
                            .and_then(|v| v.as_str())
                            == Some(&id),
                        "安装标识不符"
                    );
                    op.lease.after(Step::Switch, &evidence)
                })?;
            }
            registered = true;
            let names = ServiceNames::for_layout(layout)?;
            if cfg!(target_os = "linux") {
                self.systemd(&["--user", "daemon-reload"])?;
            }
            let group = service_identity::verify(layout, self.exec)?;
            let publish = Evidence::new("instance", "create", &instance);
            if op.lease.binding().is_none() {
                // The marker is published before the binding. Only that exact
                // reservation in an otherwise untouched root may bridge a crash.
                let replay = retained.is_none()
                    && op.lease.checkpoint(Step::Switch, "instance", "create") == Some(Intent)
                    && op.lease.matches(Step::Switch, &publish)
                    && ordinary(homes.active, true)?;
                if replay {
                    verify_reserved_marker(homes, &instance)?;
                } else {
                    check_data()?;
                }
                op.lease.before(Step::Switch, &publish)?;
                if retained.is_none() && !replay {
                    private_dir(homes.active)?;
                }
                let data = Root::open(homes.active)?;
                if retained.is_none() {
                    if replay {
                        verify_reserved_marker(homes, &instance)?;
                    } else {
                        publish_instance_id(&data, &instance)?;
                    }
                }
                op.lease.bind(&Binding {
                    scope: Scope::Default,
                    data,
                    instance_id: instance,
                    install: Some(Root::open(&layout.base)?),
                    install_id: Some(id),
                    origin: Origin::Public,
                })?;
            }
            // A crash after bind but before the legacy mapping must resume
            // at this point, without creating a second instance or marker.
            op.lease.verify()?;
            let bound = op.lease.binding().context("缺少已核验的数据目录")?;
            identity::compat::map_legacy(homes.user, &bound.data, &bound.instance_id)?;
            op.lease.after(Step::Switch, &publish)?;
            let credential = Evidence::new("configuration", "seed", op.id);
            if retained.is_none()
                && op.lease.checkpoint(Step::Switch, "configuration", "seed") != Some(Done)
            {
                op.lease.before(Step::Switch, &credential)?;
                seed = Some(seed_home(homes.active)?);
                op.lease.after(Step::Switch, &credential)?;
            }
            ensure!(
                ordinary(&homes.active.join(CONFIG_FILE), false)?,
                "缺少首次配置"
            );
            applied = true;
            op.apply(layout)?;
            let start = Evidence::new("services", "start", op.id);
            if op
                .lease
                .checkpoint(Step::Start, "services", "start")
                .is_none()
            {
                op.lease.before(Step::Start, &start)?;
                service_identity::recheck(&group, self.exec)?;
                capacity::destinations(layout, homes, None, self.require_space)?;
                #[cfg(target_os = "linux")]
                self.systemd(&[
                    "--user",
                    "enable",
                    "--now",
                    &names.bus_unit,
                    &names.management_unit,
                ])?;
                #[cfg(windows)]
                super::super::supervisor::task::start(layout, &names.task_name, self.exec)?;
            }
            if cfg!(target_os = "linux") {
                for unit in [&names.bus_unit, &names.management_unit] {
                    self.systemd(&["--user", "is-active", "--quiet", unit])?;
                }
            }
            self.ready.verify(t, layout)?;
            op.lease.after(Step::Start, &start)?;
            let verify = Evidence::new("installation", "verify", t.commit);
            if op
                .lease
                .checkpoint(Step::Verify, "installation", "verify")
                .is_none()
            {
                op.lease.before(Step::Verify, &verify)?;
            }
            service_identity::verify(layout, self.exec)?;
            aliases::verify(layout)?;
            t.verify_target(layout)?;
            op.lease.after(Step::Verify, &verify)?;
            op.commit(t.commit)
        })();
        if let Err(error) = result {
            if op.lease.decision().is_some() {
                return Err(error);
            }
            let rollback = (|| -> Result<()> {
                op.lease.verify()?;
                if registered {
                    let ev = Evidence::new("services", "remove", op.id);
                    op.lease.before(Step::Rollback, &ev)?;
                    #[cfg(target_os = "linux")]
                    {
                        let group = service_identity::verify(layout, self.exec)?;
                        service_identity::remove_unix(&group, self.exec)?;
                    }
                    #[cfg(windows)]
                    {
                        let names = ServiceNames::for_layout(layout)?;
                        super::super::supervisor::task::uninstall(
                            layout,
                            &names.task_name,
                            false,
                            self.exec,
                        )?;
                    }
                    op.lease.after(Step::Rollback, &ev)?;
                }
                if applied {
                    op.rollback_links(layout)?
                }
                if let Some(seed) = &seed {
                    let ev = Evidence::new("configuration", "withdraw", op.id);
                    op.lease.before(Step::Rollback, &ev)?;
                    unseed(seed)?;
                    op.lease.after(Step::Rollback, &ev)?;
                }
                if op.lease.checkpoint(Step::Stage, "installation", "create") == Some(Done) {
                    preserve_failed_install(&layout.base)?;
                }
                Ok(())
            })();
            return match rollback {
                Err(recovery) => Err(error.context(format!("恢复未完成 {recovery:#}"))),
                Ok(()) => Err(error.context("安装失败，现场保留在原址。请核对安装记录后修复。")),
            };
        }
        Ok(())
    }
    fn systemd(&self, args: &[&str]) -> Result<()> {
        self.exec.run(
            "systemctl",
            &args.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
        )?;
        Ok(())
    }
}

fn verify_reserved_marker(homes: &FreshHomes<'_>, expected: &str) -> Result<()> {
    ensure!(
        identity::default_slot(homes.user, homes.active)?
            && ordinary(homes.active, true)?
            && ordinary(&homes.active.join("instance-id"), false)?
            && crate::config::identity::read_instance_id(homes.active)?.as_deref()
                == Some(expected),
        "无法核实中断安装的实例标记"
    );
    crate::config::instance::verify_private_home(homes.active)?;
    for entry in fs::read_dir(homes.active)? {
        ensure!(entry?.file_name() == "instance-id", "预留目录已有其他数据");
    }
    for name in [".cutex", ".codez-cli", ".codex-codez"] {
        ensure!(
            fs::symlink_metadata(homes.user.join(name))
                .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound),
            "出现其他实例目录"
        );
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn interrupted_fresh_marker_must_match_without_any_unrelated_data() -> Result<()> {
    let user = std::env::temp_dir().join(format!("interrupted-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&user)?;
    let data = user.join(crate::config::identity::DATA_NAME);
    private_dir(&data)?;
    let homes = FreshHomes {
        user: &user,
        active: &data,
    };
    assert!(verify_reserved_marker(&homes, "ci-original-123").is_err());
    crate::config::identity::publish_instance_id(&Root::open(&data)?, "ci-original-123")?;
    verify_reserved_marker(&homes, "ci-original-123")?;
    assert!(verify_reserved_marker(&homes, "ci-different-123").is_err());
    fs::write(data.join("foreign"), "untouched")?;
    assert!(verify_reserved_marker(&homes, "ci-original-123").is_err());
    assert_eq!(fs::read_to_string(data.join("foreign"))?, "untouched");
    fs::remove_dir_all(user)?;
    Ok(())
}
