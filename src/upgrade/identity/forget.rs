//! Explicitly retire a retained uninstall after the owner deleted the data.
//! Never resolve a missing path through its alias or create a data directory.
use super::super::{
    layout::{self, checked_directory},
    service::{Exec, RealExec},
    service_identity,
    uninstall::clean_windows_path,
};
use super::*;
use crate::config::identity::{self as roots, Intent, Request};
use std::{fs, io};

mod link;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ForgetPlan {
    home: Root,
    generation: u64,
    uninstall_id: String,
    instance_id: String,
    missing_data: Root,
    data_parent: Root,
    former_install: Root,
    default_install_path: PathBuf,
    remove_link: Option<link::Link>,
    pub confirmation: String,
}

fn absent(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
        Ok(_) => anyhow::bail!("entry still exists: {}", path.display()),
    }
}

fn inspect(req: &Request, path: &Path) -> Result<ForgetPlan> {
    ensure!(
        req.intent == Intent::Inspect
            && req.explicit_home.is_none()
            && req.explicit_base.is_none()
            && req
                .home
                .iter()
                .chain(&req.base)
                .flatten()
                .all(|v| v.is_empty()),
        "clear instance and installation selectors before forgetting the default instance"
    );
    let user = &req.user_home;
    let home = Root::open(user)?;
    let index = store::read(user)?;
    ensure!(
        index.pending.is_none() && !claims::previous_uninstall(user)?,
        "finish the pending operation first"
    );
    let b = index.default_binding.context("no retained registration")?;
    ensure!(
        b.origin == Origin::Unmanaged
            && b.install.is_none()
            && b.install_id.is_none()
            && path.is_absolute()
            && clean_windows_path(path.to_owned()) == clean_windows_path(b.data.path.clone()),
        "expected the retained physical directory from the completed uninstall"
    );
    // A manually started daemon can also create an unmanaged binding. Only
    // an uninstall has a witness for the former installation (possibly custom).
    let done = index
        .completed
        .iter()
        .rev()
        .find(|c| {
            c.outcome == Outcome::Committed
                && c.run
                    .binding
                    .as_ref()
                    .is_some_and(|old| old.instance_id == b.instance_id)
        })
        .context("no completed uninstall for this instance")?;
    ensure!(
        done.verified == Some(Evidence::new("uninstall", "complete", &done.run.run_id)),
        "last operation was not a completed uninstall"
    );
    let old = done
        .run
        .binding
        .as_ref()
        .context("missing uninstall binding")?;
    validate_binding(old)?;
    ensure!(
        old.origin == Origin::Public && old.data.recorded_as(&b.data),
        "uninstall binding changed"
    );
    let former_install = old
        .install
        .as_ref()
        .context("missing former installation")?;
    let base = layout::candidate_base(req, None)?;
    ensure!(
        !checked_directory(&base)? && !checked_directory(&former_install.path)?,
        "installation directory still present"
    );

    // Older receipts did not record the parent. Only the two direct home
    // slots can then be identified without trusting a missing external mount.
    let parent = b.data.path.parent().context("missing data parent")?;
    ensure!(
        index.retained_parent.is_some()
            || (index.legacy_data_link.is_none() && parent == home.path.as_path()),
        "Cannot forget this instance. The uninstall record lacks the external data parent identity. \
         The data may still exist on an unavailable mount."
    );
    ensure!(checked_directory(parent)?, "data parent unavailable");
    let data_parent = Root::open(parent)?;
    ensure!(
        data_parent.path == parent
            && index.retained_parent.as_ref().unwrap_or(&home) == &data_parent,
        "data parent changed or unavailable"
    );
    let current = home.path.join(roots::DATA_NAME);
    let legacy = home.path.join(roots::LEGACY_DATA_NAME);
    let alias = if index.legacy_data_link.is_some() {
        absent(&current)?;
        legacy
    } else if b.data.path == current {
        legacy
    } else {
        ensure!(b.data.path == legacy, "unknown default data location");
        current
    };
    absent(&b.data.path)?;
    let remove_link = link::inspect(&alias, &b.data.path)?;
    Ok(ForgetPlan {
        home,
        generation: index.generation,
        uninstall_id: done.run.run_id.clone(),
        instance_id: b.instance_id,
        missing_data: b.data,
        data_parent,
        former_install: former_install.clone(),
        default_install_path: base,
        remove_link,
        confirmation: String::new(),
    })
}

pub(in crate::upgrade) fn forget_with(
    req: &Request,
    path: &Path,
    apply: Option<&str>,
    exec: &dyn Exec,
) -> Result<ForgetPlan> {
    let mut plan = inspect(req, path)?;
    let layout = Layout::at(&plan.default_install_path);
    service_identity::verify_absent(&layout, exec)?;
    let confirmation = digest(serde_json::to_vec(&plan)?);
    if let Some(expected) = apply {
        ensure!(
            expected == confirmation,
            "preview changed; review a new preview"
        );
        let mut guard =
            store::Guard::acquire(&req.user_home)?.context("another operation is active")?;
        service_identity::verify_absent(&layout, exec)?;
        ensure!(inspect(req, path)? == plan, "forget target changed");
        guard.verify()?;
        // Unlink first. If interrupted, the stale binding still blocks fresh
        // installs and a new preview can safely finish with no link.
        let mut after = plan.clone();
        if let Some(link) = after.remove_link.take() {
            absent(&plan.missing_data.path)?;
            link.remove(&plan.home)?;
        }
        // Finish the service query before the atomic publication callback.
        // Recheck the lock, journal, directories and slots after that query.
        service_identity::verify_absent(&layout, exec)?;
        guard.update_checked(
            |index| {
                index.default_binding = None;
                index.legacy_data_link = None;
                index.retained_parent = None;
                Ok(())
            },
            || {
                ensure!(inspect(req, path)? == after, "forget target changed");
                Ok(())
            },
        )?;
        guard.verify()?;
    }
    plan.confirmation = confirmation;
    Ok(plan)
}

/// Apply only with the reviewed preview digest and all writers stopped.
pub fn forget_missing(path: &Path, apply: Option<&str>) -> Result<ForgetPlan> {
    let req = Request::current(Intent::Inspect)?;
    ensure!(
        !daemon::isolated(&req.user_home)?,
        "private test homes cannot inspect host services"
    );
    forget_with(&req, path, apply, &RealExec)
}
