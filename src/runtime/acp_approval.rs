//! Durable owner preference and a separate, occurrence-bound report from agy.
use std::{fs, path::Path};

use serde::{Deserialize, Serialize};

use super::dsh::{AcpFlavor, DshSession};

pub(crate) const SETTINGS_FILE: &str = "antigravity-approval.json";
pub(crate) const OBSERVED_FILE: &str = "antigravity-approval-observed.json";
pub(crate) const APPLY_NATIVE_METHOD: &str = "antigravity/approval/set";

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Authority {
    #[default]
    Cutex,
    Native,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct Settings {
    pub authority: Authority,
    pub authority_chosen: bool,
    pub native_mode: Option<String>,
    pub skip_permissions: bool,
}

impl Settings {
    pub fn skip(&self) -> bool {
        self.authority == Authority::Native && self.skip_permissions
    }

    pub fn applied_mode(&self) -> &str {
        if self.authority == Authority::Native {
            return self.native_mode.as_deref().unwrap_or("default");
        }
        "default"
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct NativeMode {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Observed {
    pub runtime_id: String,
    pub authority: Authority,
    pub mode: String,
    pub native_modes: Vec<NativeMode>,
    pub skip_permissions: bool,
    #[serde(default)]
    pub applied: bool,
    #[serde(default)]
    pub code: Option<String>,
}

pub(crate) fn supported(session: &DshSession) -> bool {
    session.flavor == AcpFlavor::Antigravity
        && crate::components::adapter_round(&session.deployment_version, "antigravity-r")
            .is_some_and(|round| round >= 8)
}

fn read<T: serde::de::DeserializeOwned>(path: &Path) -> anyhow::Result<Option<T>> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn settings(session: &DshSession) -> anyhow::Result<(Settings, bool)> {
    let path = session.state_dir.join(SETTINGS_FILE);
    match fs::read(path) {
        Ok(bytes) => Ok(match serde_json::from_slice(&bytes) {
            Ok(settings) => (settings, false),
            Err(_) => (Settings::default(), true),
        }),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            Ok((Settings::default(), false))
        }
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn write(session: &DshSession, settings: &Settings) -> anyhow::Result<()> {
    crate::config::atomic::write_private_pretty_json_atomic(
        &session.state_dir.join(SETTINGS_FILE),
        settings,
        "Antigravity approval settings",
    )
}

pub(crate) fn observed(session: &DshSession) -> anyhow::Result<Option<Observed>> {
    read(&session.state_dir.join(OBSERVED_FILE))
}

pub(crate) fn configure_launch(
    session: &DshSession,
    arguments: &mut Vec<String>,
) -> anyhow::Result<Option<Settings>> {
    if !supported(session) {
        return Ok(None);
    }
    let (settings, _) = settings(session)?;
    if settings.skip() {
        arguments.push("--dangerously-skip-permissions".into());
    }
    Ok(Some(settings))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn launch_reads_owner_settings_again_after_repin() -> anyhow::Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        fs::create_dir(&root)?;
        let result = (|| {
            let mut session = DshSession {
                flavor: AcpFlavor::Antigravity,
                kimi: None,
                thread_id: "fixture".into(),
                state_dir: root.clone(),
                node: PathBuf::new(),
                adapter: PathBuf::new(),
                dsh_cli: PathBuf::new(),
                patch: PathBuf::new(),
                install_root: PathBuf::new(),
                native_session_id: Some("original-acp-id".into()),
                deployment_version: "antigravity-r8".into(),
                model: String::new(),
                reasoning_effort: None,
                api_key_env: String::new(),
                spike: false,
            };
            let mut args = vec!["--acp".into()];
            assert_eq!(
                configure_launch(&session, &mut args)?,
                Some(Settings::default())
            );
            assert_eq!(args, ["--acp"]);
            let owner = Settings {
                authority: Authority::Native,
                authority_chosen: true,
                native_mode: Some("vendor-preview".into()),
                skip_permissions: true,
            };
            write(&session, &owner)?;
            assert_eq!(settings(&session)?, (owner.clone(), false));
            session.adapter = root.join("another-adapter");
            session.deployment_version = "antigravity-r9".into();
            assert_eq!(configure_launch(&session, &mut args)?, Some(owner.clone()));
            assert_eq!(args, ["--acp", "--dangerously-skip-permissions"]);
            session.deployment_version = "antigravity-r6".into();
            args.truncate(1);
            assert_eq!(configure_launch(&session, &mut args)?, None);
            assert_eq!(settings(&session)?, (owner, false));
            fs::write(root.join(SETTINGS_FILE), b"{invalid")?;
            assert_eq!(settings(&session)?, (Settings::default(), true));
            session.flavor = AcpFlavor::Kimi;
            assert_eq!(configure_launch(&session, &mut args)?, None);
            session.flavor = AcpFlavor::Dsh;
            assert_eq!(configure_launch(&session, &mut args)?, None);
            assert_eq!(args, ["--acp"]);
            Ok(())
        })();
        fs::remove_dir_all(&root)?;
        result
    }
}
