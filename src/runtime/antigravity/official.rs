//! Offline product identities derived from Google's release manifests.
//! See scripts/components/verify_agy_release.py for the reproducible receipt.
use super::*;
use serde_json::Value;

pub(super) const INITIALIZE: &[u8] = br#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{},"clientInfo":{"name":"cutex-antigravity","version":"1"}}}
"#;

pub(super) fn check_initialize(output: &str, expected: &str) -> Result<()> {
    let reply = output
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|v| v["id"] == 1 && v["jsonrpc"] == "2.0")
        .context("agy_acp_initialize_failed: missing initialize result")?;
    if let Some(code) = reply.pointer("/error/code").and_then(Value::as_i64) {
        anyhow::bail!("agy_acp_initialize_failed: ACP error {code}");
    }
    let init = &reply["result"];
    ensure!(
        init["protocolVersion"] == 1,
        "agy_acp_protocol_incompatible: expected ACP v1"
    );
    ensure!(
        init["agentInfo"]["name"] == "Antigravity ACP Server"
            && init["agentInfo"]["version"] == expected,
        "agy_acp_identity_mismatch"
    );
    ensure!(
        init["agentCapabilities"]["sessionCapabilities"]["resume"].is_object(),
        "agy_acp_capability_missing: sessionCapabilities.resume"
    );
    Ok(())
}

pub(super) fn version(digest: &str) -> Option<&'static str> {
    if Some(digest) == official_sha256() {
        return Some(VERSION);
    }
    match digest {
        #[cfg(all(target_arch = "x86_64", windows))]
        "d198efc2f2b164e5f8662646967354df2ff73f7d36180ff4d5d9833a2190060b" => Some("1.6.1"),
        #[cfg(all(target_arch = "x86_64", target_os = "linux"))]
        "93a2c733b736b700109b4efe9455e553fd97727d69f3dd3974cda0229b899a57" => Some("1.6.1"),
        _ => None,
    }
}

pub(super) fn identify(path: &Path) -> Result<OfficialCli> {
    let executable = path.canonicalize().context("Antigravity CLI is missing")?;
    let mut file = std::fs::File::open(&executable)?;
    ensure!(
        file.metadata()?.is_file(),
        "Antigravity CLI must be a regular file"
    );
    let mut hash = Sha256::new();
    std::io::copy(&mut file, &mut hash)?;
    let sha256 = format!("{:x}", hash.finalize());
    let version = version(&sha256).context(
        "agy_identity_untrusted: CLI does not match a verified Google release for this platform",
    )?;
    // WinVerifyTrust reopens the original path for an additional publisher
    // check. The compiled digest list identifies the trusted bytes. freeze()
    // rechecks the copied bytes against that digest before use.
    #[cfg(windows)]
    super::authenticode::google(&executable)?;
    Ok(OfficialCli {
        executable,
        version: version.into(),
        sha256,
    })
}

fn frozen_path(sha256: &str) -> Result<PathBuf> {
    Ok(state_path("verified-cli")?
        .join(sha256)
        .join(format!("agy{}", std::env::consts::EXE_SUFFIX)))
}

pub(super) fn stored(executable: &Path) -> Result<Option<OfficialCli>> {
    let Some(digest) = executable
        .parent()
        .and_then(Path::file_name)
        .and_then(|s| s.to_str())
    else {
        return Ok(None);
    };
    let Some(release) = version(digest) else {
        return Ok(None);
    };
    if executable != frozen_path(digest)? {
        return Ok(None);
    }
    Ok(Some(OfficialCli {
        executable: executable.to_owned(),
        sha256: digest.into(),
        version: release.into(),
    }))
}

impl OfficialCli {
    /// A vendor self-update at the original path cannot silently change an
    /// existing session. Only cache the owner's verified bytes on this host.
    pub(crate) fn freeze(mut self) -> Result<Self> {
        let dest = frozen_path(&self.sha256)?;
        if !dest.exists() {
            let dir = dest.parent().context("missing CLI directory")?;
            std::fs::create_dir_all(dir)?;
            let tmp = dir.join(format!(".agy-{}", uuid::Uuid::new_v4()));
            let mut file = std::fs::File::create_new(&tmp)?;
            let copied = (|| -> Result<()> {
                std::io::copy(&mut std::fs::File::open(&self.executable)?, &mut file)?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    file.set_permissions(std::fs::Permissions::from_mode(0o700))?;
                }
                file.sync_all()?;
                drop(file);
                Self {
                    executable: tmp.clone(),
                    ..self.clone()
                }
                .verify()?;
                if let Err(e) = std::fs::hard_link(&tmp, &dest) {
                    if e.kind() != std::io::ErrorKind::AlreadyExists {
                        return Err(e.into());
                    }
                }
                Ok(())
            })();
            let _ = std::fs::remove_file(&tmp);
            copied?;
        }
        self.executable = dest;
        self.verify()?;
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn initialization_needs_resume_and_verified_identity_but_not_images() {
        let mut response = serde_json::json!({"jsonrpc":"2.0","id":1,"result":{
            "agentInfo":{"name":"Antigravity ACP Server","version":"1.6.1"},
            "protocolVersion":1, "agentCapabilities":{"sessionCapabilities":{"resume":{}}}
        }});
        check_initialize(&response.to_string(), "1.6.1").unwrap();
        assert!(check_initialize(&response.to_string(), "1.5.20").is_err());
        response["result"]["agentCapabilities"]["sessionCapabilities"] = Value::Null;
        assert!(check_initialize(&response.to_string(), "1.6.1").is_err());
        let err = check_initialize(
            r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32601}}"#,
            "1.6.1",
        )
        .unwrap_err();
        assert!(err.to_string().contains("-32601"));
    }
}
