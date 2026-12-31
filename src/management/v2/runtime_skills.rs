//! Owner-managed runtime skill inventory and explicit same-host copies.
use crate::platform::lock_accounting::checked_operation;
use std::collections::HashMap;
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::http::server::{write_json_response, SimpleHttpRequest};

mod catalog;
mod maintenance;
mod package;

pub const PATH: &str = "/v2/runtime-skills";
const COPY: &str = "/v2/runtime-skills/copy";
const PREVIEW: &str = "/v2/runtime-skills/copy/preview";
const MAX_PREVIEWS: usize = 32;
const PREVIEW_TTL: Duration = Duration::from_secs(300);
const MAX_BODY: usize = 16 * 1024;

pub const EXPORTED_SCHEMA: super::schema_export::ExportedSchema =
    super::schema_export::ExportedSchema {
        name: "runtime-skills",
        title: "Runtime skills",
        routes: &[
            "GET /v2/runtime-skills",
            "POST /v2/runtime-skills/copy/preview",
            "POST /v2/runtime-skills/copy",
        ],
        text: include_str!("schema/export/runtime-skills.json"),
    };

static PREVIEWS: LazyLock<Mutex<HashMap<String, Ticket>>> = LazyLock::new(Default::default);
static APPLY: (Mutex<bool>, std::sync::Condvar) =
    (Mutex::new(false), std::sync::Condvar::new());

/// Claim the runtime-skill transaction across receipt recovery, destination
/// renames and backup rotation. The mutex only publishes the claim. Waiting
/// for another claim releases it, and the transaction runs without a guard.
struct ApplyClaim;

impl ApplyClaim {
    fn acquire() -> Self {
        let (state, available) = &APPLY;
        let claimed = state.lock().unwrap_or_else(|error| error.into_inner());
        let mut claimed = available.wait_while(claimed, |claimed| *claimed)
            .unwrap_or_else(|error| error.into_inner());
        *claimed = true;
        Self
    }
}

impl Drop for ApplyClaim {
    fn drop(&mut self) {
        let (state, available) = &APPLY;
        *state.lock().unwrap_or_else(|error| error.into_inner()) = false;
        available.notify_one();
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "lowercase")]
enum Runtime {
    Codex,
    Claude,
    Dsh,
    Kimi,
}

impl Runtime {
    fn name(self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::Claude => "claude",
            Self::Dsh => "dsh",
            Self::Kimi => "kimi",
        }
    }

    fn writable(self) -> bool {
        matches!(self, Self::Codex | Self::Claude)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Selection {
    source_runtime: Runtime,
    target_runtime: Runtime,
    skill_id: String,
    #[serde(default)]
    overwrite: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Apply {
    source_runtime: Runtime,
    target_runtime: Runtime,
    skill_id: String,
    #[serde(default)]
    overwrite: bool,
    action_id: String,
    preview_token: String,
    confirmation: Option<String>,
}

impl Apply {
    fn selection(&self) -> Selection {
        Selection {
            source_runtime: self.source_runtime,
            target_runtime: self.target_runtime,
            skill_id: self.skill_id.clone(),
            overwrite: self.overwrite,
        }
    }
}

#[derive(Clone)]
struct Ticket {
    created: Instant,
    selection: Selection,
    source_digest: String,
    destination: PathBuf,
    before: Option<String>,
    name: String,
    outcome: Outcome,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Outcome {
    Copied,
    Overwritten,
    Skipped,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Receipt {
    request_digest: String,
    outcome: Outcome,
    name: String,
    destination: PathBuf,
    before: Option<String>,
    after: String,
    complete: bool,
    #[serde(default)]
    backup_path: Option<PathBuf>,
}

type Result<T> = std::result::Result<T, ApiError>;

#[derive(Debug)]
struct ApiError(u16, &'static str, String);

fn bad(message: impl Into<String>) -> ApiError {
    ApiError(400, "invalid_request", message.into())
}
fn stale() -> ApiError {
    ApiError(
        409,
        "skill_copy_preview_stale",
        "the preview expired or the source or destination changed".into(),
    )
}
fn blocked(message: impl Into<String>) -> ApiError {
    ApiError(409, "skill_not_copyable", message.into())
}
fn io(error: impl std::fmt::Display) -> ApiError {
    ApiError(409, "skill_access_failed", error.to_string())
}
fn conflict() -> ApiError {
    ApiError(
        409,
        "skill_copy_action_conflict",
        "the action id belongs to a different request".into(),
    )
}

fn display(path: &Path) -> String {
    crate::agent_management::strip_verbatim_prefix(&path.to_string_lossy()).to_string()
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn body<T: serde::de::DeserializeOwned>(request: &SimpleHttpRequest) -> Result<T> {
    if request.body.len() > MAX_BODY {
        return Err(bad("request is too large"));
    }
    serde_json::from_slice(&request.body).map_err(bad_json)
}

fn bad_json(error: serde_json::Error) -> ApiError {
    bad(error.to_string())
}

pub fn is_path(path: &str) -> bool {
    matches!(path.split('?').next(), Some(PATH | COPY | PREVIEW))
}

pub fn handle(stream: &mut TcpStream, request: &SimpleHttpRequest) -> anyhow::Result<()> {
    let result = (|| match (request.method.as_str(), request.path.split('?').next()) {
        ("GET", Some(PATH)) => {
            let runtime = crate::http::query::query_value(&request.path, "runtime")
                .and_then(|value| serde_json::from_value::<Runtime>(json!(value)).ok())
                .ok_or_else(|| bad("runtime must be codex, claude, dsh or kimi"))?;
            catalog::list(runtime)
        }
        ("POST", Some(PREVIEW)) => preview(body(request)?, &catalog::HostRoots::live()),
        ("POST", Some(COPY)) => apply(
            body(request)?,
            &catalog::HostRoots::live(),
            &crate::config::paths::config_dir()
                .map_err(io)?
                .join("runtime-skill-copy"),
        ),
        _ => Err(ApiError(
            405,
            "method_not_allowed",
            "method not allowed".into(),
        )),
    })();
    match result {
        Ok(body) => write_json_response(stream, 200, "OK", &body),
        Err(ApiError(status, code, message)) => super::server::write_v2_error(
            stream,
            status,
            super::server::http_reason_for(status),
            code,
            &message,
            false,
            json!({}),
        ),
    }
}

pub(crate) fn sweep_startup() -> anyhow::Result<()> {
    let receipts = crate::config::paths::config_dir()?.join("runtime-skill-copy");
    // Apply creates the private registry before it can create any stage.
    // Fresh hosts need no runtime resolution or skill directory creation.
    if !receipts.try_exists()? {
        return Ok(());
    }
    let roots = catalog::HostRoots::live();
    let _claim = ApplyClaim::acquire();
    maintenance::sweep(&roots, &receipts).map_err(|error| anyhow::anyhow!("{}", error.2))
}

fn phrase(name: &str, target: Runtime) -> String {
    format!("COPY {name} TO {}", target.name().to_ascii_uppercase())
}

fn old_digest(path: &Path) -> Result<Option<String>> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => package::Package::read(path).map(|package| Some(package.digest)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(io(error)),
    }
}

fn preview(selection: Selection, roots: &catalog::HostRoots) -> Result<Value> {
    if !selection.source_runtime.writable()
        || !selection.target_runtime.writable()
        || selection.source_runtime == selection.target_runtime
    {
        return Err(ApiError(
            409,
            "unsupported_runtime",
            "copy requires Codex and Claude as distinct runtimes".into(),
        ));
    }
    let source = roots.find(&selection)?;
    let name = source
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| blocked("invalid skill name"))?;
    if !package::portable_name(name) {
        return Err(blocked("skill directory name is not portable"));
    }
    let bundle = package::Package::read(&source)?;
    let destination = roots.destination(selection.target_runtime)?.join(name);
    let destination_exists = std::fs::symlink_metadata(&destination).is_ok();
    let alternate = roots.alternate_collision(selection.target_runtime, name)?
        || catalog::target_collision(
            destination
                .parent()
                .ok_or_else(|| blocked("invalid destination"))?,
            name,
            &destination,
        )?;
    let mut warnings = bundle.warnings.clone();
    let (before, unsafe_target) = if destination_exists && selection.overwrite {
        match old_digest(&destination) {
            Ok(existing) => (existing, false),
            Err(error) => {
                warnings.push(error.2);
                (None, true)
            }
        }
    } else {
        (None, false)
    };
    if alternate {
        warnings.push("the same name also exists in another personal catalog root".into());
    }
    if bundle.name != name {
        warnings.push("the skill name differs from its directory name".into());
    }
    let (outcome, disposition) = if (destination_exists || alternate) && !selection.overwrite {
        (Some(Outcome::Skipped), "skip")
    } else if bundle.blocked
        || bundle.name != name
        || unsafe_target
        || (alternate && selection.overwrite)
        || source == destination
    {
        (None, "blocked")
    } else if destination_exists {
        (Some(Outcome::Overwritten), "overwrite")
    } else {
        (Some(Outcome::Copied), "copy")
    };
    let proof = outcome.map(|outcome| {
        let token = uuid::Uuid::new_v4().simple().to_string();
        let now = Instant::now();
        let mut tickets = PREVIEWS.lock().unwrap_or_else(|e| e.into_inner());
        tickets.retain(|_, ticket| now.duration_since(ticket.created) < PREVIEW_TTL);
        if tickets.len() >= MAX_PREVIEWS {
            if let Some(oldest) = tickets
                .iter()
                .min_by_key(|(_, t)| t.created)
                .map(|(token, _)| token.clone())
            {
                tickets.remove(&oldest);
            }
        }
        tickets.insert(
            token.clone(),
            Ticket {
                created: now,
                selection: selection.clone(),
                source_digest: bundle.digest.clone(),
                destination: destination.clone(),
                before,
                name: name.into(),
                outcome,
            },
        );
        token
    });
    let files: Vec<_> = bundle
        .files
        .iter()
        .map(|file| {
            json!({
                "path": file.relative.to_string_lossy().replace('\\', "/"),
                "bytes": file.bytes.len(), "script": file.script,
            })
        })
        .collect();
    Ok(json!({
        "name": name, "destination": display(&destination), "destinationExists": destination_exists || alternate,
        "disposition": disposition, "files": files, "frontmatter": bundle.frontmatter, "warnings": warnings,
        "sourceDigest": bundle.digest, "previewToken": proof,
        "confirmPhrase": outcome.filter(|o| *o != Outcome::Skipped).map(|_| phrase(name, selection.target_runtime)),
    }))
}

fn apply(request: Apply, roots: &catalog::HostRoots, receipts: &Path) -> Result<Value> {
    fn id(value: &str) -> bool {
        !value.is_empty()
            && value.len() <= 128
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
    }
    if !id(&request.action_id) || !id(&request.preview_token) {
        return Err(bad("invalid action id or preview token"));
    }
    let selection = request.selection();
    let request_digest = digest(
        &serde_json::to_vec(&json!([
            selection,
            request.preview_token,
            request.confirmation
        ]))
        .map_err(io)?,
    );
    let key = digest(request.action_id.as_bytes());
    let receipt_path = receipts.join(format!("{key}.json"));
    let _claim = ApplyClaim::acquire();

    match std::fs::read(&receipt_path) {
        Ok(bytes) => {
            let mut receipt: Receipt = serde_json::from_slice(&bytes).map_err(io)?;
            if receipt.request_digest != request_digest {
                return Err(conflict());
            }
            if !receipt.complete {
                finish(&receipt_path, &key, &mut receipt)?;
                if selection.target_runtime == Runtime::Codex {
                    super::codex_config::stop_warm_host();
                }
            }
            return Ok(reply(&request.action_id, &receipt, true));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(io(error)),
    }
    let ticket = {
        let previews = PREVIEWS.lock().unwrap_or_else(|error| error.into_inner());
        previews.get(&request.preview_token).cloned()
    }.ok_or_else(stale)?;
    if ticket.selection != selection || ticket.created.elapsed() >= PREVIEW_TTL {
        return Err(stale());
    }
    let expected_confirmation = phrase(&ticket.name, selection.target_runtime);
    if ticket.outcome != Outcome::Skipped
        && request.confirmation.as_deref() != Some(expected_confirmation.as_str())
    {
        return Err(ApiError(
            409,
            "skill_copy_confirmation_required",
            "enter the phrase from the copy preview".into(),
        ));
    }
    let source = roots.find(&selection)?;
    let bundle = package::Package::read(&source)?;
    if bundle.digest != ticket.source_digest
        || (bundle.blocked && ticket.outcome != Outcome::Skipped)
    {
        return Err(stale());
    }
    let target = roots.destination(selection.target_runtime)?;
    let alternate = roots.alternate_collision(selection.target_runtime, &ticket.name)?
        || catalog::target_collision(&target, &ticket.name, &ticket.destination)?;
    if target.join(&ticket.name) != ticket.destination {
        return Err(stale());
    }
    if ticket.outcome == Outcome::Skipped {
        if !alternate && std::fs::symlink_metadata(&ticket.destination).is_err() {
            return Err(stale());
        }
    } else if alternate || old_digest(&ticket.destination)? != ticket.before {
        return Err(stale());
    }

    crate::profiles::materialize::create_private_dir_all(receipts).map_err(io)?;
    let mut receipt = Receipt {
        request_digest,
        outcome: ticket.outcome,
        name: ticket.name,
        destination: ticket.destination,
        before: ticket.before,
        after: bundle.digest.clone(),
        complete: ticket.outcome == Outcome::Skipped,
        backup_path: None,
    };
    if !receipt.complete {
        crate::profiles::materialize::create_private_dir_all(&target).map_err(io)?;
        let staging = stage(&receipt, &key)?;
        std::fs::create_dir(&staging).map_err(io)?;
        if let Err(error) = bundle
            .write_to(&staging.join("new"))
            .and_then(|_| save(&receipt_path, &receipt))
        {
            let _ = checked_operation!(BulkDelete, std::fs::remove_dir_all(staging));
            return Err(error);
        }
    } else {
        save(&receipt_path, &receipt)?;
    }
    PREVIEWS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&request.preview_token);
    if !receipt.complete {
        finish(&receipt_path, &key, &mut receipt)?;
    }
    if selection.target_runtime == Runtime::Codex && receipt.outcome != Outcome::Skipped {
        super::codex_config::stop_warm_host();
    }
    Ok(reply(&request.action_id, &receipt, false))
}

fn stage(receipt: &Receipt, key: &str) -> Result<PathBuf> {
    let parent = receipt
        .destination
        .parent()
        .ok_or_else(|| blocked("invalid destination"))?;
    package::plain_dir(parent)?;
    Ok(parent.join(format!(".cutex-skill-copy-{key}")))
}

fn save(path: &Path, receipt: &Receipt) -> Result<()> {
    crate::config::atomic::write_private_pretty_json_atomic(
        path,
        receipt,
        "runtime skill copy receipt",
    )
    .map_err(io)
}

fn finish(path: &Path, key: &str, receipt: &mut Receipt) -> Result<()> {
    let stage = stage(receipt, key)?;
    let staged = stage.join("new");
    let backup = stage.join("old");
    package::plain_dir(&stage)?;
    let current = old_digest(&receipt.destination)?;
    // An overwrite can be interrupted between the two renames. The durable
    // receipt plus the digest of the moved directory authorizes recovery.
    if std::fs::symlink_metadata(&staged).is_ok() {
        if old_digest(&staged)?.as_deref() != Some(receipt.after.as_str()) {
            return Err(stale());
        }
        let saved = old_digest(&backup)?;
        if current == receipt.before && saved.is_none() {
            if current.is_some() {
                std::fs::rename(&receipt.destination, &backup).map_err(io)?;
            }
        } else if current.is_some() || saved != receipt.before {
            return Err(stale());
        }
        if let Err(error) = std::fs::rename(&staged, &receipt.destination) {
            if receipt.before.is_some() && std::fs::symlink_metadata(&receipt.destination).is_err()
            {
                let _ = std::fs::rename(&backup, &receipt.destination);
            }
            return Err(io(error));
        }
    } else if current.as_deref() != Some(receipt.after.as_str()) {
        return Err(stale());
    }
    // Keep old/ intact until the registry copy and completion receipt are durable.
    // A retry after either rename resumes with the same staged predecessor.
    if receipt.outcome == Outcome::Overwritten {
        let bundle = package::Package::read(&backup)?;
        if Some(&bundle.digest) != receipt.before.as_ref() {
            return Err(stale());
        }
        let root = path
            .parent()
            .ok_or_else(|| blocked("invalid receipt location"))?;
        receipt.backup_path = Some(maintenance::keep_backup(
            root,
            &receipt.destination,
            &bundle,
        )?);
    }
    receipt.complete = true;
    save(path, receipt)?;
    if package::plain_dir(&stage).is_ok() {
        let _ = checked_operation!(BulkDelete, std::fs::remove_dir_all(stage));
    }
    Ok(())
}

fn reply(action_id: &str, receipt: &Receipt, replayed: bool) -> Value {
    json!({"actionId": action_id, "outcome": receipt.outcome, "name": receipt.name,
        "destination": display(&receipt.destination), "backupPath": receipt.backup_path.as_deref().map(display), "replayed": replayed})
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
            let root =
                std::env::temp_dir().join(format!("runtime-skills-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir(&root).unwrap();
            for name in ["codex", "claude", "agents", "claude-native"] {
                std::fs::create_dir(root.join(name)).unwrap();
            }
            Self(root)
        }

        fn roots(&self) -> catalog::HostRoots {
            catalog::HostRoots {
                codex: Some(self.0.join("codex")),
                agents: Some(self.0.join("agents")),
                claude: Some(self.0.join("claude")),
                claude_native: Some(self.0.join("claude-native")),
            }
        }

        fn skill(&self, root: &str, file: &str) -> PathBuf {
            let dir = self.0.join(root).join("sample");
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(
                dir.join("SKILL.md"),
                format!("---\nname: sample\ndescription: Example skill\n---\n{file}\n"),
            )
            .unwrap();
            dir
        }

        fn selection(
            &self,
            runtime: Runtime,
            target: Runtime,
            dir: &Path,
            overwrite: bool,
        ) -> Selection {
            Selection {
                source_runtime: runtime,
                target_runtime: target,
                skill_id: digest(
                    format!(
                        "{}\0{}",
                        runtime.name(),
                        display(&dir.canonicalize().unwrap())
                    )
                    .as_bytes(),
                ),
                overwrite,
            }
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn request(
        selection: &Selection,
        preview: &Value,
        action: &str,
        confirmation: Option<&str>,
    ) -> Apply {
        Apply {
            source_runtime: selection.source_runtime,
            target_runtime: selection.target_runtime,
            skill_id: selection.skill_id.clone(),
            overwrite: selection.overwrite,
            action_id: action.into(),
            preview_token: preview["previewToken"].as_str().unwrap().into(),
            confirmation: confirmation.map(str::to_owned),
        }
    }

    #[test]
    fn transaction_claim_does_not_hold_the_admission_mutex() {
        let claim = ApplyClaim::acquire();
        assert!(*APPLY.0.try_lock().unwrap());
        drop(claim);
        assert!(!*APPLY.0.try_lock().unwrap());
    }

    #[test]
    fn preview_confirm_copy_replay_and_conflict() {
        let fixture = Fixture::new();
        let source = fixture.skill("codex", "source");
        std::fs::create_dir(source.join("scripts")).unwrap();
        std::fs::write(source.join("scripts/run.py"), b"print('fixture')").unwrap();
        let selection = fixture.selection(Runtime::Codex, Runtime::Claude, &source, false);
        let roots = fixture.roots();
        let preview = preview(selection.clone(), &roots).unwrap();
        assert_eq!(preview["disposition"], "copy");
        assert!(preview["files"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["path"] == "scripts/run.py" && row["script"] == true));
        assert!(preview["frontmatter"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row["change"] == "preserve"));
        let receipts = fixture.0.join("receipts");
        assert_eq!(
            apply(
                request(&selection, &preview, "action", None),
                &roots,
                &receipts
            )
            .unwrap_err()
            .1,
            "skill_copy_confirmation_required"
        );
        let phrase = preview["confirmPhrase"].as_str();
        let result = apply(
            request(&selection, &preview, "action", phrase),
            &roots,
            &receipts,
        )
        .unwrap();
        assert_eq!(result["outcome"], "copied");
        assert!(result["backupPath"].is_null());
        super::super::schema_export::assert_valid("runtime-skills", "result", &result);
        let staged = fixture.0.join("claude/sample/scripts/run.py");
        assert_eq!(std::fs::read(staged).unwrap(), b"print('fixture')");
        assert_eq!(
            apply(
                request(&selection, &preview, "action", phrase),
                &roots,
                &receipts
            )
            .unwrap()["replayed"],
            true
        );
        assert_eq!(
            apply(
                request(&selection, &preview, "action", Some("wrong")),
                &roots,
                &receipts
            )
            .unwrap_err()
            .1,
            "skill_copy_action_conflict"
        );
        assert_eq!(
            apply(
                request(&selection, &preview, "different-action", phrase),
                &roots,
                &receipts
            )
            .unwrap_err()
            .1,
            "skill_copy_preview_stale"
        );
    }

    #[test]
    fn skip_overwrite_and_refuse_destination_changed_after_review() {
        let fixture = Fixture::new();
        let source = fixture.skill("claude", "source");
        let dest = fixture.skill("codex", "existing");
        let roots = fixture.roots();
        let receipts = fixture.0.join("receipts");
        let selection = fixture.selection(Runtime::Claude, Runtime::Codex, &source, false);
        let skip = preview(selection.clone(), &roots).unwrap();
        assert_eq!(skip["disposition"], "skip");
        assert_eq!(
            apply(request(&selection, &skip, "skip", None), &roots, &receipts).unwrap()["outcome"],
            "skipped"
        );
        assert!(std::fs::read_to_string(dest.join("SKILL.md"))
            .unwrap()
            .contains("existing"));
        let overwrite = Selection {
            overwrite: true,
            ..selection
        };
        let first = preview(overwrite.clone(), &roots).unwrap();
        fixture.skill("codex", "changed");
        assert_eq!(
            apply(
                request(&overwrite, &first, "stale", first["confirmPhrase"].as_str()),
                &roots,
                &receipts
            )
            .unwrap_err()
            .1,
            "skill_copy_preview_stale"
        );
        let second = preview(overwrite.clone(), &roots).unwrap();
        assert_eq!(
            apply(
                request(
                    &overwrite,
                    &second,
                    "overwrite",
                    second["confirmPhrase"].as_str()
                ),
                &roots,
                &receipts
            )
            .unwrap()["outcome"],
            "overwritten"
        );
        assert!(std::fs::read_to_string(dest.join("SKILL.md"))
            .unwrap()
            .contains("source"));
    }

    #[test]
    fn backups_rotate_per_destination_and_survive_replay() {
        let fixture = Fixture::new();
        let source = fixture.skill("codex", "first");
        fixture.skill("claude", "original");
        let roots = fixture.roots();
        let receipts = fixture.0.join("receipts");
        let selection = fixture.selection(Runtime::Codex, Runtime::Claude, &source, true);
        let mut location = None;
        for (action, old, new) in [("one", "original", "first"), ("two", "first", "second")] {
            fixture.skill("codex", new);
            let plan = preview(selection.clone(), &roots).unwrap();
            let make = || request(&selection, &plan, action, plan["confirmPhrase"].as_str());
            let result = apply(make(), &roots, &receipts).unwrap();
            let backup = PathBuf::from(result["backupPath"].as_str().unwrap());
            assert_eq!(result["outcome"], "overwritten");
            super::super::schema_export::assert_valid("runtime-skills", "result", &result);
            assert!(std::fs::read_to_string(backup.join("SKILL.md"))
                .unwrap()
                .contains(old));
            assert_eq!(
                apply(make(), &roots, &receipts).unwrap()["backupPath"],
                result["backupPath"]
            );
            if let Some(prior) = location.replace(backup) {
                assert_eq!(Some(prior), location);
            }
            assert_eq!(
                std::fs::read_dir(receipts.join("backups")).unwrap().count(),
                1
            );
        }
    }

    #[test]
    fn startup_restores_interrupted_backup_rotation() {
        let fixture = Fixture::new();
        let receipts = fixture.0.join("receipts");
        let root = receipts.join("backups");
        let key = digest(b"destination");
        let previous = root.join(format!(".previous-{key}"));
        let incoming = root.join(format!(".incoming-{key}"));
        std::fs::create_dir_all(&previous).unwrap();
        std::fs::write(previous.join("SKILL.md"), "original").unwrap();
        std::fs::create_dir(&incoming).unwrap();
        maintenance::sweep(&fixture.roots(), &receipts).unwrap();
        assert_eq!(
            std::fs::read_to_string(root.join(key).join("SKILL.md")).unwrap(),
            "original"
        );
        assert!(!incoming.exists());
        assert!(!previous.exists());
    }

    #[test]
    fn rejects_hard_links_and_package_limits() {
        let fixture = Fixture::new();
        let dir = fixture.skill("codex", "sample");
        let extra = dir.join("extra");
        std::fs::hard_link(dir.join("SKILL.md"), &extra).unwrap();
        assert!(package::Package::read(&dir)
            .err()
            .unwrap()
            .2
            .contains("hard links"));
        std::fs::remove_file(&extra).unwrap();
        std::fs::File::create(&extra)
            .unwrap()
            .set_len(16 * 1024 * 1024 + 1)
            .unwrap();
        assert!(package::Package::read(&dir)
            .err()
            .unwrap()
            .2
            .contains("size limit"));
        std::fs::remove_file(&extra).unwrap();
        for n in 0..2000 {
            std::fs::File::create(dir.join(n.to_string())).unwrap();
        }
        assert!(package::Package::read(&dir)
            .err()
            .unwrap()
            .2
            .contains("too many entries"));
    }

    #[test]
    fn staging_rechecks_destination_root() {
        let fixture = Fixture::new();
        let link = fixture.0.join("linked-root");
        assert!(crate::artifacts::paths::tests::make_dir_link(
            &fixture.0.join("claude"),
            &link
        ));
        let r = Receipt {
            request_digest: String::new(),
            outcome: Outcome::Copied,
            name: "sample".into(),
            destination: link.join("sample"),
            before: None,
            after: String::new(),
            complete: false,
            backup_path: None,
        };
        assert_eq!(stage(&r, "test").unwrap_err().1, "skill_not_copyable");
    }

    #[test]
    fn startup_sweeps_orphans_and_expires_only_complete_receipts() {
        let fixture = Fixture::new();
        let receipts = fixture.0.join("receipts");
        std::fs::create_dir(&receipts).unwrap();
        let root = fixture.roots().destination(Runtime::Claude).unwrap();
        for (tag, complete) in [
            ("orphan", None),
            ("pending", Some(false)),
            ("done", Some(true)),
        ] {
            let key = digest(tag.as_bytes());
            let stage = root.join(format!(".cutex-skill-copy-{key}"));
            std::fs::create_dir_all(stage.join("new")).unwrap();
            if let Some(complete) = complete {
                let r = Receipt {
                    request_digest: key.clone(),
                    outcome: Outcome::Copied,
                    name: "sample".into(),
                    destination: root.join("sample"),
                    before: None,
                    after: key.clone(),
                    complete,
                    backup_path: None,
                };
                let path = receipts.join(format!("{key}.json"));
                save(&path, &r).unwrap();
                std::fs::File::options()
                    .write(true)
                    .open(path)
                    .unwrap()
                    .set_modified(std::time::SystemTime::now() - Duration::from_secs(31 * 86400))
                    .unwrap();
            }
        }
        let untouched = root
            .join(format!(".cutex-skill-copy-{}", digest(b"old")))
            .join("old");
        std::fs::create_dir_all(&untouched).unwrap();
        maintenance::sweep(&fixture.roots(), &receipts).unwrap();
        for tag in ["orphan", "pending", "done"] {
            let key = digest(tag.as_bytes());
            assert_eq!(
                root.join(format!(".cutex-skill-copy-{key}")).exists(),
                tag == "pending"
            );
            assert_eq!(
                receipts.join(format!("{key}.json")).exists(),
                tag == "pending"
            );
        }
        assert!(untouched.exists());
    }

    #[test]
    fn rejects_permissions_and_changed_source() {
        let fixture = Fixture::new();
        let source = fixture.skill("codex", "source");
        let roots = fixture.roots();
        let selection = fixture.selection(Runtime::Codex, Runtime::Claude, &source, false);
        let first = preview(selection.clone(), &roots).unwrap();
        let md = source.join("SKILL.md");
        std::fs::write(
            &md,
            "---\nname: sample\ndescription: test\nallowed-tools: Bash\n---\n",
        )
        .unwrap();
        let blocked = preview(selection.clone(), &roots).unwrap();
        assert_eq!(blocked["disposition"], "blocked");
        assert!(blocked["previewToken"].is_null());
        assert_eq!(
            apply(
                request(&selection, &first, "stale", first["confirmPhrase"].as_str()),
                &roots,
                &fixture.0.join("receipts")
            )
            .unwrap_err()
            .1,
            "skill_copy_preview_stale"
        );
    }

    #[test]
    fn rejects_linked_contents() {
        let fixture = Fixture::new();
        let source = fixture.skill("codex", "source");
        let target = fixture.0.join("agents");
        #[cfg(windows)]
        {
            let r = std::process::Command::new("cmd")
                .args(["/d", "/c", "mklink", "/J"])
                .arg(source.join("link"))
                .arg(&target)
                .output()
                .unwrap();
            assert!(r.status.success(), "{:?}", r);
        }
        #[cfg(unix)]
        std::os::unix::fs::symlink(&target, source.join("link")).unwrap();
        let selection = fixture.selection(Runtime::Codex, Runtime::Claude, &source, false);
        assert_eq!(
            preview(selection, &fixture.roots()).unwrap_err().1,
            "skill_not_copyable"
        );
    }

    #[test]
    fn resume_after_overwrite_moves_the_old_directory() {
        let fixture = Fixture::new();
        let source = fixture.skill("codex", "source");
        let dest = fixture.skill("claude", "old").canonicalize().unwrap();
        let bundle = package::Package::read(&source).unwrap();
        let mut receipt = Receipt {
            request_digest: String::new(),
            outcome: Outcome::Overwritten,
            name: "sample".into(),
            before: old_digest(&dest).unwrap(),
            after: bundle.digest.clone(),
            destination: dest.clone(),
            complete: false,
            backup_path: None,
        };
        let stage = stage(&receipt, "recovery").unwrap();
        std::fs::create_dir(&stage).unwrap();
        bundle.write_to(&stage.join("new")).unwrap();
        std::fs::rename(&dest, stage.join("old")).unwrap();
        finish(&fixture.0.join("receipt.json"), "recovery", &mut receipt).unwrap();
        assert!(receipt.complete);
        assert_eq!(
            old_digest(&dest).unwrap().as_deref(),
            Some(bundle.digest.as_str())
        );
        assert!(!stage.exists());
    }
}
