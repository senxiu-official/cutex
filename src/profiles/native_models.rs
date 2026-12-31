//! Model choices for profiles without an editable `model_catalog_json`
//! (built-in OpenAI provider with ChatGPT auth / official profiles, and
//! Claude profiles), for `GET /v2/profiles/{profile}/models`.
//!
//! Codex: cute-codex resolves its model list in the models manager from, in
//! order, the remote `/models` catalog cached in `<CODEX_HOME>/models_cache.json`
//! (written by every native that refreshed models, 5 minute TTL for the native
//! itself) and the catalog compiled into the binary (`codex debug models
//! --bundled`). Cutex reads the same two sources without a running session:
//! the shared native home's cache file first (what a runtime would show,
//! including server-side additions), else the bundled catalog of the selected
//! deployment's CLI, run once and memoized for its verified file. Neither path
//! contacts the network or starts an app-server. Rows keep the native
//! `ModelInfo` (snake_case) shape so `catalog_api::model_view` renders them.
//! `modelsSource.native {version, cliSha256}` names the deployed native CLI
//! (`--version`, memoized per digest); for a `nativeCache` list,
//! `modelsSource.notInBundled` lists cached slugs the deployed CLI's bundled
//! catalog lacks (server-side additions a newer native wrote into the cache).
//!
//! Claude: the selected adapter's shared reference catalog, filtered by its
//! CLI version; older adapters retain the legacy alias fallback.

use crate::platform::lock_accounting::checked_operation;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::Context;
use serde_json::{json, Value};

use crate::launch::stock::VerifiedFile;
use crate::launch::stock::StockBundle;
use crate::agent_management::{launch_file_stamp, LaunchFileStamp};
use crate::launch::local_deployment::LocalDeployment;
use crate::profiles::model::{CliKind, StoredAccount};

/// Native models cache file inside a codex home (models-manager `MODEL_CACHE_FILE`).
pub const NATIVE_MODELS_CACHE_FILE: &str = "models_cache.json";

/// Claude Code aliases offered for Claude profiles: (alias, display name, effort supported).
pub const CLAUDE_MODEL_ALIASES: &[(&str, &str, bool)] = &[
    ("opus", "Opus", true),
    ("sonnet", "Sonnet", true),
    ("haiku", "Haiku", false),
    ("opus[1m]", "Opus (1M context)", true),
    ("sonnet[1m]", "Sonnet (1M context)", true),
];
/// `ClaudeEffort` values, in order.
pub const CLAUDE_EFFORTS: &[&str] = &["low", "medium", "high", "xhigh", "max"];

/// Rows plus a `modelsSource` description.
pub struct NativeModels {
    pub rows: Vec<Value>,
    pub source: Value,
}

/// Models for a profile whose catalog is not editable. `selected` is kept even
/// when the native marks it hidden. Never fails: an unavailable source yields
/// `None` and the caller reports no models.
pub fn for_profile(account: &StoredAccount, selected: Option<&str>) -> Result<NativeModels, String> {
    match account.cli_kind {
        CliKind::Claude => Ok(super::claude_models::for_profile(account, selected)),
        CliKind::Codex => codex_models(Rows::Picker(selected), true),
        CliKind::Dsh => Ok(super::dsh::models(account)),
        CliKind::Kimi => Ok(super::kimi::native_models(account)),
        CliKind::Antigravity => Ok(antigravity_models()),
    }
}

/// Which native rows a caller needs.
#[derive(Clone, Copy)]
pub enum Rows<'a> {
    /// What a picker shows: rows the native hides are dropped, except `selected`.
    Picker(Option<&'a str>),
    /// Every row, hidden ones included (visibility is a display property).
    All,
}

/// The complete upstream list of an official Codex profile, hidden rows
/// included (`profile-catalog-overlay` resolves against this and applies
/// visibility only for display). Claude profiles: their picker list.
pub fn upstream_for_profile(account: &StoredAccount) -> Result<NativeModels, String> {
    match account.cli_kind {
        CliKind::Claude => Ok(super::claude_models::for_profile(account, None)),
        CliKind::Codex => codex_models(Rows::All, true),
        CliKind::Dsh => Ok(super::dsh::models(account)),
        CliKind::Kimi => Ok(super::kimi::native_models(account)),
        CliKind::Antigravity => Ok(antigravity_models()),
    }
}

/// Launch configuration needs the effective rows. Source details for the
/// settings UI can start two extra processes even when those rows are on disk.
pub(crate) fn codex_rows(which: Rows<'_>) -> Result<Vec<Value>, String> {
    codex_models(which, false).map(|models| models.rows)
}

#[derive(Clone, Copy)]
pub(crate) enum StockCatalogRead<'a> {
    Direct,
    Locked(Option<&'a PreparedStockCatalog>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StockProbeKind {
    BundledRows,
    ModelContext,
    Version,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StockCatalogSource {
    kind: StockProbeKind,
    home: PathBuf,
    manifest: PathBuf,
    manifest_stamp: LaunchFileStamp,
    executable: VerifiedFile,
    executable_stamp: LaunchFileStamp,
}

impl StockCatalogSource {
    fn selected(deployment: &LocalDeployment, kind: StockProbeKind) -> anyhow::Result<(Self, StockBundle)> {
        let manifest = deployment.bundle_manifest.clone();
        let manifest_stamp = launch_file_stamp(&manifest).context("native catalog manifest unavailable")?;
        let bundle: StockBundle = serde_json::from_slice(&std::fs::read(&manifest)?)?;
        let executable = match kind {
            StockProbeKind::BundledRows => bundle.cli.clone().context("the selected native bundle has no CLI to list bundled models")?,
            StockProbeKind::ModelContext | StockProbeKind::Version => bundle.executable.clone(),
        };
        let executable_stamp = executable.launch_stamp()?;
        anyhow::ensure!(
            launch_file_stamp(&manifest).as_ref() == Some(&manifest_stamp),
            StockCatalogChanged
        );
        Ok((Self { kind, home: deployment.native_home.clone(), manifest, manifest_stamp, executable, executable_stamp }, bundle))
    }

    fn recheck_selected(&self) -> Result<(LocalDeployment, StockBundle), StockCatalogChanged> {
        if let Ok(Some(deployment)) = LocalDeployment::selected() {
            if let Ok((selected, bundle)) = Self::selected(&deployment, self.kind) {
                if selected == *self {
                    return Ok((deployment, bundle));
                }
            }
        }
        Err(StockCatalogChanged)
    }
}

/// Identity of the installed executables used during managed configuration.
pub(crate) fn selected_probe_witnesses() -> anyhow::Result<Vec<StockCatalogSource>> {
    let Some(deployment) = LocalDeployment::selected()? else {
        return Ok(Vec::new());
    };
    let mut sources = Vec::new();
    for kind in [StockProbeKind::ModelContext, StockProbeKind::BundledRows] {
        match StockCatalogSource::selected(&deployment, kind) {
            Ok((source, _)) => sources.push(source),
            Err(error) if stock_catalog_boundary_error(&error) => return Err(error),
            Err(_) => {}
        }
    }
    Ok(sources)
}

#[derive(Debug)]
pub(crate) struct StockCatalogChanged;

impl std::fmt::Display for StockCatalogChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("stock native catalog deployment changed; retry with the current deployment")
    }
}
impl std::error::Error for StockCatalogChanged {}

#[derive(Debug)]
pub(crate) struct OverlayCacheVersionMismatch {
    pub(crate) client: String,
    expected: String,
}

impl std::fmt::Display for OverlayCacheVersionMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "shared model cache is from Native {}; selected public version is {}", self.client, self.expected)
    }
}

impl std::error::Error for OverlayCacheVersionMismatch {}

#[derive(Debug)]
pub(crate) struct StockCatalogRequired(StockCatalogSource);

impl std::fmt::Display for StockCatalogRequired {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0.kind {
            StockProbeKind::BundledRows => f.write_str("stock native catalog requires preparation outside the host fence"),
            StockProbeKind::ModelContext => f.write_str("stock model-context capability requires preparation outside the host fence"),
            StockProbeKind::Version => f.write_str("stock model-cache version requires preparation outside the host fence"),
        }
    }
}
impl std::error::Error for StockCatalogRequired {}

#[derive(Default)]
pub(crate) struct PreparedStockCatalog {
    // Existing offline fallback is preserved when the native CLI fails.
    rows: Option<(StockCatalogSource, Result<Vec<Value>, String>)>,
    context: Option<(StockCatalogSource, bool)>,
    version: Option<(StockCatalogSource, Result<String, String>)>,
}

impl StockCatalogRequired {
    pub(crate) fn prepare(&self, prepared: &mut PreparedStockCatalog) -> anyhow::Result<()> {
        let (_, bundle) = self.0.recheck_selected()?;
        match self.0.kind {
            StockProbeKind::BundledRows => {
                let rows = bundled_models(&self.0.executable, &self.0.home).map_err(|error| format!("{error:#}"));
                prepared.rows = Some((self.0.clone(), rows));
            }
            StockProbeKind::ModelContext => {
                let supported = super::model_variants::bundle_context_supported(&bundle, &self.0.home).unwrap_or(false);
                prepared.context = Some((self.0.clone(), supported));
            }
            StockProbeKind::Version => {
                let version = native_version(&self.0.executable, &self.0.home).map_err(|error| error.to_string());
                prepared.version = Some((self.0.clone(), version));
            }
        }
        self.0.recheck_selected()?;
        Ok(())
    }
}

impl StockCatalogRead<'_> {
    /// Match the public client version sent to the catalog endpoint; private
    /// build suffixes do not participate in that request.
    pub(crate) fn selected_overlay_cache(self) -> anyhow::Result<NativeModels> {
        let deployment = LocalDeployment::selected()?.context("no Native deployment selected")?;
        let bytes = std::fs::read(deployment.native_home.join(NATIVE_MODELS_CACHE_FILE))
            .context("shared Native model cache unavailable")?;
        let cache = parse_cache_rows(&bytes, Rows::All).context("shared Native model cache has no usable rows")?;
        let client = cache.source["clientVersion"].as_str().context("shared Native model cache has no client version")?;
        let bundle: StockBundle = serde_json::from_slice(&std::fs::read(&deployment.bundle_manifest)?)?;
        let version = crate::launch::version_registry::load_relaxed()
            .and_then(|registry| registry.runtime_version(bundle.executable.sha256.as_str()).map(str::to_owned));
        let version = match version {
            Some(version) => version,
            None => {
                let (source, _) = StockCatalogSource::selected(&deployment, StockProbeKind::Version)?;
                let version = match self {
                    Self::Direct => native_version(&source.executable, &source.home)?,
                    Self::Locked(prepared) => {
                        if let Some((probe, version)) = prepared.and_then(|prepared| prepared.version.as_ref()) {
                            probe.recheck_selected()?;
                            version.clone().map_err(anyhow::Error::msg)?
                        } else if let Some(version) = cached_native_version(&source.executable)? {
                            version
                        } else {
                            return Err(StockCatalogRequired(source).into());
                        }
                    }
                };
                source.recheck_selected()?;
                version
            }
        };
        let version = semver::Version::parse(&version).context("selected Native has no usable public version")?;
        let expected = format!("{}.{}.{}", version.major, version.minor, version.patch);
        if client != expected {
            return Err(OverlayCacheVersionMismatch { client: client.into(), expected }.into());
        }
        Ok(cache)
    }

    pub(crate) fn rows(self, which: Rows<'_>) -> anyhow::Result<Vec<Value>> {
        let Self::Locked(prepared) = self else {
            return codex_rows(which).map_err(anyhow::Error::msg);
        };
        let prepared = prepared.and_then(|prepared| prepared.rows.as_ref());
        let deployment = match prepared {
            Some((source, _)) => source.recheck_selected()?.0,
            None => LocalDeployment::selected()?.context("no local runtime deployment is selected")?,
        };
        if let Some(models) = cached_rows(&deployment.native_home, which) {
            return Ok(models.rows);
        }
        if let Some((_, rows)) = prepared {
            return rows.clone().map(|rows| select_rows(rows, which)).map_err(anyhow::Error::msg);
        }
        let (source, _) = StockCatalogSource::selected(&deployment, StockProbeKind::BundledRows)?;
        if let Some(rows) = cached_bundled_rows(&source.executable, &source.executable_stamp)? {
            source.recheck_selected()?;
            return Ok(select_rows(rows, which));
        }
        Err(StockCatalogRequired(source).into())
    }

    pub(crate) fn context_supported(self, account: &StoredAccount) -> anyhow::Result<bool> {
        let Self::Locked(prepared) = self else {
            return Ok(super::model_variants::context_supported(account));
        };
        if account.cli_kind != CliKind::Codex {
            return Ok(false);
        }
        if let Some((source, supported)) = prepared.and_then(|prepared| prepared.context.as_ref()) {
            source.recheck_selected()?;
            return Ok(*supported);
        }
        let Ok(Some(deployment)) = LocalDeployment::selected() else {
            return Ok(false);
        };
        let (source, bundle) = match StockCatalogSource::selected(&deployment, StockProbeKind::ModelContext) {
            Ok(value) => value,
            Err(error) if stock_catalog_boundary_error(&error) => return Err(error),
            Err(_) => return Ok(false),
        };
        if let Some(supported) = super::model_variants::cached_bundle_context_support(&bundle)? {
            source.recheck_selected()?;
            return Ok(supported);
        }
        Err(StockCatalogRequired(source).into())
    }
}

pub(crate) fn stock_catalog_boundary_error(error: &anyhow::Error) -> bool {
    error.is::<StockCatalogRequired>() || error.is::<StockCatalogChanged>()
}

fn selected_cli(deployment: &LocalDeployment) -> Result<VerifiedFile, String> {
    let bundle: crate::launch::stock::StockBundle = std::fs::read(&deployment.bundle_manifest)
        .map_err(|error| error.to_string())
        .and_then(|bytes| serde_json::from_slice(&bytes).map_err(|error| error.to_string()))?;
    bundle.cli.ok_or_else(|| "the selected native bundle has no CLI to list bundled models".to_string())
}

fn codex_models(which: Rows<'_>, include_source_details: bool) -> Result<NativeModels, String> {
    let deployment = crate::launch::local_deployment::LocalDeployment::selected()
        .map_err(|error| format!("{error:#}"))?
        .ok_or_else(|| "no local runtime deployment is selected".to_string())?;
    if let Some(mut models) = cached_rows(&deployment.native_home, which) {
        // Which deployed native the cache is compared against, and
        // which cached models that native does not bundle.
        if include_source_details {
            if let Ok(cli) = selected_cli(&deployment) {
                models.source["native"] = native_view(&cli, &deployment.native_home);
                models.source["notInBundled"] = match bundled_models(&cli, &deployment.native_home) {
                    Ok(bundled) => json!(not_in_bundled(&models.rows, &bundled)),
                    Err(_) => Value::Null,
                };
            }
        }
        return Ok(models);
    }
    let cli = selected_cli(&deployment)?;
    let rows = bundled_models(&cli, &deployment.native_home).map_err(|error| format!("{error:#}"))?;
    Ok(NativeModels {
        rows: select_rows(rows, which),
        source: json!({
            "kind": "nativeBundled",
            "cliSha256": cli.sha256.as_str(),
            "native": if include_source_details { native_view(&cli, &deployment.native_home) } else { Value::Null },
        }),
    })
}

/// `<native_home>/models_cache.json`, if present and non-empty.
pub fn cached_models(native_home: &Path, selected: Option<&str>) -> Option<NativeModels> {
    cached_rows(native_home, Rows::Picker(selected))
}

fn cached_rows(native_home: &Path, which: Rows<'_>) -> Option<NativeModels> {
    let bytes = std::fs::read(native_home.join(NATIVE_MODELS_CACHE_FILE)).ok()?;
    parse_cache_rows(&bytes, which)
}

#[cfg(test)]
fn parse_cache(bytes: &[u8], selected: Option<&str>) -> Option<NativeModels> {
    parse_cache_rows(bytes, Rows::Picker(selected))
}

fn parse_cache_rows(bytes: &[u8], which: Rows<'_>) -> Option<NativeModels> {
    let value: Value = serde_json::from_slice(bytes).ok()?;
    let rows = value.get("models")?.as_array()?.clone();
    let rows = select_rows(rows, which);
    (!rows.is_empty()).then(|| NativeModels {
        rows,
        source: json!({
            "kind": "nativeCache",
            "fetchedAt": value.get("fetched_at"),
            "clientVersion": value.get("client_version"),
        }),
    })
}

/// Drop rows without a slug and rows the native hides from pickers (except
/// the selected model), ordered like the native picker (`priority`).
pub fn visible_rows(rows: Vec<Value>, selected: Option<&str>) -> Vec<Value> {
    select_rows(rows, Rows::Picker(selected))
}

/// Whether a picker shows `row`: the native hides `visibility: hide` rows,
/// except the selected model.
pub fn shown_in_picker(row: &Value, selected: Option<&str>) -> bool {
    row.get("visibility").and_then(Value::as_str) != Some("hide")
        || row.get("slug").and_then(Value::as_str).is_some_and(|slug| Some(slug) == selected)
}

/// Match Native's model/list default: filter by auth, then prefer the first
/// picker-visible model in priority order, with the first hidden model as fallback.
pub(crate) fn default_model(rows: &[Value], chatgpt: bool) -> Option<String> {
    rows.iter()
        .filter(|row| chatgpt || row["supported_in_api"].as_bool() == Some(true))
        .filter_map(|row| {
            let slug = row["slug"].as_str()?;
            let priority = row["priority"].as_i64()?;
            let visible = row["visibility"].as_str()? == "list";
            (!slug.trim().is_empty()).then_some((!visible, priority, slug))
        })
        .min_by_key(|(hidden, priority, _)| (*hidden, *priority))
        .map(|(_, _, slug)| slug.to_owned())
}

fn select_rows(rows: Vec<Value>, which: Rows<'_>) -> Vec<Value> {
    let mut rows: Vec<Value> = rows
        .into_iter()
        .filter(|row| {
            row.get("slug").and_then(Value::as_str).is_some()
                && match which {
                    Rows::Picker(selected) => shown_in_picker(row, selected),
                    Rows::All => true,
                }
        })
        .collect();
    rows.sort_by_key(|row| row.get("priority").and_then(Value::as_i64).unwrap_or(i64::MAX));
    rows
}

/// Slugs of `rows` that the bundled catalog does not contain. Rows the native
/// hides (`visibility: hide`, server-side entries such as `gpt-reserve`) are
/// not offered to anyone, so a missing one is no reason to update the native.
pub fn not_in_bundled(rows: &[Value], bundled: &[Value]) -> Vec<String> {
    let bundled: std::collections::HashSet<&str> =
        bundled.iter().filter_map(|row| row.get("slug").and_then(Value::as_str)).collect();
    rows.iter()
        .filter(|row| row.get("visibility").and_then(Value::as_str) != Some("hide"))
        .filter_map(|row| row.get("slug").and_then(Value::as_str))
        .filter(|slug| !bundled.contains(slug))
        .map(str::to_string)
        .collect()
}

/// `{version, cliSha256}` of the deployed native CLI (`version` null when
/// `--version` cannot be read).
pub fn native_view(cli: &VerifiedFile, native_home: &Path) -> Value {
    json!({
        "version": native_version(cli, native_home).ok(),
        "cliSha256": cli.sha256.as_str(),
    })
}

/// `codex-cli 0.157.1-r46` → `0.157.1-r46`.
pub fn parse_cli_version(output: &str) -> Option<String> {
    let line = output.lines().map(str::trim).find(|line| !line.is_empty())?;
    let version = line.rsplit(' ').next()?.trim();
    (!version.is_empty() && version.len() <= 64 && !version.chars().any(char::is_control))
        .then(|| version.to_string())
}

static VERSION: Mutex<Vec<(String, String)>> = Mutex::new(Vec::new());

fn cached_native_version(binary: &VerifiedFile) -> anyhow::Result<Option<String>> {
    let memo = VERSION.lock().map_err(|_| anyhow::anyhow!("native version cache poisoned"))?;
    Ok(memo.iter().find(|(sha, _)| sha == binary.sha256.as_str()).map(|(_, version)| version.clone()))
}

/// `<cli> --version`, memoized per CLI digest.
pub fn native_version(cli: &VerifiedFile, native_home: &Path) -> anyhow::Result<String> {
    let key = cli.sha256.as_str().to_string();
    if let Some(version) = cached_native_version(cli)? {
        return Ok(version);
    }
    cli.validate()?;
    let out = run_cli(cli, &["--version"], native_home, std::time::Duration::from_secs(10))?;
    let version = parse_cli_version(&String::from_utf8_lossy(&out)).context("native CLI printed no version")?;
    let mut memo = VERSION.lock().map_err(|_| anyhow::anyhow!("native version cache poisoned"))?;
    if memo.len() >= 16 {
        memo.remove(0);
    }
    memo.push((key, version.clone()));
    Ok(version)
}

#[derive(Debug)]
pub(crate) struct NativeCliExit {
    pub status: std::process::ExitStatus,
    args: String,
}
impl std::fmt::Display for NativeCliExit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "native CLI `{}` failed ({})", self.args, self.status)
    }
}
impl std::error::Error for NativeCliExit {}

pub(crate) fn run_cli(cli: &VerifiedFile, args: &[&str], native_home: &Path, timeout: std::time::Duration) -> anyhow::Result<Vec<u8>> {
    let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
    let mut command = std::process::Command::new(&cli.path);
    command.env("CODEX_HOME", native_home);
    run_cli_command(command, args, timeout)
}

fn run_cli_command(mut command: std::process::Command, args: &[&str], timeout: std::time::Duration) -> anyhow::Result<Vec<u8>> {
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        command.creation_flags(windows_sys::Win32::System::Threading::CREATE_NO_WINDOW);
    }
    // The reader uses blocking IO. On Windows the parent end from
    // Stdio::piped is overlapped, so use a synchronous pipe instead.
    let (mut stdout, child_stdout) = std::io::pipe().context("native CLI stdout pipe could not be created")?;
    command.args(args)
        .stdin(std::process::Stdio::null())
        .stdout(child_stdout)
        .stderr(std::process::Stdio::null());
    let reader = std::thread::Builder::new().spawn(move || {
        let mut out = Vec::new();
        std::io::Read::read_to_end(&mut stdout, &mut out).map(|_| out)
    }).context("native CLI stdout reader could not be started")?;
    let mut child = command.spawn().context("native CLI could not be started")?;
    drop(command); // Close the parent's copy of the writer before waiting for EOF.
    let deadline = std::time::Instant::now() + timeout;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) => {}
            Err(error) => {
                let _ = checked_operation!(ProcessStop, child.kill());
                let _ = checked_operation!(ProcessWait, child.wait());
                return Err(error).context("native CLI status could not be read");
            }
        }
        if std::time::Instant::now() >= deadline {
            let _ = checked_operation!(ProcessStop, child.kill());
            let _ = checked_operation!(ProcessWait, child.wait());
            anyhow::bail!("native CLI did not finish `{}` within {}s", args.join(" "), timeout.as_secs());
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    };
    let out = checked_operation!(ThreadWait, reader.join()).map_err(|_| anyhow::anyhow!("native CLI reader panicked"))??;
    if !status.success() {
        return Err(NativeCliExit { status, args: args.join(" ") }.into());
    }
    Ok(out)
}

type BundledCatalogMemo = (VerifiedFile, LaunchFileStamp, Vec<Value>);
static BUNDLED: Mutex<Option<BundledCatalogMemo>> = Mutex::new(None);

fn cached_bundled_rows(cli: &VerifiedFile, stamp: &LaunchFileStamp) -> anyhow::Result<Option<Vec<Value>>> {
    let memo = BUNDLED.lock().map_err(|_| anyhow::anyhow!("bundled model cache poisoned"))?;
    Ok(memo.as_ref().and_then(|(cached, identity, rows)| {
        (cached == cli && identity == stamp).then(|| rows.clone())
    }))
}

/// `<cli> debug models --bundled`, memoized for the verified CLI file.
pub fn bundled_models(cli: &VerifiedFile, native_home: &Path) -> anyhow::Result<Vec<Value>> {
    let stamp = cli.launch_stamp()?;
    if let Some(rows) = cached_bundled_rows(cli, &stamp)? {
        cli.require_launch_stamp(&stamp)?;
        return Ok(rows);
    }
    cli.validate()?;
    cli.require_launch_stamp(&stamp)?;
    let out = run_cli(cli, &["debug", "models", "--bundled"], native_home, std::time::Duration::from_secs(15))?;
    cli.require_launch_stamp(&stamp)?;
    let value: Value = serde_json::from_slice(&out).context("native bundled model list is not JSON")?;
    let rows = value
        .get("models")
        .and_then(Value::as_array)
        .cloned()
        .context("native bundled model list has no models")?;
    *BUNDLED.lock().map_err(|_| anyhow::anyhow!("bundled model cache poisoned"))? =
        Some((cli.clone(), stamp, rows.clone()));
    Ok(rows)
}

/// Claude aliases (plus the selected model when it is not an alias), as
/// native-shaped rows.
pub fn claude_models(selected: Option<&str>) -> NativeModels {
    let row = |slug: &str, display: &str, effort: bool| {
        let levels: Vec<Value> = if effort {
            CLAUDE_EFFORTS.iter().map(|effort| json!({ "effort": effort })).collect()
        } else {
            Vec::new()
        };
        json!({
            "slug": slug,
            "display_name": display,
            "supported_reasoning_levels": levels,
            "default_reasoning_level": Value::Null,
            "input_modalities": ["text", "image"],
            "kind": "alias",
            "source": "legacyAlias",
            "accountAvailability": "unknown",
        })
    };
    let mut rows: Vec<Value> = CLAUDE_MODEL_ALIASES
        .iter()
        .map(|(slug, display, effort)| row(slug, &format!("{display} (alias)"), *effort))
        .collect();
    if let Some(selected) = selected.filter(|s| !s.trim().is_empty()) {
        if !CLAUDE_MODEL_ALIASES.iter().any(|(slug, _, _)| *slug == selected) {
            let mut custom = row(selected, selected, true);
            custom["kind"] = json!("custom");
            custom["source"] = json!("selected");
            rows.push(custom);
        }
    }
    NativeModels { rows, source: json!({ "kind": "claudeAliases" }) }
}

#[cfg(test)]
mod tests {
    #[test]
    fn native_cli_captures_large_stdout() {
        use std::io::Write;

        const CHILD: &str = "CUTEX_NATIVE_CLI_CAPTURE_TEST_CHILD";
        const SIZE: usize = 128 * 1024;
        if crate::config::env::var_os(CHILD).is_some() {
            std::io::stdout().write_all(&vec![b'm'; SIZE]).unwrap();
            return;
        }
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command.env_remove(crate::config::env::current_name(CHILD).as_ref()).env(CHILD, "1");
        let out = super::run_cli_command(
            command,
            &["--exact", "profiles::native_models::tests::native_cli_captures_large_stdout", "--nocapture"],
            std::time::Duration::from_secs(10),
        ).unwrap();
        assert!(out.windows(SIZE).any(|chunk| chunk.iter().all(|byte| *byte == b'm')));
    }

    #[test]
    fn native_default_matches_picker_order_and_auth() {
        let rows = serde_json::json!([
            {"slug":"hidden", "visibility":"hide", "priority":0, "supported_in_api":true},
            {"slug":"api", "visibility":"list", "priority":3, "supported_in_api":true},
            {"slug":"subscription", "visibility":"list", "priority":1, "supported_in_api":false}
        ]);
        let rows = rows.as_array().unwrap();
        assert_eq!(super::default_model(rows, true).as_deref(), Some("subscription"));
        assert_eq!(super::default_model(rows, false).as_deref(), Some("api"));
        assert_eq!(super::default_model(&rows[..1], true).as_deref(), Some("hidden"));
        assert_eq!(super::default_model(&rows[2..], false), None);
    }

    use super::*;

    #[test]
    fn native_cache_rows_hide_hidden_models_except_the_selected_one() {
        let cache = json!({
            "fetched_at": "2026-10-06T11:15:27Z", "client_version": "0.160.0", "etag": "x", "identity": "secret-free-hash",
            "models": [
                { "slug": "gpt-5.6-sol", "display_name": "GPT-5.6-Sol", "visibility": "list", "priority": 5,
                  "default_reasoning_level": "low", "supported_reasoning_levels": [{ "effort": "low" }, { "effort": "high" }] },
                { "slug": "gpt-reserve", "visibility": "hide", "priority": 4 },
                { "slug": "gpt-6.1-sol", "visibility": "list", "priority": 1 },
                { "display_name": "no slug" }
            ]
        });
        let bytes = serde_json::to_vec(&cache).unwrap();
        let models = parse_cache(&bytes, None).unwrap();
        let slugs: Vec<_> = models.rows.iter().map(|r| r["slug"].as_str().unwrap()).collect();
        assert_eq!(slugs, ["gpt-6.1-sol", "gpt-5.6-sol"]);
        assert_eq!(models.source, json!({ "kind": "nativeCache", "fetchedAt": "2026-10-06T11:15:27Z", "clientVersion": "0.160.0" }));
        assert!(!models.source.to_string().contains("identity"));
        let models = parse_cache(&bytes, Some("gpt-reserve")).unwrap();
        assert_eq!(models.rows.len(), 3);
        assert!(parse_cache(br#"{"models":[]}"#, None).is_none());
        assert!(parse_cache(b"not json", None).is_none());
    }

    #[test]
    fn native_cache_reports_models_missing_from_the_bundled_catalog() {
        let rows = vec![
            json!({ "slug": "gpt-6.1-sol" }),
            json!({ "slug": "gpt-5.6-sol" }),
            json!({ "slug": "server-only" }),
            json!({ "slug": "gpt-reserve", "visibility": "hide" }),
            json!({ "display_name": "no slug" }),
        ];
        let bundled = vec![json!({ "slug": "gpt-5.6-sol" }), json!({ "slug": "gpt-6.1-sol" }), json!({})];
        assert_eq!(not_in_bundled(&rows, &bundled), ["server-only"]);
        assert!(not_in_bundled(&rows[..2], &bundled).is_empty());
        assert_eq!(parse_cli_version("codex-cli 0.157.1-r46\n").as_deref(), Some("0.157.1-r46"));
        assert_eq!(parse_cli_version("\n  codex-cli 0.160.0-r47  \r\n").as_deref(), Some("0.160.0-r47"));
        assert_eq!(parse_cli_version(""), None);
    }

    #[test]
    fn claude_aliases_include_a_custom_selected_model() {
        let models = claude_models(Some("sonnet"));
        assert_eq!(models.rows.len(), CLAUDE_MODEL_ALIASES.len());
        assert_eq!(models.source["kind"], "claudeAliases");
        assert_eq!(models.rows[0]["supported_reasoning_levels"][4]["effort"], "max");
        let haiku = models.rows.iter().find(|r| r["slug"] == "haiku").unwrap();
        assert_eq!(haiku["supported_reasoning_levels"], json!([]));
        let models = claude_models(Some("claude-fable-5-1[1m]"));
        assert_eq!(models.rows.last().unwrap()["slug"], "claude-fable-5-1[1m]");
    }
}

fn antigravity_models() -> NativeModels {
    let status = crate::runtime::antigravity::cached_status();
    NativeModels { rows: status["models"].as_array().cloned().unwrap_or_default(), source: json!({"kind":"antigravity","observedAt":status["observedAt"]}) }
}
