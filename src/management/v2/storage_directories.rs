//! Owner-selected directory roots, pinned to this host, instance and filesystem object.
use std::{
    cell::RefCell,
    collections::BTreeMap,
    fmt, fs,
    io::{self, Read, Write},
    net::TcpStream,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use anyhow::Context as _;

use super::{archive_location, storage_cleanup_fs as files};
use crate::http::server::{write_json_response, SimpleHttpRequest};

pub(super) const PATH: &str = "/v2/storage/default-directories";
const TEMP_RECOVERY: &str = "/v2/storage/default-directories/temp-roots/";
const ROOT_RECOVERY: &str = "/v2/storage/default-directories/roots/";
const SETTINGS: &str = "storage-default-directories-v1.json";
const ROOT_MARKER: &str = ".cutex-storage-root-v1.json";
const WORKSPACES: &str = "runtime/storage/default-workspaces";
const CUSTOM_ROOTS: &str = "custom-roots";
const MAX_SETTINGS: u64 = 1024 * 1024;
const MAX_MARKER: u64 = 64 * 1024;
const MAX_ROOTS: usize = 256;

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Kind {
    RuntimeTempRoot,
    QuickChatRoot,
    TemporaryProjectRoot,
}

impl Kind {
    fn legacy(self) -> &'static str {
        match self {
            Self::RuntimeTempRoot => "runtime/stock-tmp",
            Self::QuickChatRoot => "chats",
            Self::TemporaryProjectRoot => "agents-scratch",
        }
    }
}

const KINDS: [Kind; 3] = [
    Kind::RuntimeTempRoot,
    Kind::QuickChatRoot,
    Kind::TemporaryProjectRoot,
];

#[derive(Debug)]
pub struct DirectoryError {
    pub code: &'static str,
    pub kind: Option<Kind>,
    pub root_id: Option<String>,
    path: Option<PathBuf>,
}

impl fmt::Display for DirectoryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self.code {
            "directory_invalid" => "Select an absolute local directory",
            "directory_not_private" => "The selected directory must be private to the host owner",
            "directory_in_use" => {
                "The selected directory overlaps another registered root or instance"
            }
            "directory_reserved" => "The selected directory overlaps reserved state in this Cutex home",
            "directory_changed" => "The registered directory identity changed",
            "directory_settings_conflict" => "Directory settings changed; refresh and retry",
            "directory_root_limit" => "The retained directory registration limit was reached",
            "directory_unavailable" => "The selected directory or drive is unavailable",
            "directory_forbidden" => "Directory settings require the owner desktop credential",
            "directory_scan_limit" => "Cutex could not verify exclusive ownership within the directory scan budget",
            "directory_session_busy" => "The session must be offline and unchanged before its temporary root can be reset",
            _ => "The directory settings could not be read or saved",
        })?;
        if let Some(path) = &self.path {
            write!(formatter, " ({})", strip(path).display())?;
        }
        Ok(())
    }
}
impl std::error::Error for DirectoryError {}

type Result<T> = std::result::Result<T, DirectoryError>;

fn err(code: &'static str, kind: Option<Kind>) -> DirectoryError {
    DirectoryError { code, kind, root_id: None, path: None }
}

impl DirectoryError {
    fn for_root(mut self, id: &str) -> Self {
        self.root_id = Some(id.to_owned());
        self
    }

    fn at(mut self, path: &Path) -> Self {
        self.path = Some(strip(path));
        self
    }

    pub fn details(&self) -> Value {
        json!({"reasonCode":self.code,"kind":self.kind,"rootId":self.root_id,
            "recoveryActions":self.actions(),"path":self.path})
    }

    fn actions(&self) -> Option<&'static [&'static str]> {
        self.root_id.as_ref()?;
        Some(match (self.code, self.kind) {
            ("directory_unavailable" | "directory_reserved", Some(Kind::RuntimeTempRoot)) => &["resetSessions"],
            ("directory_unavailable" | "directory_reserved", _) => &[],
            (_, Some(Kind::RuntimeTempRoot)) => &["rebind", "resetSessions"],
            _ => &["rebind"],
        })
    }
}

fn store_error(_: impl fmt::Display) -> DirectoryError {
    err("directory_settings_unavailable", None)
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
struct Root {
    path: PathBuf,
    identity: (u64, u64),
    kind: Kind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    instance: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    origin: Option<Registration>,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Marker {
    instance: String,
    id: String,
    kind: Kind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    origin: Option<Registration>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Registration {
    host: String,
    home: PathBuf,
}

impl Registration {
    fn current(home: &Path) -> Result<Self> {
        Ok(Self {
            host: crate::platform::host::current_host_name(),
            home: strip(&home.canonicalize().map_err(store_error)?),
        })
    }

    fn key(&self) -> String {
        crate::role_revision::sha256_bytes(
            format!("{}\0{}", self.host, self.home.display()).as_bytes(),
        ).as_str().to_owned()
    }
}

#[derive(Default, Deserialize, Serialize)]
struct Settings {
    revision: u64,
    selected: BTreeMap<Kind, String>,
    roots: BTreeMap<String, Root>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Patch {
    expected_revision: u64,
    changes: BTreeMap<Kind, Option<PathBuf>>,
}

fn read_json<T: serde::de::DeserializeOwned>(file: fs::File, limit: u64) -> anyhow::Result<T> {
    let mut bytes = Vec::new();
    file.take(limit + 1).read_to_end(&mut bytes)?;
    anyhow::ensure!(bytes.len() as u64 <= limit, "directory settings size limit");
    Ok(serde_json::from_slice(&bytes)?)
}

fn load(home: &Path) -> Result<Settings> {
    match files::open_archive_rollout_if_exists(home, Path::new(SETTINGS)).map_err(store_error)? {
        Some(file) => read_json(file, MAX_SETTINGS).map_err(store_error),
        None => Ok(Settings::default()),
    }
}

pub(super) fn strip(path: &Path) -> PathBuf {
    PathBuf::from(crate::agent_management::strip_verbatim_prefix(
        &path.to_string_lossy(),
    ))
}

fn within(path: &Path, root: &Path) -> bool {
    crate::management::v2::archived_workspace::path_within(&strip(path), &strip(root))
}

fn same(a: &Path, b: &Path) -> bool {
    within(a, b) && within(b, a)
}

fn in_fixture(home: &Path, target: &Path) -> bool {
    let Some(boundary) = crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME").map(PathBuf::from) else {
        return true;
    };
    let Ok(boundary) = boundary.canonicalize() else {
        return false;
    };
    !within(home, &boundary) || within(target, &boundary)
}

fn marker_at(path: &Path) -> anyhow::Result<Option<Marker>> {
    files::open_archive_rollout_if_exists(path, Path::new(ROOT_MARKER))?
        .map(|file| read_json(file, MAX_MARKER))
        .transpose()
}

fn path_entry_exists(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn test_boundary(path: &Path) -> bool {
    cfg!(debug_assertions) && crate::config::env::var_os("CUTEX_TEST_PRIVATE_HOME")
        .and_then(|boundary| PathBuf::from(boundary).canonicalize().ok())
        .is_some_and(|boundary| same(path, &boundary))
}

fn recognizable_home(path: &Path) -> anyhow::Result<bool> {
    for marker in ["cutex-sessions.sqlite3", "cutex-sessions.json", SETTINGS] {
        if path_entry_exists(&path.join(marker))? {
            return Ok(true);
        }
    }
    if !test_boundary(path) && path_entry_exists(&path.join(".cutex-test-private-home"))? {
        return Ok(true);
    }
    // A config.json is also common in user projects. Recognize Cutex fields
    // without exposing the configuration or following an unrelated symlink.
    let Some(file) = files::open_archive_rollout_if_exists(path, Path::new("config.json"))? else {
        return Ok(false);
    };
    let config: Value = match read_json(file, MAX_SETTINGS) {
        Ok(config) => config,
        Err(_) => return Ok(false),
    };
    Ok(["instance", "agent_bus_token", "management_api_token"].iter().any(|key| config.get(key).is_some()))
}

fn check_subtree(path: &Path, kind: Kind) -> Result<()> {
    let found = files::archive_tree_find(path, |child| {
        Ok(recognizable_home(child)?
            || (!same(child, path) && path_entry_exists(&child.join(ROOT_MARKER))?))
    }).map_err(|child| err("directory_scan_limit", Some(kind)).at(&child))?;
    if let Some(child) = found {
        return Err(err("directory_in_use", Some(kind)).at(&child));
    }
    Ok(())
}

fn check_own_home(home: &Path, path: &Path, kind: Kind) -> Result<()> {
    let reserved = |path: &Path| err("directory_reserved", Some(kind)).at(path);
    if crate::config::paths::home_dir().is_some_and(|profile| {
        same(&profile, path) || profile.canonicalize().is_ok_and(|actual| same(&actual, path))
    }) {
        return Err(reserved(path));
    }
    if within(home, path) {
        return Err(reserved(home));
    }
    if !within(path, home) {
        return Ok(());
    }
    for credential in super::host_files::cutex_credential_paths() {
        let credential = home.join(credential);
        if within(path, &credential) || within(&credential, path) {
            return Err(reserved(&credential));
        }
    }
    let dedicated = home.join(CUSTOM_ROOTS);
    if same(path, &home.join(kind.legacy()))
        || (within(path, &dedicated) && !same(path, &dedicated))
    {
        return Ok(());
    }
    let reserved_entry = path.components().nth(home.components().count())
        .map(|entry| home.join(entry.as_os_str()))
        .unwrap_or_else(|| path.to_owned());
    Err(reserved(&reserved_entry))
}

fn check_ancestry(home: &Path, input: &Path, kind: Kind) -> Result<()> {
    check_own_home(home, input, kind)?;
    let built_in = same(input, &home.join(kind.legacy()));
    let ancestors: Vec<_> = input.ancestors().collect();
    for path in ancestors.into_iter().rev() {
        match fs::symlink_metadata(path) {
            Ok(metadata) if !metadata.is_dir() || archive_location::linked(&metadata) => {
                return Err(err("directory_invalid", Some(kind)));
            }
            Err(error) if error.kind() != io::ErrorKind::NotFound || (path != input && !built_in) => {
                return Err(err("directory_unavailable", Some(kind)));
            }
            _ => {}
        }
        if path != input && path.file_name().is_some() {
            if !same(path, home)
                && recognizable_home(path).map_err(|_| err("directory_unavailable", Some(kind)).at(path))?
            {
                return Err(err("directory_in_use", Some(kind)).at(path));
            }
            // A second instance cannot claim a descendant of a registered root.
            match marker_at(path) {
                Ok(None) => {}
                Ok(Some(_)) => return Err(err("directory_in_use", Some(kind)).at(path)),
                Err(_) => return Err(err("directory_unavailable", Some(kind)).at(path)),
            }
        }
    }
    Ok(())
}

#[derive(Default)]
struct NewMarkers {
    markers: Vec<(PathBuf, files::Entry)>,
    directories: Vec<(PathBuf, (u64, u64))>,
}

impl NewMarkers {
    fn keep(&mut self) {
        self.markers.clear();
        self.directories.clear();
    }
}

impl Drop for NewMarkers {
    fn drop(&mut self) {
        for (path, entry) in self.markers.drain(..) {
            let _ = files::unlink_archive_file(&path, Path::new(ROOT_MARKER), &entry);
        }
        for (path, identity) in self.directories.drain(..).rev() {
            if let (Some(parent), Some(name)) = (path.parent(), path.file_name()) {
                let _ = files::remove_empty_directory(parent, Path::new(name), identity);
            }
        }
    }
}

fn prepare_root(
    home: &Path,
    settings: &Settings,
    kind: Kind,
    input: &Path,
    new_markers: &mut NewMarkers,
) -> Result<Option<(String, Root)>> {
    let failure = |code| err(code, Some(kind));
    if !input.is_absolute()
        || input.file_name().is_none()
        || input
            .components()
            .any(|part| matches!(part, std::path::Component::ParentDir))
        || input.as_os_str().len() > 8192
        || crate::config::project_workspace_root::require_local(input).is_err()
    {
        return Err(failure("directory_invalid"));
    }
    let owned_home = home.canonicalize().map_err(store_error)?;
    check_ancestry(&owned_home, input, kind)?;
    if crate::artifacts::paths::validate_resolved_local_path(input).is_err() {
        return Err(failure("directory_invalid"));
    }
    if same(input, &owned_home.join(kind.legacy())) {
        return Ok(None);
    }
    let parent = input.parent().ok_or_else(|| failure("directory_invalid"))?;
    let path = parent
        .canonicalize()
        .map_err(|_| failure("directory_unavailable"))?
        .join(input.file_name().expect("checked leaf"));
    check_own_home(&owned_home, &path, kind)?;
    if !in_fixture(&owned_home, &path) {
        return Err(failure("directory_invalid"));
    }
    if same(&path, &owned_home.join(kind.legacy())) {
        return Ok(None);
    }
    let previous = settings
        .roots
        .iter()
        .find(|(_, root)| same(&root.path, &path));
    if let Some(root) = settings.roots.values().find(|root| {
        !same(&root.path, &path) && (within(&path, &root.path) || within(&root.path, &path))
    }) {
        return Err(failure("directory_in_use").at(&root.path));
    }
    if previous.is_none() && settings.roots.len() >= MAX_ROOTS {
        return Err(failure("directory_root_limit"));
    }
    let created = !path
        .try_exists()
        .map_err(|_| failure("directory_unavailable"))?;
    if created {
        if let Some((id, _)) = previous {
            return Err(failure("directory_unavailable").for_root(id).at(&path));
        }
        files::create_archive_directory(&path).map_err(|_| failure("directory_unavailable"))?;
    }
    let pin = files::pin_archive_directory(&path).map_err(|_| failure("directory_not_private"))?;
    if created {
        new_markers.directories.push((path.clone(), pin.identity));
    }
    let path = path
        .canonicalize()
        .map_err(|_| failure("directory_unavailable"))?;
    let origin = Registration::current(home)?;
    let instance = origin.key();
    let root = Root {
        path,
        identity: pin.identity,
        kind,
        instance: Some(instance.clone()),
        origin: Some(origin.clone()),
    };
    if let Some((previous_id, previous)) = previous {
        if previous.kind != kind {
            return Err(failure("directory_in_use").at(&previous.path));
        }
        if previous.path != root.path || previous.identity != root.identity {
            return Err(failure("directory_changed").for_root(previous_id).at(&previous.path));
        }
        open_root(home, previous_id, previous).map_err(|error| error.for_root(previous_id))?;
        return Ok(Some((previous_id.clone(), previous.clone())));
    }
    check_subtree(&root.path, kind)?;
    let id = hash_root(&instance, &root);
    let expected = Marker { instance, id: id.clone(), kind, origin: Some(origin) };
    match marker_at(&root.path).map_err(|_| failure("directory_in_use").at(&root.path))? {
        Some(marker) if marker == expected => {}
        Some(_) => return Err(failure("directory_in_use").at(&root.path)),
        None => {
            let marker_path = Path::new(ROOT_MARKER);
            let contents = serde_json::to_vec(&expected).map_err(store_error)?;
            let mut marker = files::create_archive_file(&root.path, marker_path)
                .map_err(|_| failure("directory_in_use"))?;
            let write = marker.write_all(&contents).and_then(|_| marker.sync_all());
            drop(marker);
            let entry = files::archive_entry(&root.path, marker_path)
                .ok()
                .flatten()
                .ok_or_else(|| failure("directory_unavailable"))?;
            new_markers.markers.push((root.path.clone(), entry));
            write.map_err(|_| failure("directory_unavailable"))?;
        }
    }
    // Verify again after publishing the exclusive marker, so concurrent
    // ancestor and descendant registrations cannot both succeed.
    check_ancestry(&owned_home, &root.path, kind)?;
    check_subtree(&root.path, kind)?;
    Ok(Some((id, root)))
}

fn hash_root(instance: &str, root: &Root) -> String {
    crate::role_revision::sha256_bytes(
        format!(
            "{instance}\0{:?}\0{:?}\0{}",
            root.kind,
            root.identity,
            root.path.display()
        )
        .as_bytes(),
    )
    .as_str()
    .to_owned()
}

pub(super) struct OpenRoot {
    pub(super) path: PathBuf,
    pub(super) identity: (u64,u64),
    _pin: files::ArchiveDirectoryPin,
}

fn open_root(home: &Path, id: &str, root: &Root) -> Result<OpenRoot> {
    let kind = Some(root.kind);
    let origin = Registration::current(home)?;
    if !in_fixture(&origin.home, &root.path) {
        return Err(err("directory_invalid", kind));
    }
    check_own_home(&origin.home, &root.path, root.kind)?;
    if crate::config::project_workspace_root::require_local(&root.path).is_err() {
        return Err(err("directory_unavailable", kind));
    }
    match fs::symlink_metadata(&root.path) {
        Ok(meta) if meta.is_dir() && !archive_location::linked(&meta) => {}
        Ok(_) => return Err(err("directory_changed", kind)),
        Err(_) => return Err(err("directory_unavailable", kind)),
    }
    let pin =
        files::pin_archive_directory(&root.path).map_err(|_| err("directory_not_private", kind))?;
    if pin.identity != root.identity {
        return Err(err("directory_changed", kind));
    }
    let key = origin.key();
    if !marker_at(&root.path).ok().flatten().is_some_and(|marker| {
        marker.instance == key && marker.id == id && marker.kind == root.kind
            && marker.origin.as_ref().is_none_or(|saved| saved == &origin)
    }) {
        return Err(err("directory_changed", kind));
    }
    Ok(OpenRoot {
        path: root.path.clone(),
        identity: pin.identity,
        _pin: pin,
    })
}

fn set_at(home: &Path, patch: Patch) -> Result<Settings> {
    let _lock = super::archive_records::lock_wait(&home.join("storage-default-directories.lock"))
        .map_err(store_error)?;
    let mut settings = load(home)?;
    if patch.expected_revision != settings.revision {
        return Err(err("directory_settings_conflict", None));
    }
    let before = settings.selected.clone();
    let mut new_markers = NewMarkers::default();
    for (kind, input) in patch.changes {
        if let Some(input) = input {
            if let Some((id, root)) = prepare_root(home, &settings, kind, &input, &mut new_markers)? {
                settings.roots.insert(id.clone(), root);
                settings.selected.insert(kind, id);
            } else {
                settings.selected.remove(&kind);
            }
        } else {
            settings.selected.remove(&kind);
        }
    }
    if settings.selected != before {
        settings.revision = settings
            .revision
            .checked_add(1)
            .ok_or_else(|| err("directory_settings_unavailable", None))?;
        if let Err(error) = crate::config::atomic::write_private_bytes_atomic(
            &home.join(SETTINGS),
            &serde_json::to_vec_pretty(&settings).map_err(store_error)?,
        ) {
            // The atomic writer can report a flush error after replacement.
            // Keep markers if the new settings might already reference them.
            if load(home).is_ok_and(|saved| saved.revision < settings.revision) {
                return Err(store_error(error));
            }
            new_markers.keep();
            return Err(store_error(error));
        }
    }
    new_markers.keep();
    Ok(settings)
}

#[cfg(test)]
pub(super) fn set_for_workspace_test(home: &Path, scratch: PathBuf, temp: PathBuf) -> anyhow::Result<()> {
    set_at(home, Patch { expected_revision: 0, changes: BTreeMap::from([
        (Kind::TemporaryProjectRoot, Some(scratch)),
        (Kind::RuntimeTempRoot, Some(temp)),
    ]) })?;
    Ok(())
}

fn view(home: &Path, settings: &Settings) -> Value {
    let mut directories = BTreeMap::new();
    for kind in KINDS {
        let selected = settings.selected.get(&kind);
        let configured = selected.and_then(|id| settings.roots.get(id));
        let error = selected.and_then(|id| {
            configured.map_or_else(
                || Some(err("directory_changed", Some(kind))),
                |root| open_root(home, id, root).err(),
            ).map(|error| error.for_root(id))
        });
        let configured_path = configured.map(|root| strip(&root.path));
        let effective = if error.is_none() {
            Some(
                configured_path
                    .clone()
                    .unwrap_or_else(|| home.join(kind.legacy())),
            )
        } else {
            None
        };
        directories.insert(
            kind,
            json!({
                "configuredPath": configured_path,
                "effectivePath": effective,
                "rootId": selected,
                "status": if error.is_none() { "available" } else { "unavailable" },
                "reasonCode": error.as_ref().map(|error| error.code),
                "recoveryActions": error.as_ref().and_then(DirectoryError::actions),
            }),
        );
    }
    json!({"revision":settings.revision,"directories":directories})
}

pub(super) fn handles(path: &str) -> bool {
    path == PATH || path.starts_with(TEMP_RECOVERY) || path.starts_with(ROOT_RECOVERY)
}

pub(super) fn handle(stream: &mut TcpStream, request: &SimpleHttpRequest) -> anyhow::Result<()> {
    let result = if !super::storage_cleanup_access::cleanup_allowed() {
        Err(err("directory_forbidden", None))
    } else {
        let home = crate::config::paths::config_dir().map_err(store_error)?;
        let path = request.path.split('?').next().unwrap_or(&request.path);
        if let Some(rest) = path.strip_prefix(TEMP_RECOVERY) {
            return recovery::handle(stream, request, &home, rest, true);
        }
        if let Some(rest) = path.strip_prefix(ROOT_RECOVERY) {
            return recovery::handle(stream, request, &home, rest, false);
        }
        match request.method.as_str() {
            "GET" => load(&home).map(|settings| view(&home, &settings)),
            "PATCH" => serde_json::from_slice(&request.body)
                .map_err(|_| err("directory_invalid", None))
                .and_then(|patch| set_at(&home, patch))
                .map(|settings| view(&home, &settings)),
            _ => {
                return super::server::write_v2_error(
                    stream,
                    405,
                    "Method Not Allowed",
                    "method_not_allowed",
                    "Use GET or PATCH",
                    false,
                    json!({}),
                )
            }
        }
    };
    match result {
        Ok(value) => write_json_response(stream, 200, "OK", &value),
        Err(error) => {
            let status = super::server::cutex_operation_error_status(error.code, false);
            super::server::write_v2_error(
                stream,
                status,
                super::server::http_reason_for(status),
                error.code,
                &error.to_string(),
                status == 503,
                error.details(),
            )
        }
    }
}

thread_local! {
    static TEMP_ROOT: RefCell<Option<String>> = const { RefCell::new(None) };
}

pub fn creation_temp_root() -> Option<String> {
    TEMP_ROOT.with(|root| root.borrow().clone())
}

pub fn with_temp_root<T>(id: Option<String>, run: impl FnOnce() -> T) -> T {
    struct Restore(Option<String>);
    impl Drop for Restore {
        fn drop(&mut self) {
            TEMP_ROOT.with(|root| root.replace(self.0.take()));
        }
    }
    let _restore = Restore(TEMP_ROOT.with(|root| root.replace(id)));
    run()
}

pub fn selected_temp_root() -> anyhow::Result<Option<String>> {
    let home = crate::config::paths::config_dir()?;
    let settings = load(&home)?;
    let Some(id) = settings.selected.get(&Kind::RuntimeTempRoot) else {
        return Ok(None);
    };
    open_temp_at(&home, id)?;
    Ok(Some(id.clone()))
}

/// Read only the setting during adoption. Bootstrap and runtime launch
/// validate the physical root before using it.
pub fn temp_root_for_adoption() -> anyhow::Result<Option<String>> {
    let home = crate::config::paths::config_dir()?;
    Ok(load(&home)?.selected.remove(&Kind::RuntimeTempRoot))
}

pub(super) fn open_temp_at(home: &Path, id: &str) -> Result<OpenRoot> {
    let open = || {
        let settings = load(home)?;
        let root = settings
            .roots
            .get(id)
            .filter(|root| root.kind == Kind::RuntimeTempRoot)
            .ok_or_else(|| err("directory_changed", Some(Kind::RuntimeTempRoot)))?;
        open_root(home, id, root)
    };
    open().map_err(|error: DirectoryError| error.for_root(id))
}

pub fn temp_path(id: &str) -> anyhow::Result<PathBuf> {
    Ok(strip(
        &open_temp_at(&crate::config::paths::config_dir()?, id)?.path,
    ))
}

#[cfg(test)]
pub(super) fn create_shell(
    home: &Path,
    id: &str,
    occurrence: &str,
) -> anyhow::Result<(PathBuf, (u64, u64))> {
    let root = open_temp_at(home, id)?;
    let relative = Path::new("occurrences").join(occurrence).join("shell");
    let identity = files::new_stock_directory(&root.path, &relative)?;
    Ok((strip(&root.path.join(relative)), identity))
}

pub(super) fn migrated_shell_identity(home: &Path, id: &str, occurrence: &str) -> anyhow::Result<(u64,u64)> {
    let root = open_temp_at(home,id)?;
    files::stock_directory_identity(&root.path,&Path::new("occurrences").join(occurrence).join("shell"))
}

pub fn inherited_managed_temp(path: &Path) -> bool {
    if !path.is_absolute() || crate::config::project_workspace_root::require_local(path).is_err() {
        return false;
    }
    path.ancestors().any(|parent| {
        parent.file_name().is_some() && fs::symlink_metadata(parent.join(ROOT_MARKER)).is_ok()
            && marker_at(parent)
                .ok()
                .flatten()
                .is_some_and(|marker| marker.kind == Kind::RuntimeTempRoot)
    })
}

#[path = "storage_temp_recovery.rs"]
mod recovery;

#[cfg(test)]
pub(super) fn configure_temp_for_test(home: &Path, path: &Path) -> String {
    set_at(home, Patch {
        expected_revision: 0,
        changes: BTreeMap::from([(Kind::RuntimeTempRoot, Some(path.to_owned()))]),
    }).unwrap().selected[&Kind::RuntimeTempRoot].clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
            let root = std::env::temp_dir().join(format!("dirs-{}", uuid::Uuid::new_v4().simple()));
            fs::create_dir(&root).unwrap();
            Self(root.canonicalize().unwrap())
        }

        fn home(&self, name: &str) -> PathBuf {
            let home = self.0.join(name);
            files::create_archive_directory(&home).unwrap();
            home
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn patch(revision: u64, kind: Kind, path: Option<PathBuf>) -> Patch {
        Patch {
            expected_revision: revision,
            changes: BTreeMap::from([(kind, path)]),
        }
    }

    #[test]
    fn storage_directories_pin_temp_and_workspace_across_changes_and_persisted_records() {
        let fixture = Fixture::new();
        let home = fixture.home("home");
        let temp = fixture.0.join("temp");
        let chat = fixture.0.join("chat");
        let next_temp = fixture.0.join("new-temp");
        let next_chat = fixture.0.join("new-chat");
        let set = |revision, temp, chat| {
            set_at(
                &home,
                Patch {
                    expected_revision: revision,
                    changes: BTreeMap::from([
                        (Kind::RuntimeTempRoot, Some(temp)),
                        (Kind::QuickChatRoot, Some(chat)),
                    ]),
                },
            )
            .unwrap()
        };
        let first = set(0, temp.clone(), chat);
        let temp_id = first.selected[&Kind::RuntimeTempRoot].clone();
        let old = allocate_workspace(&home, Kind::QuickChatRoot, "20261210-01234567")
            .unwrap()
            .unwrap();
        let changed = set(1, next_temp, next_chat.clone());
        assert_ne!(changed.selected[&Kind::RuntimeTempRoot], temp_id);
        assert!(is_registered_workspace(&home, &old));
        assert!(!is_registered_workspace(&home, &old.join("sub")));
        let new = allocate_workspace(&home, Kind::QuickChatRoot, "20261210-abcdefab")
            .unwrap()
            .unwrap();
        assert!(same(new.parent().unwrap(), &next_chat));
        assert!(is_registered_workspace(&home, &new));
        let unregistered = next_chat.join("20261210-deadbeef");
        files::create_archive_directory(&unregistered).unwrap();
        assert!(!is_registered_workspace(&home, &unregistered));
        let session = with_temp_root(Some(temp_id.clone()), || {
            crate::session::model::CutexSessionRecord::new(
                "cutex.fixture".into(),
                None,
                "host".into(),
                old.to_string_lossy().into_owned(),
                None,
            )
            .unwrap()
        });
        let roundtrip: crate::session::model::CutexSessionRecord =
            serde_json::from_value(serde_json::to_value(session).unwrap()).unwrap();
        assert_eq!(
            roundtrip.runtime_temp_root_id.as_deref(),
            Some(temp_id.as_str())
        );
        let (shell, _) = create_shell(&home, &temp_id, "012345abcdef").unwrap();
        assert!(within(&shell, &temp));
        assert!(inherited_managed_temp(&shell));
        assert!(creation_temp_root().is_none());
    }

    #[test]
    fn storage_directories_refuse_foreign_roots_replacement_and_revision_conflict() {
        let fixture = Fixture::new();
        let home = fixture.home("home");
        let another = fixture.home("another-instance");
        let path = fixture.0.join("project");
        let kind = Kind::TemporaryProjectRoot;
        let state = set_at(&home, patch(0, kind, Some(path.clone()))).unwrap();
        let aborted_root = fixture.0.join("aborted-root");
        assert!(set_at(
            &another,
            Patch {
                expected_revision: 0,
                changes: BTreeMap::from([
                    (Kind::RuntimeTempRoot, Some(aborted_root.clone())),
                    (kind, Some(path.clone())),
                ]),
            }
        )
        .is_err());
        assert_eq!(load(&another).unwrap().revision, 0);
        assert!(!aborted_root.exists());
        assert_eq!(
            set_at(&another, patch(0, kind, Some(path.clone())))
                .err()
                .unwrap()
                .code,
            "directory_in_use"
        );
        assert_eq!(
            set_at(&another, patch(0, kind, Some(path.join("nested"))))
                .err()
                .unwrap()
                .code,
            "directory_in_use"
        );
        assert_eq!(
            set_at(&home, patch(0, kind, None)).err().unwrap().code,
            "directory_settings_conflict"
        );
        fs::rename(&path, fixture.0.join("disconnected")).unwrap();
        assert_eq!(
            view(&home, &state)["directories"]["temporaryProjectRoot"]["reasonCode"],
            "directory_unavailable"
        );
        assert!(allocate_workspace(&home, kind, "20261210-abcd1234").is_err());
        files::create_archive_directory(&path).unwrap();
        assert_eq!(
            view(&home, &state)["directories"]["temporaryProjectRoot"]["reasonCode"],
            "directory_changed"
        );
        assert!(set_at(&home, patch(1, kind, None))
            .unwrap()
            .selected
            .is_empty());
    }

    #[test]
    fn storage_directories_refuse_existing_non_private_directories() {
        let fixture = Fixture::new();
        let home = fixture.home("home");
        let path = fixture.0.join("broad");
        fs::create_dir(&path).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        }
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            // Intentionally give an ordinary directory a second read trustee.
            let status = std::process::Command::new("icacls.exe")
                .arg(&path)
                .creation_flags(0x08000000)
                .args(["/grant", "*S-1-1-0:(OI)(CI)RX"])
                .output()
                .unwrap()
                .status;
            assert!(status.success());
        }
        assert_eq!(
            set_at(&home, patch(0, Kind::QuickChatRoot, Some(path)))
                .err()
                .unwrap()
                .code,
            "directory_not_private",
        );
    }

    #[test]
    fn storage_directories_refuse_other_homes_and_ancestor_roots() {
        let fixture = Fixture::new();
        let home = fixture.home("home");
        let outer = fixture.home("outer");
        let another = outer.join("instance");
        files::create_archive_directory(&another).unwrap();
        fs::write(another.join("cutex-sessions.json"), b"{}").unwrap();
        for path in [outer.clone(), another.clone(), another.join("child")] {
            let error = set_at(&home, patch(0, Kind::QuickChatRoot, Some(path))).err().unwrap();
            assert_eq!(error.code, "directory_in_use");
            assert_eq!(error.details()["path"], json!(strip(&another)));
        }
        let foreign = fixture.home("other");
        let reserved = fixture.home("reserved");
        configure_temp_for_test(&foreign, &reserved.join("registered"));
        assert_eq!(
            set_at(&home, patch(0, Kind::QuickChatRoot, Some(reserved))).err().unwrap().code,
            "directory_in_use"
        );
    }

    #[test]
    fn storage_directories_scan_limit_reports_the_subtree_path() {
        let fixture = Fixture::new();
        let root = fixture.home("scan");
        let too_deep = (0..65).fold(root.clone(), |current, _| current.join("x"));
        fs::create_dir_all(&too_deep).unwrap();
        let error = check_subtree(&root, Kind::QuickChatRoot).unwrap_err();
        assert_eq!(error.code, "directory_scan_limit");
        assert_eq!(error.details()["path"], json!(strip(&too_deep)));
    }

    #[test]
    fn storage_directories_allow_only_the_dedicated_prefix_and_built_in_paths() {
        let fixture = Fixture::new();
        let home = fixture.home("home");
        fs::write(home.join("cutex-sessions.json"), b"{}").unwrap();
        fs::write(home.join("config.json"), b"{\"agent_bus_token\":null}").unwrap();
        let kind = Kind::QuickChatRoot;
        let prefix = home.join(CUSTOM_ROOTS);
        files::create_archive_directory(&prefix).unwrap();
        let dedicated = prefix.join("my-quick-chats");
        set_at(&home, patch(0, kind, Some(dedicated))).unwrap();
        for (path, blocked) in [
            (home.clone(), home.clone()),
            (prefix.clone(), prefix.clone()),
            (home.join("unknown/child"), home.join("unknown")),
            (home.join("runtime/new"), home.join("runtime")),
            (home.join("codex-home/sessions"), home.join("codex-home")),
            (home.join("cutex-sessions.json/child"), home.join("cutex-sessions.json")),
            (home.join("config.json"), home.join("config.json")),
            (home.join("profiles"), home.join("profiles")),
        ] {
            let error = set_at(&home, patch(1, kind, Some(path))).err().unwrap();
            assert_eq!(error.code, "directory_reserved");
            assert_eq!(error.details()["path"], json!(strip(&blocked)));
        }
        let foreign = prefix.join("nested-instance");
        files::create_archive_directory(&foreign).unwrap();
        fs::write(foreign.join("cutex-sessions.json"), b"{}").unwrap();
        let error = set_at(&home, patch(1, kind, Some(foreign.join("custom")))).err().unwrap();
        assert_eq!(error.code, "directory_in_use");
        assert_eq!(error.details()["path"], json!(strip(&foreign)));

        let status = view(&home, &load(&home).unwrap());
        assert_eq!(status["directories"]["quickChatRoot"]["status"], "available");
        let built_in = set_at(&home, patch(1, kind, Some(home.join(kind.legacy())))).unwrap();
        assert!(!built_in.selected.contains_key(&kind));
        let temp = Kind::RuntimeTempRoot;
        assert!(!home.join("runtime").exists());
        let built_in_temp = set_at(&home, patch(2, temp, Some(home.join(temp.legacy())))).unwrap();
        assert!(!built_in_temp.selected.contains_key(&temp));
        assert!(!home.join("runtime").exists());
    }

    #[test]
    fn storage_directories_protect_credentials_and_the_user_profile() {
        let fixture = Fixture::new();
        let home = fixture.home("home");
        let kind = Kind::QuickChatRoot;
        for name in ["claude-home", "profile-keys", "deleted-profiles", "claude-account-keys", "kimi-accounts"] {
            let directory = home.join(name);
            files::create_archive_directory(&directory).unwrap();
            let error = set_at(&home, patch(0, kind, Some(directory.clone()))).err().unwrap();
            assert_eq!(error.code, "directory_reserved", "{name}");
            assert_eq!(error.details()["path"], json!(strip(&directory)));
            assert!(!directory.join(ROOT_MARKER).exists());
        }
        let profile = crate::config::paths::home_dir().unwrap();
        let error = check_own_home(&home, &profile, kind).unwrap_err();
        assert_eq!(error.code, "directory_reserved");
        assert_eq!(error.details()["path"], json!(strip(&profile)));
    }
}

#[derive(Deserialize, Serialize)]
struct Workspace {
    root: String,
    identity: (u64, u64),
}

/// Allocation evidence copied into a migration plan, independent of later
/// changes to the three defaults.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct WorkspaceRoot {
    pub kind: Kind,
    pub path: PathBuf,
    pub id: Option<String>,
}

pub(super) fn workspace_source(home: &Path, path: &Path) -> anyhow::Result<WorkspaceRoot> {
    let name = path.file_name().and_then(|name| name.to_str()).context("workspace has no name")?;
    anyhow::ensure!(crate::asks::caps::is_allocated_scratch_name(name), "workspace name was not allocated");
    let parent = path.parent().context("workspace has no parent")?;
    for kind in [Kind::QuickChatRoot, Kind::TemporaryProjectRoot] {
        if same(parent, &home.join(kind.legacy())) {
            return Ok(WorkspaceRoot { kind, path: home.join(kind.legacy()), id: None });
        }
    }
    anyhow::ensure!(is_registered_workspace(home, path), "workspace was not allocated by this instance");
    let workspace: Workspace = super::archive_records::read(&workspace_record(home, path))?
        .context("workspace receipt missing")?;
    let settings = load(home)?;
    let root = settings.roots.get(&workspace.root).context("workspace root registration missing")?;
    Ok(WorkspaceRoot { kind: root.kind, path: strip(&root.path), id: Some(workspace.root) })
}

pub(super) fn migration_targets(home: &Path, source: &WorkspaceRoot) -> anyhow::Result<(WorkspaceRoot, WorkspaceRoot)> {
    let settings = load(home)?;
    let target = |kind: Kind| -> anyhow::Result<WorkspaceRoot> {
        if let Some(id) = settings.selected.get(&kind) {
            let root = settings.roots.get(id).context("directory registration missing")?;
            let root = open_root(home, id, root)?;
            return Ok(WorkspaceRoot { kind, path: strip(&root.path), id: Some(id.clone()) });
        }
        Ok(WorkspaceRoot { kind, path: home.join(kind.legacy()), id: None })
    };
    Ok((target(source.kind)?, target(Kind::RuntimeTempRoot)?))
}

pub(super) fn target_still_available(home: &Path, target: &WorkspaceRoot) -> anyhow::Result<()> {
    if let Some(id) = &target.id {
        let settings = load(home)?;
        let root = settings.roots.get(id).context("directory registration missing")?;
        anyhow::ensure!(root.kind == target.kind && same(&root.path, &target.path), "directory target changed");
        open_root(home, id, root)?;
    } else {
        anyhow::ensure!(same(&home.join(target.kind.legacy()), &target.path), "built-in directory target changed");
    }
    Ok(())
}

pub(super) fn create_migration_target(home: &Path, target: &WorkspaceRoot, name: &str) -> anyhow::Result<(PathBuf, (u64, u64))> {
    target_still_available(home, target)?;
    let path = target.path.join(name);
    let identity = if target.id.is_some() {
        files::new_stock_directory(&target.path, Path::new(name))?
    } else {
        files::new_stock_directory(home, &Path::new(target.kind.legacy()).join(name))?
    };
    Ok((strip(&path), identity))
}

pub(super) fn publish_migration_target(home: &Path, target: &WorkspaceRoot, path: &Path, identity: (u64, u64)) -> anyhow::Result<()> {
    target_still_available(home, target)?;
    anyhow::ensure!(
        path.parent().is_some_and(|parent| same(parent, &target.path))
            && files::pin_archive_directory(path)?.identity == identity,
        "migration destination changed"
    );
    if let Some(id) = &target.id {
        super::archive_records::write(&workspace_record(home, path), &Workspace { root: id.clone(), identity })?;
    }
    Ok(())
}

fn workspace_record(home: &Path, path: &Path) -> PathBuf {
    let normalized: PathBuf = strip(path).components().collect();
    let name = crate::role_revision::sha256_bytes(normalized.to_string_lossy().as_bytes());
    home.join(WORKSPACES)
        .join(format!("{}.json", name.as_str()))
}

pub(super) fn allocate_workspace(
    home: &Path,
    kind: Kind,
    name: &str,
) -> anyhow::Result<Option<PathBuf>> {
    let settings = load(home)?;
    let Some(id) = settings.selected.get(&kind) else {
        return Ok(None);
    };
    let selected = settings
        .roots
        .get(id)
        .filter(|root| root.kind == kind)
        .ok_or_else(|| err("directory_changed", Some(kind)).for_root(id))?;
    let root = open_root(home, id, selected).map_err(|error| error.for_root(id))?;
    let path = root.path.join(name);
    let identity = files::new_stock_directory(&root.path, Path::new(name))
        .map_err(|_| err("directory_unavailable", Some(kind)))?;
    super::archive_records::write(
        &workspace_record(home, &path),
        &Workspace {
            root: id.clone(),
            identity,
        },
    )
    .map_err(store_error)?;
    Ok(Some(strip(&path)))
}

pub(crate) fn is_registered_workspace(home: &Path, path: &Path) -> bool {
    (|| -> anyhow::Result<bool> {
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            return Ok(false);
        };
        if !crate::asks::caps::is_allocated_scratch_name(name) {
            return Ok(false);
        }
        let Some(workspace): Option<Workspace> =
            super::archive_records::read(&workspace_record(home, path))?
        else {
            return Ok(false);
        };
        let settings = load(home)?;
        let Some(root) = settings
            .roots
            .get(&workspace.root)
            .filter(|root| matches!(root.kind, Kind::QuickChatRoot | Kind::TemporaryProjectRoot))
        else {
            return Ok(false);
        };
        let root = open_root(home, &workspace.root, root)?;
        Ok(path.parent().is_some_and(|parent| same(parent, &root.path))
            && files::stock_directory_identity(&root.path, Path::new(name))? == workspace.identity)
    })()
    .unwrap_or(false)
}
