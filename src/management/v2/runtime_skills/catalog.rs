use crate::platform::lock_accounting::checked_operation;
use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};

use serde_json::{json, Value};

use super::{blocked, digest, display, io, package, ApiError, Result, Runtime, Selection};

const MAX_READ: usize = 1024;
const MAX_SKILLS: usize = 256;

pub(super) struct HostRoots {
    pub codex: Option<PathBuf>,
    pub agents: Option<PathBuf>,
    pub claude: Option<PathBuf>,
    pub claude_native: Option<PathBuf>,
}

impl HostRoots {
    pub fn live() -> Self {
        let home = crate::config::paths::home_dir();
        Self {
            codex: super::super::codex_config::resolve_runtime()
                .ok()
                .map(|(_, _, home)| home.join("skills")),
            agents: home.as_ref().map(|home| home.join(".agents/skills")),
            claude: crate::config::paths::config_dir()
                .ok()
                .map(|home| home.join("claude-skills")),
            claude_native: home.map(|home| home.join(".claude/skills")),
        }
    }

    fn personal(&self, runtime: Runtime) -> Vec<(&'static str, &Path)> {
        match runtime {
            Runtime::Codex => [
                ("codexHome", self.codex.as_deref()),
                ("agentsHome", self.agents.as_deref()),
            ],
            Runtime::Claude => [
                ("cutexClaudeSkills", self.claude.as_deref()),
                ("claudeCodePersonal", self.claude_native.as_deref()),
            ],
            _ => return Vec::new(),
        }
        .into_iter()
        .filter_map(|(source, root)| root.map(|root| (source, root)))
        .collect()
    }

    pub fn destination(&self, runtime: Runtime) -> Result<PathBuf> {
        let path = match runtime {
            Runtime::Codex => self.codex.as_deref(),
            Runtime::Claude => self.claude.as_deref(),
            _ => None,
        }
        .ok_or_else(|| blocked("destination personal skill root is unavailable"))?;
        crate::artifacts::paths::validate_resolved_local_path(path).map_err(io)?;
        match std::fs::symlink_metadata(path) {
            Ok(_) => {
                package::plain_dir(path)?;
                path.canonicalize().map_err(io)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let parent = path.parent().ok_or_else(|| blocked("invalid skill root"))?;
                let name = path
                    .file_name()
                    .ok_or_else(|| blocked("invalid skill root"))?;
                Ok(parent.canonicalize().map_err(io)?.join(name))
            }
            Err(error) => Err(io(error)),
        }
    }

    pub fn alternate_collision(&self, runtime: Runtime, name: &str) -> Result<bool> {
        let selected = self.destination(runtime)?;
        for (_, root) in self.personal(runtime) {
            if root == selected || root.canonicalize().ok().as_deref() == Some(&selected) {
                continue;
            }
            if root_collision(root, name)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn find(&self, selection: &Selection) -> Result<PathBuf> {
        if selection.skill_id.len() != 64
            || !selection.skill_id.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(super::bad("invalid skill id"));
        }
        let runtime = selection.source_runtime;
        for (_, root) in self.personal(runtime) {
            let Ok(canonical_root) = root.canonicalize() else {
                continue;
            };
            for path in entries(root).0 {
                package::plain_dir(&path)?;
                let path = path.canonicalize().map_err(io)?;
                if path.parent() == Some(canonical_root.as_path())
                    && skill_id(runtime, &path) == selection.skill_id
                {
                    return Ok(path);
                }
            }
        }
        Err(ApiError(
            404,
            "skill_not_found",
            "personal skill was not found on this runtime and host".into(),
        ))
    }
}

fn root_collision(root: &Path, name: &str) -> Result<bool> {
    let entries = match checked_operation!(DirectoryScan, std::fs::read_dir(root)) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(io(error)),
    };
    for (i, entry) in entries.enumerate() {
        if i >= MAX_READ {
            return Err(blocked(
                "target skill catalog is too large to check for collisions",
            ));
        }
        if entry.map_err(io)?.file_name().eq_ignore_ascii_case(name) {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn target_collision(root: &Path, name: &str, exact: &Path) -> Result<bool> {
    if std::fs::symlink_metadata(exact).is_ok() {
        return Ok(false);
    }
    root_collision(root, name)
}

fn skill_id(runtime: Runtime, dir: &Path) -> String {
    digest(format!("{}\0{}", runtime.name(), display(dir)).as_bytes())
}

fn entries(root: &Path) -> (Vec<PathBuf>, bool) {
    if crate::artifacts::paths::validate_resolved_local_path(root).is_err()
        || package::plain_dir(root).is_err()
    {
        return (Vec::new(), false);
    }
    let Ok(entries) = checked_operation!(DirectoryScan, std::fs::read_dir(root)) else {
        return (Vec::new(), true);
    };
    let mut dirs = Vec::new();
    let mut truncated = false;
    for (i, entry) in entries.enumerate() {
        if i >= MAX_READ {
            truncated = true;
            break;
        }
        let Ok(entry) = entry else {
            truncated = true;
            continue;
        };
        if entry.file_name().to_string_lossy().starts_with('.') {
            continue;
        }
        let dir = entry.path();
        if package::plain_dir(&dir).is_ok()
            && std::fs::symlink_metadata(dir.join("SKILL.md"))
                .is_ok_and(|m| m.is_file() && !package::linked(&m))
        {
            dirs.push(dir);
        }
    }
    dirs.sort();
    (dirs, truncated)
}

fn external_roots(runtime: Runtime) -> Result<(Vec<(String, PathBuf)>, bool)> {
    use crate::runtime::{dsh, kimi};
    use crate::session::model::CutexSessionRuntimeBackend as Backend;
    let (backend, version) = if runtime == Runtime::Dsh {
        let selected = dsh::DshDeployment::selected()
            .map_err(|_| unsupported("DSH is not installed or its pin failed validation"))?;
        (Backend::Dsh, selected.version)
    } else {
        let selected = kimi::KimiDeployment::selected()
            .map_err(|_| unsupported("Kimi is not installed or its pin failed validation"))?;
        (Backend::Kimi, selected.version)
    };
    if !matches!(
        (runtime, version.as_str()),
        (Runtime::Dsh, "0.2.1-rc.3") | (Runtime::Kimi, "2.3.3")
    ) {
        return Err(unsupported(
            "skill roots have not been verified for the selected CLI version",
        ));
    }
    let host = crate::platform::host::current_host_name();
    let mut bindings = crate::session::store::with_cutex_session_store(|store| {
        store
            .sessions
            .values()
            .filter(|record| {
                record.runtime_backend == backend
                    && !record.is_retired()
                    && crate::runtime::lifecycle::cutex_session_host_is_local(
                        &record.host_id,
                        &host,
                    )
            })
            .filter_map(|record| {
                record
                    .dsh_session
                    .as_ref()
                    .filter(|binding| !binding.spike && binding.deployment_version == version)
                    .map(|binding| (record.cutex_session_id.clone(), binding.clone()))
            })
            .collect::<Vec<_>>()
    })
    .map_err(io)?;
    bindings.sort_by(|a, b| a.0.cmp(&b.0));
    let truncated = bindings.len() > 128;
    let mut roots = Vec::new();
    if let Some(home) = crate::config::paths::home_dir() {
        let branded = if runtime == Runtime::Dsh {
            ".dsh/skills"
        } else {
            ".kimi-code/skills"
        };
        roots.push(("standaloneRuntimeHome".into(), home.join(branded)));
        roots.push(("standaloneAgentsHome".into(), home.join(".agents/skills")));
    }
    for (id, binding) in bindings.into_iter().take(128) {
        let home = binding.state_dir.join("home");
        let private = if runtime == Runtime::Dsh {
            home.join("dsh/skills")
        } else {
            kimi::kimi_home(&binding).join("skills")
        };
        roots.push((format!("agent:{id}:runtimeHome"), private));
        roots.push((
            format!("agent:{id}:agentsHome"),
            home.join(".agents/skills"),
        ));
    }
    Ok((roots, truncated))
}

fn unsupported(message: &str) -> ApiError {
    ApiError(409, "unsupported_runtime", message.into())
}

pub(super) fn list(runtime: Runtime) -> Result<Value> {
    let host = HostRoots::live();
    let (roots, mut truncated) = if runtime.writable() {
        (
            host.personal(runtime)
                .into_iter()
                .map(|(label, root)| (label.into(), root.to_owned()))
                .collect(),
            false,
        )
    } else {
        external_roots(runtime)?
    };
    let mut skills = Vec::new();
    let mut seen = BTreeSet::new();
    let mut native_by_path = HashMap::new();
    let mut limits =
        vec!["project roots and effective per-agent overlays are outside this inventory"];
    if runtime == Runtime::Codex {
        let native = super::super::codex_config::host();
        if let Ok((outcome, started)) = native.call("skills/list", json!({"forceReload": false})) {
            if let Some(generation) = started {
                super::super::codex_config::spawn_reaper(native, generation);
            }
            // Use the RPC's enabled state and inventory for discoverable plugin,
            // built-in and admin entries. Ignore its repository scopes here.
            if let Ok(result) = outcome.result {
                for group in result["data"].as_array().into_iter().flatten().take(32) {
                    for row in group["skills"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .take(MAX_READ)
                    {
                        let Some(path) = row["path"].as_str() else {
                            continue;
                        };
                        if let Ok(real) = Path::new(path).canonicalize() {
                            native_by_path.insert(real, row.clone());
                        }
                    }
                }
            }
        }
        limits.push("plugin entries are limited to the skills reported by the host Native catalog");
    } else if runtime == Runtime::Claude {
        limits.push("native account and plugin discovery can differ from the managed host roots");
    } else {
        limits.push("standalone roots and private homes of unarchived local sessions on the verified CLI version are scanned");
        limits.push("plugin providers, built-ins and flat DSH entries are outside this scan");
    }
    for (source, root) in roots {
        let (dirs, hit_limit) = entries(&root);
        truncated |= hit_limit;
        for dir in dirs {
            if skills.len() == MAX_SKILLS {
                truncated = true;
                break;
            }
            let Ok(dir) = dir.canonicalize() else {
                continue;
            };
            let md = dir.join("SKILL.md");
            if !seen.insert(md.clone()) {
                continue;
            }
            let row = native_by_path.remove(&md);
            let enabled = row.as_ref().and_then(|row| row["enabled"].as_bool());
            let state = match enabled {
                Some(true) => "enabled",
                Some(false) => "disabled",
                None if source == "claudeCodePersonal" || !runtime.writable() => "unknown",
                None => "default",
            };
            let copyable = runtime.writable()
                && dir
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(package::portable_name);
            skills.push(item(
                runtime,
                &md,
                "personal",
                &source,
                state,
                copyable,
                row.as_ref(),
            ));
        }
    }
    if runtime == Runtime::Codex {
        let mut extras: Vec<_> = native_by_path.into_iter().collect();
        extras.sort_by(|a, b| a.0.cmp(&b.0));
        for (md, row) in extras {
            let cache = host
                .codex
                .as_deref()
                .and_then(Path::parent)
                .map(|root| root.join("plugins"));
            let (origin, source) = if row["pluginId"].is_string()
                || cache
                    .as_ref()
                    .is_some_and(|path| path.canonicalize().is_ok_and(|root| md.starts_with(root)))
            {
                ("plugin", row["pluginId"].as_str().unwrap_or("codex-plugin"))
            } else {
                match row["scope"].as_str() {
                    Some("system") => ("builtin", "codex-system"),
                    Some("admin") => ("admin", "codex-admin"),
                    _ => continue,
                }
            };
            if skills.len() == MAX_SKILLS {
                truncated = true;
                break;
            }
            let state = match row["enabled"].as_bool() {
                Some(true) => "enabled",
                Some(false) => "disabled",
                None => "default",
            };
            skills.push(item(runtime, &md, origin, source, state, false, Some(&row)));
        }
    }
    Ok(
        json!({"runtime": runtime, "skills": skills, "coverage": "partial", "limits": limits, "truncated": truncated}),
    )
}

fn item(
    runtime: Runtime,
    md: &Path,
    origin: &str,
    source: &str,
    state: &str,
    copyable: bool,
    row: Option<&Value>,
) -> Value {
    let dir = md.parent().unwrap_or(md);
    let meta = package::metadata(md).ok();
    let name = row
        .and_then(|value| value["name"].as_str())
        .map(str::to_owned)
        .or_else(|| {
            meta.as_ref()
                .map(|(name, _, _)| name.clone())
                .filter(|name| !name.is_empty())
        })
        .unwrap_or_else(|| {
            dir.file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned()
        });
    let description = row
        .and_then(|value| value["description"].as_str())
        .unwrap_or_else(|| {
            meta.as_ref()
                .map(|(_, description, _)| description.as_str())
                .unwrap_or("")
        });
    let fields = meta
        .as_ref()
        .map(|(_, _, keys)| package::review_fields(keys))
        .unwrap_or_default();
    let status = match meta.as_ref() {
        None => "unknown",
        Some((name, description, _))
            if package::portable_name(name) && !description.is_empty() && fields.is_empty() =>
        {
            "portable"
        }
        Some(_) => "review",
    };
    json!({"id": skill_id(runtime, dir), "name": name, "description": description, "path": display(md),
        "origin": origin, "source": source, "state": state, "copyable": copyable,
        "compatibility": {"status": status, "fields": fields}})
}
