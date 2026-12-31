//! Read-only projection for a new managed launch. Never probe a process or
//! use a session's (possibly older) pin as the selected default.
use crate::launch::{local_deployment::LocalDeployment, stock::StockBundle, version_registry};
use crate::profiles::{materialize, model::StoredAccount};
use crate::launch::native_features::shared_installation;
use serde_json::{json, Value};
use std::fs::{self, OpenOptions};
use std::io::{self, Read};
use std::path::{Path, PathBuf};

struct Selection {
    version: String,
    shared: bool,
    home: PathBuf,
}

/// Only advertise behavior verified for the precise release. Never echo an
/// arbitrary registry string, config value, auth file or operating system UA.
fn selected() -> Option<Selection> {
    let deployment = LocalDeployment::require_selected().ok()?;
    let bundle: StockBundle =
        serde_json::from_slice(&fs::read(&deployment.bundle_manifest).ok()?).ok()?;
    if bundle.version != 4 || !deployment.native_home.is_dir() {
        return None;
    }
    let registry = version_registry::load_relaxed()?;
    let recorded = registry.runtime_version(bundle.executable.sha256.as_str())?;
    let shared = shared_installation(&bundle, recorded)?;
    bundle.executable.validate().ok()?;
    Some(Selection {
        version: recorded.to_owned(),
        shared,
        home: deployment.native_home,
    })
}

fn read_id(dir: &Path) -> io::Result<String> {
    let parent = fs::symlink_metadata(dir)?;
    if !parent.is_dir() || parent.is_symlink() {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_OPEN_REPARSE_POINT,
        };
        if parent.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let file = options.open(dir.join("installation_id"))?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() > 80 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if metadata.nlink() != 1 {
            return Err(io::ErrorKind::InvalidData.into());
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Storage::FileSystem::{
            GetFileInformationByHandle, FILE_ATTRIBUTE_REPARSE_POINT,
        };
        // SAFETY: the handle is live and the integer output structure is writable.
        let mut info = unsafe { std::mem::zeroed() };
        if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0
            || info.nNumberOfLinks != 1
            || info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
    }
    let mut text = String::new();
    file.take(81).read_to_string(&mut text)?;
    uuid::Uuid::parse_str(text.trim())
        .map(|id| id.to_string())
        .map_err(|_| io::ErrorKind::InvalidData.into())
}

fn installation_id(dir: &Path) -> Value {
    match read_id(dir) {
        Ok(id) => json!(id),
        Err(e) if e.kind() == io::ErrorKind::NotFound => json!("notGeneratedYet"),
        Err(_) => Value::Null,
    }
}

pub(super) fn attach(item: &mut Value, account: &StoredAccount) {
    let Some(rows) = item["runtimeVariants"].as_array_mut() else {
        return;
    };
    let mut native = rows
        .iter_mut()
        .filter(|row| row["runtime"] == "codex")
        .peekable();
    if native.peek().is_none() {
        return;
    }
    let selected = selected();
    let shared = selected.as_ref().map(|s| s.shared);
    let (scope, source, id) = match selected.as_ref() {
        Some(s) if s.shared => ("nativeHome", "nativeHome", installation_id(&s.home)),
        Some(_) => {
            let dir = materialize::materialized_profiles_dir().ok().filter(|_| {
                !account.id.is_empty()
                    && account
                        .id
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
            });
            (
                "account",
                "profile",
                dir.map(|d| installation_id(&d.join(&account.id)))
                    .unwrap_or(Value::Null),
            )
        }
        None => ("unknown", "unknown", Value::Null),
    };
    let off = shared == Some(false);
    for row in native {
        row["device"] = json!(scope);
        row["fingerprint"] = json!({
            "installationId": id, "installationIdSource": source, "shared": shared,
            "runtimeVersion": selected.as_ref().map(|s| s.version.as_str()),
            "telemetry": if off { "off" } else { "unknown" },
            "telemetryScope": if off { "managed" } else { "unknown" },
            "disabledChannels": if off { vec!["analytics","statsig","otel","feedback","startupUpdateCheck"] } else { vec![] },
            // The actual terminal, originator and mutable suffix are process-specific.
            "userAgent": null
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::launch::native_features::managed_telemetry_off;

    fn select(home: &Path, bundle: &StockBundle, version: Option<&str>, latest: &str) {
        fs::write(
            home.join("bundle.json"),
            serde_json::to_vec(bundle).unwrap(),
        )
        .unwrap();
        let record = |v: &str| json!({"version":v, "recorded_at":"2026-12-20T00:00:00Z"});
        let mut artifacts = json!({("d".repeat(64)):record(latest)});
        if let Some(version) = version {
            artifacts[bundle.executable.sha256.as_str()] = record(version);
        }
        let registry = json!({
            "schema": version_registry::REGISTRY_SCHEMA,
            "latest_cli": record(latest), "latest_runtime": record(latest),
            "runtime_artifacts": artifacts,
        });
        fs::write(
            version_registry::registry_path().unwrap(),
            serde_json::to_vec(&registry).unwrap(),
        )
        .unwrap();
    }

    // The public installer can copy the replay commit into both fields, while
    // a full upgrade supplies only upstream_commit. Neither is a capability.
    fn projected(version: Option<&str>, patch: bool, latest: &str) -> Value {
        let (_home, account, mut bundle, home) =
            crate::profiles::model_variants::store_tests::fixture();
        bundle.upstream_commit = "c".repeat(40);
        bundle.native_patch_commit = patch.then(|| bundle.upstream_commit.clone());
        select(&home, &bundle, version, latest);
        fs::write(
            home.join("installation_id"),
            "00000000-0000-4000-8000-000000000001",
        )
        .unwrap();
        let mut item = json!({"runtimeVariants":[{"runtime":"codex"}]});
        attach(&mut item, &account);
        item["runtimeVariants"][0].take()
    }

    #[test]
    fn new_pin_recognizes_private_and_replayed_public_versions_without_a_patch_id() {
        for version in ["0.177.3-r81", "0.177.3-r82", "0.177.3-r83", "0.177.3-r86"] {
            for patch in [true, false] {
                let row = projected(Some(version), patch, "0.177.3-r80");
                let fp = &row["fingerprint"];
                assert_eq!(row["device"], "account");
                assert_eq!(fp["runtimeVersion"], version);
                assert_eq!(fp["installationIdSource"], "profile");
                assert_eq!(fp["installationId"], "notGeneratedYet");
                assert_eq!(fp["shared"], false);
                assert_eq!(fp["telemetry"], "off");
            }
        }
    }

    #[test]
    fn future_native_requires_a_verified_schema_bound_to_the_selected_server() {
        let (_home, _, mut bundle, home) =
            crate::profiles::model_variants::store_tests::fixture();
        let digest = bundle.executable.sha256.as_str().to_owned();
        let version = "0.188.0-r100";
        select(&home, &bundle, Some(version), "0.177.3-r86");
        let registry = version_registry::load_relaxed().unwrap();
        let off = |b: &StockBundle| managed_telemetry_off(b, &registry, &digest);
        assert!(!off(&bundle));
        bundle.schema.path = home.join("declared.schema.json");
        let declare = |b: &mut StockBundle, sha: &str| {
            let schema = json!({"x-cutex-managed-privacy-v1": {
                "appServerSha256": sha, "profileInstallationId": true, "telemetry": "off"
            }});
            fs::write(&b.schema.path, schema.to_string()).unwrap();
            b.schema.sha256 = crate::agent_management::file_sha256(&b.schema.path).unwrap();
        };
        declare(&mut bundle, &"a".repeat(64));
        assert!(!off(&bundle));
        declare(&mut bundle, &digest);
        assert!(off(&bundle));
        assert!(!managed_telemetry_off(&bundle, &registry, &"d".repeat(64)));
        fs::write(&bundle.schema.path, "{}").unwrap();
        assert!(!off(&bundle));
    }

    #[test]
    fn old_pin_keeps_the_home_id_even_with_a_newer_registry_latest() {
        for version in [
            "0.172.0-r74",
            "0.177.3-r77",
            "0.177.3-r78",
            "0.177.3-r79",
            "0.177.3-r80",
        ] {
            let row = projected(Some(version), false, "0.177.3-r82");
            let fp = &row["fingerprint"];
            assert_eq!(row["device"], "nativeHome");
            assert_eq!(fp["runtimeVersion"], version);
            assert_eq!(fp["installationIdSource"], "nativeHome");
            assert_eq!(fp["installationId"], "00000000-0000-4000-8000-000000000001");
            assert_eq!(fp["shared"], true);
            assert_eq!(fp["telemetry"], "unknown");
        }
    }

    #[test]
    fn unknown_pin_never_inherits_the_latest_or_exposes_the_home_id() {
        for version in [
            None,
            Some("0.177.3-r87"),
            Some("0.177.3-r086"),
            Some("0.177.3-r86+dev"),
            Some("0.177.3-r82-dev"),
            Some("0.178.0-r82"),
        ] {
            let row = projected(version, true, "0.177.3-r82");
            let fp = &row["fingerprint"];
            assert_eq!(row["device"], "unknown");
            assert_eq!(fp["installationIdSource"], "unknown");
            assert_eq!(fp["telemetry"], "unknown");
            assert_eq!(fp["disabledChannels"], json!([]));
            for key in ["installationId", "shared", "runtimeVersion"] {
                assert!(fp[key].is_null());
            }
        }
    }

    #[test]
    fn profile_fingerprint_schema_accepts_missing_and_generated_ids() {
        let (_home, account, _, _) = crate::profiles::model_variants::store_tests::fixture();
        let mut item = super::super::detail_item(&account);
        attach(&mut item, &account);
        for value in [
            Value::Null,
            json!("notGeneratedYet"),
            json!(uuid::Uuid::new_v4().to_string()),
        ] {
            item["runtimeVariants"][0]["fingerprint"]["installationId"] = value;
            crate::management::v2::schema_export::assert_valid(
                "profile-runtime-variants",
                "profileRuntimeFields",
                &item,
            );
        }
    }

    #[test]
    fn profile_fingerprint_reads_only_the_selected_uuid_and_never_generates_one() {
        let (_home, account, mut bundle, home) =
            crate::profiles::model_variants::store_tests::fixture();
        let dir = materialize::materialized_profiles_dir()
            .unwrap()
            .join(&account.id);
        let id = dir.join("installation_id");
        let shared = uuid::Uuid::new_v4().to_string();
        fs::write(home.join("installation_id"), &shared).unwrap();
        let row = || {
            let mut item = json!({"runtimeVariants":[{"runtime":"codex"},{"runtime":"claude"}]});
            attach(&mut item, &account);
            assert!(item["runtimeVariants"][1].get("fingerprint").is_none());
            item["runtimeVariants"][0].clone()
        };
        let bind = |b: &StockBundle, v: &str| select(&home, b, Some(v), v);
        assert_eq!(row()["device"], "unknown");
        bundle.native_patch_commit = Some("a".repeat(40));
        bind(&bundle, "0.177.3-r80");
        assert_eq!(row()["fingerprint"]["installationId"], shared);
        assert_eq!(row()["fingerprint"]["shared"], true);
        bundle.native_patch_commit = Some("b".repeat(40));
        bind(&bundle, "0.177.3-r81");
        assert_eq!(row()["fingerprint"]["installationId"], "notGeneratedYet");
        assert!(!id.exists());
        fs::create_dir_all(&dir).unwrap();
        fs::write(&id, "not-a-uuid@example.test").unwrap();
        assert!(row()["fingerprint"]["installationId"].is_null());
        let private = uuid::Uuid::new_v4().to_string();
        fs::write(&id, &private).unwrap();
        let view = row();
        assert_eq!(view["fingerprint"]["installationId"], private);
        assert_eq!(view["fingerprint"]["shared"], false);
        assert_eq!(view["fingerprint"]["telemetry"], "off");
        assert_eq!(view["device"], "account");
        fs::hard_link(&id, dir.join("other")).unwrap();
        assert!(row()["fingerprint"]["installationId"].is_null());
        bind(&bundle, "not-a-version@example.test");
        assert_eq!(row()["device"], "unknown");
        assert!(!row().to_string().contains("example.test"));
        bind(&bundle, "0.177.3-r81");
        fs::write(&bundle.executable.path, "changed").unwrap();
        assert_eq!(row()["device"], "unknown");
    }
}
