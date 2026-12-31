//! Explicit owner repair of a persisted directory registration.
use super::*;
use crate::session::{archive::record_has_runtime_claim, store};

const LIMIT: usize = 100;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Rebind {
    expected_revision: u64,
    confirmed: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ResetSessions {
    sessions: Vec<ResetSession>,
    confirmed: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ResetSession {
    session_id: String,
    expected_runtime_generation: u64,
}

fn failure(code: &'static str, id: &str) -> DirectoryError {
    err(code, Some(Kind::RuntimeTempRoot)).for_root(id)
}

fn registered<'a>(settings: &'a Settings, id: &str) -> Result<&'a Root> {
    settings
        .roots
        .get(id)
        .ok_or_else(|| err("directory_changed", None).for_root(id))
}

fn temp_registered<'a>(settings: &'a Settings, id: &str) -> Result<&'a Root> {
    let root = registered(settings, id)?;
    if root.kind != Kind::RuntimeTempRoot {
        return Err(failure("directory_invalid", id));
    }
    Ok(root)
}

fn require_vacated(
    origin: &Registration,
    current: &Registration,
    kind: Kind,
    id: &str,
) -> Result<()> {
    if !origin.host.eq_ignore_ascii_case(&current.host) || same(&origin.home, &current.home) {
        return Ok(());
    }
    let blocked = || {
        err("directory_in_use", Some(kind))
            .for_root(id)
            .at(&origin.home)
    };
    match origin.home.canonicalize() {
        Ok(home) if !same(&home, &current.home) => {
            if recognizable_home(&home).map_err(|_| blocked())? {
                return Err(blocked());
            }
        }
        Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(blocked()),
        _ => {}
    }
    Ok(())
}

fn verify_owner(
    old: &Root,
    marker: Option<&Marker>,
    current: &Registration,
    id: &str,
) -> Result<()> {
    let current_key = current.key();
    let blocked = || {
        err("directory_in_use", Some(old.kind))
            .for_root(id)
            .at(&old.path)
    };
    let known_key = |key: &str| old.instance.as_deref() == Some(key) || hash_root(key, old) == id;
    if let Some(origin) = &old.origin {
        if !known_key(&origin.key()) {
            return Err(blocked());
        }
        require_vacated(origin, current, old.kind, id)?;
    }
    if let Some(marker) = marker {
        if marker.id != id
            || marker.kind != old.kind
            || (marker.instance != current_key && !known_key(&marker.instance))
        {
            return Err(blocked());
        }
        if let Some(origin) = &marker.origin {
            if origin.key() != marker.instance {
                return Err(blocked());
            }
            require_vacated(origin, current, old.kind, id)?;
        } else if marker.instance != current_key
            && old
                .origin
                .as_ref()
                .is_none_or(|origin| origin.key() != marker.instance)
        {
            // A foreign legacy hash cannot establish whether its original home still exists.
            return Err(blocked());
        }
    } else if old.origin.is_none() && !known_key(&current_key) {
        return Err(blocked());
    }
    Ok(())
}

fn write_settings(home: &Path, settings: &Settings) -> Result<()> {
    crate::config::atomic::write_private_bytes_atomic(
        &home.join(SETTINGS),
        &serde_json::to_vec_pretty(settings).map_err(store_error)?,
    )
    .map_err(store_error)
}

fn rebind(home: &Path, id: &str, request: Rebind) -> Result<Value> {
    let _settings =
        super::super::archive_records::lock_wait(&home.join("storage-default-directories.lock"))
            .map_err(store_error)?;
    let mut settings = load(home)?;
    let old = registered(&settings, id)?;
    let failure = |code| err(code, Some(old.kind)).for_root(id);
    if !request.confirmed {
        return Err(failure("directory_invalid"));
    }
    if settings.revision != request.expected_revision {
        return Err(failure("directory_settings_conflict"));
    }
    let path = &old.path;
    let canonical_home = home.canonicalize().map_err(store_error)?;
    if path.file_name().is_none()
        || !in_fixture(&canonical_home, path)
        || crate::config::project_workspace_root::require_local(path).is_err()
    {
        return Err(failure("directory_invalid").at(path));
    }
    check_ancestry(&canonical_home, path, old.kind).map_err(|error| error.for_root(id))?;
    if !path
        .try_exists()
        .map_err(|_| failure("directory_unavailable").at(path))?
    {
        return Err(failure("directory_unavailable").at(path));
    }
    let pin = files::pin_archive_directory(path)
        .map_err(|_| failure("directory_not_private").at(path))?;
    let origin = Registration::current(home)?;
    let instance = origin.key();
    let previous_marker = marker_at(path).map_err(|_| failure("directory_in_use").at(path))?;
    if old.origin.as_ref() == Some(&origin)
        && previous_marker
            .as_ref()
            .and_then(|marker| marker.origin.as_ref())
            == Some(&origin)
        && open_root(home, id, old).is_ok()
    {
        return Ok(view(home, &settings));
    }
    verify_owner(old, previous_marker.as_ref(), &origin, id)?;
    check_subtree(path, old.kind).map_err(|error| error.for_root(id))?;
    let mut marker_lock = None;
    if let Some(marker) = &previous_marker {
        // A copy of an old instance home could hold the same prior registration.
        // Serialize replacement on the volume and recheck the marker under the lock.
        let lock_path = Path::new(".cutex-storage-root-rebind-v1.lock");
        let lease =
            match files::open_archive_rollout_if_exists(path, lock_path).map_err(store_error)? {
                Some(lease) => lease,
                None => files::create_archive_file(path, lock_path).map_err(store_error)?,
            };
        fs2::FileExt::try_lock_exclusive(&lease)
            .map_err(|_| failure("directory_settings_conflict"))?;
        if marker_at(path)
            .map_err(|_| failure("directory_in_use").at(path))?
            .as_ref()
            != Some(marker)
        {
            return Err(failure("directory_in_use").at(path));
        }
        marker_lock = Some(lease);
    }
    verify_owner(old, previous_marker.as_ref(), &origin, id)?;
    let entry = Root {
        path: path.clone(),
        identity: pin.identity,
        kind: old.kind,
        instance: Some(instance.clone()),
        origin: Some(origin.clone()),
    };
    let marker = Marker {
        instance,
        id: id.into(),
        kind: old.kind,
        origin: Some(origin),
    };
    // Publish a marker for the same durable ID. If settings publication is
    // interrupted, the current instance's marker makes confirmation replayable.
    let bytes = serde_json::to_vec(&marker).map_err(store_error)?;
    let mut new_markers = NewMarkers::default();
    if previous_marker.is_some() {
        crate::config::atomic::write_private_bytes_atomic(&path.join(ROOT_MARKER), &bytes)
            .map_err(store_error)?;
    } else {
        let relative = Path::new(ROOT_MARKER);
        let mut file = files::create_archive_file(path, relative)
            .map_err(|_| failure("directory_in_use").at(path))?;
        let write = file.write_all(&bytes).and_then(|_| file.sync_all());
        drop(file);
        let entry = files::archive_entry(path, relative)
            .map_err(store_error)?
            .ok_or_else(|| failure("directory_unavailable").at(path))?;
        new_markers.markers.push((path.clone(), entry));
        write.map_err(store_error)?;
    }
    check_ancestry(&canonical_home, path, old.kind).map_err(|error| error.for_root(id))?;
    check_subtree(path, old.kind).map_err(|error| error.for_root(id))?;
    settings.roots.insert(id.into(), entry);
    settings.revision = settings
        .revision
        .checked_add(1)
        .ok_or_else(|| err("directory_settings_unavailable", None).for_root(id))?;
    new_markers.keep();
    write_settings(home, &settings)?;
    drop(marker_lock);
    Ok(view(home, &settings))
}

fn root_status(home: &Path, id: &str) -> Result<Value> {
    let settings = load(home)?;
    let root = registered(&settings, id)?;
    let error = open_root(home, id, root).err().map(|error| error.for_root(id));
    Ok(
        json!({"rootId":id,"kind":root.kind,"configuredPath":strip(&root.path),
        "revision":settings.revision,"available":error.is_none(),"reasonCode":error.as_ref().map(|error|error.code),
        "recoveryActions":error.as_ref().and_then(DirectoryError::actions)}),
    )
}

fn affected(home: &Path, id: &str, after: Option<&str>) -> Result<Value> {
    let settings = load(home)?;
    let root = temp_registered(&settings, id)?;
    let error = open_temp_at(home, id).err();
    let sessions =
        store::with_cutex_session_store_at(&home.join("cutex-sessions.json"), |sessions| {
            let mut list = sessions
                .sessions
                .values()
                .filter(|row| {
                    row.runtime_temp_root_id.as_deref() == Some(id)
                        && after.is_none_or(|after| row.cutex_session_id.as_str() > after)
                })
                .collect::<Vec<_>>();
            list.sort_unstable_by_key(|row| &row.cutex_session_id);
            let more = list.len() > LIMIT;
            list.truncate(LIMIT);
            let next = more.then(|| list.last().unwrap().cutex_session_id.clone());
            let items = list.into_iter().map(|row|json!({
            "sessionId":row.cutex_session_id, "runtimeGeneration":row.runtime_generation,
            "resettable":resettable(row),
        })).collect::<Vec<_>>();
            (next, items)
        })
        .map_err(store_error)?;
    Ok(
        json!({"rootId":id,"configuredPath":strip(&root.path),"revision":settings.revision,
        "available":error.is_none(),"reasonCode":error.as_ref().map(|error|error.code),
        "recoveryActions":error.as_ref().and_then(DirectoryError::actions),
        "next":sessions.0,"sessions":sessions.1}),
    )
}

fn resettable(row: &crate::session::model::CutexSessionRecord) -> bool {
    !record_has_runtime_claim(row)
        && row.pending_launch_id.is_none()
        && row.workspace_migration_id.is_none()
}

fn reset(home: &Path, id: &str, mut request: ResetSessions) -> Result<Value> {
    if !request.confirmed || request.sessions.is_empty() || request.sessions.len() > LIMIT {
        return Err(failure("directory_invalid", id));
    }
    temp_registered(&load(home)?, id)?;
    request
        .sessions
        .sort_unstable_by(|a, b| a.session_id.cmp(&b.session_id));
    if request
        .sessions
        .windows(2)
        .any(|rows| rows[0].session_id == rows[1].session_id)
        || request
            .sessions
            .iter()
            .any(|row| crate::role_revision::CutexSessionId::new(row.session_id.clone()).is_err())
    {
        return Err(failure("directory_invalid", id));
    }
    let lanes = request
        .sessions
        .iter()
        .map(|row| {
            super::super::session_coordination::session_lane(&row.session_id).map_err(store_error)
        })
        .collect::<Result<Vec<_>>>()?;
    let _holds = lanes
        .iter()
        .map(|lane| {
            lane.try_lock()
                .map_err(|_| failure("directory_session_busy", id))
        })
        .collect::<Result<Vec<_>>>()?;
    let path = home.join("cutex-sessions.json");
    let updated = store::with_locked_session_rows(&path, |rows| {
        for requested in &request.sessions {
            let row = rows
                .session_mut(&requested.session_id)
                .ok_or_else(|| failure("directory_session_busy", id))?;
            if row.runtime_temp_root_id.as_deref() != Some(id)
                || row.runtime_generation != requested.expected_runtime_generation
                || !resettable(row)
            {
                return Err(failure("directory_session_busy", id).into());
            }
            row.runtime_temp_root_id = None;
            row.bump_durable_revision()?;
            row.updated_at = chrono::Utc::now().to_rfc3339();
        }
        rows.commit()?;
        Ok(request.sessions.len())
    })
    .map_err(|error| match error.downcast::<DirectoryError>() {
        Ok(error) => error,
        Err(error) => store_error(error).for_root(id),
    })?;
    Ok(json!({"rootId":id,"updated":updated}))
}

pub(super) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    home: &Path,
    route: &str,
    temp: bool,
) -> anyhow::Result<()> {
    let (id, action) = route.split_once('/').unwrap_or((route, ""));
    let result = if id.len() != 64
        || !id
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    {
        Err(err("directory_invalid", Some(Kind::RuntimeTempRoot)))
    } else {
        match (request.method.as_str(), action) {
            ("GET", "") if temp => {
                let after = request
                    .path
                    .split_once('?')
                    .and_then(|(_, query)| query.strip_prefix("after="));
                affected(home, id, after)
            }
            ("GET", "") => root_status(home, id),
            ("POST", "rebind") => serde_json::from_slice(&request.body)
                .map_err(|_| failure("directory_invalid", id))
                .and_then(|input| rebind(home, id, input)),
            ("POST", "reset-sessions") if temp => serde_json::from_slice(&request.body)
                .map_err(|_| failure("directory_invalid", id))
                .and_then(|input| reset(home, id, input)),
            _ => Err(failure("directory_invalid", id)),
        }
    };
    match result {
        Ok(value) => write_json_response(stream, 200, "OK", &value),
        Err(error) => {
            let status = super::super::server::cutex_operation_error_status(error.code, false);
            super::super::server::write_v2_error(
                stream,
                status,
                super::super::server::http_reason_for(status),
                error.code,
                &error.to_string(),
                status == 503,
                error.details(),
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::model::{CutexSessionRecord, CutexSessionStore};

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> (Self, PathBuf, PathBuf, String) {
            let directory =
                std::env::temp_dir().join(format!("root-repair-{}", uuid::Uuid::new_v4()));
            files::create_archive_directory(&directory).unwrap();
            let home = directory.join("home");
            let root = directory.join("custom");
            files::create_archive_directory(&home).unwrap();
            let id = configure_temp_for_test(&home, &root);
            (Self(directory), home, root, id)
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn storage_temp_root_rebind_refuses_a_copy_of_an_existing_home() {
        let (fixture, home, root, id) = Fixture::new();
        let copy = fixture.0.join("copy");
        files::create_archive_directory(&copy).unwrap();
        fs::copy(home.join(SETTINGS), copy.join(SETTINGS)).unwrap();
        let confirm = || Rebind {
            expected_revision: 1,
            confirmed: true,
        };
        assert!(open_temp_at(&copy, &id).is_err());
        let refused = rebind(&copy, &id, confirm()).unwrap_err();
        assert_eq!(refused.code, "directory_in_use");
        assert_eq!(refused.details()["path"], json!(strip(&home)));
        assert!(open_temp_at(&home, &id).is_ok());

        // Reformatting the volume removes the marker, but the copied settings
        // still identify the original home.
        fs::rename(&root, fixture.0.join("old-volume")).unwrap();
        files::create_archive_directory(&root).unwrap();
        let refused = rebind(&copy, &id, confirm()).unwrap_err();
        assert_eq!(refused.code, "directory_in_use");
        assert_eq!(refused.details()["path"], json!(strip(&home)));
        assert!(!root.join(ROOT_MARKER).exists());
        rebind(&home, &id, confirm()).unwrap();
        assert!(open_temp_at(&home, &id).is_ok());
    }

    #[test]
    fn storage_temp_root_legacy_registration_upgrades_from_the_original_home() {
        let (fixture, home, root, id) = Fixture::new();
        let mut legacy = load(&home).unwrap();
        let old = legacy.roots.get_mut(&id).unwrap();
        old.origin = None;
        old.instance = None;
        write_settings(&home, &legacy).unwrap();
        let mut marker = marker_at(&root).unwrap().unwrap();
        marker.origin = None;
        let marker_path = root.join(ROOT_MARKER);
        fs::write(&marker_path, serde_json::to_vec(&marker).unwrap()).unwrap();
        assert!(open_temp_at(&home, &id).is_ok());
        let copy = fixture.0.join("copy");
        files::create_archive_directory(&copy).unwrap();
        fs::copy(home.join(SETTINGS), copy.join(SETTINGS)).unwrap();
        let confirm = |revision| Rebind {
            expected_revision: revision,
            confirmed: true,
        };
        assert_eq!(
            rebind(&copy, &id, confirm(1)).unwrap_err().code,
            "directory_in_use"
        );
        rebind(&home, &id, confirm(1)).unwrap();
        assert!(marker_at(&root).unwrap().unwrap().origin.is_some());
        assert!(load(&home).unwrap().roots[&id].origin.is_some());
        let moved = fixture.0.join("moved");
        fs::rename(&home, &moved).unwrap();
        rebind(&moved, &id, confirm(2)).unwrap();
        assert!(open_temp_at(&moved, &id).is_ok());
    }

    #[test]
    fn storage_workspace_roots_can_restore_replaced_directories() {
        for kind in [Kind::QuickChatRoot, Kind::TemporaryProjectRoot] {
            let (fixture, home, _, _) = Fixture::new();
            let path = fixture.0.join("workspace");
            let select = |revision| Patch {
                expected_revision: revision,
                changes: BTreeMap::from([(kind, Some(path.clone()))]),
            };
            let settings = set_at(&home, select(1)).unwrap();
            let id = &settings.selected[&kind];
            fs::rename(&path, fixture.0.join("old-workspace")).unwrap();
            let missing = root_status(&home, id).unwrap();
            assert_eq!(missing["reasonCode"], "directory_unavailable");
            assert_eq!(missing["recoveryActions"], json!([]));
            files::create_archive_directory(&path).unwrap();
            let error = set_at(&home, select(2)).err().unwrap();
            assert_eq!(error.code, "directory_changed");
            assert_eq!(error.details()["rootId"], json!(id));
            assert_eq!(error.details()["recoveryActions"], json!(["rebind"]));
            let view = root_status(&home, id).unwrap();
            assert_eq!(view["available"], false);
            assert_eq!(view["kind"], json!(kind));
            rebind(
                &home,
                id,
                Rebind {
                    expected_revision: 2,
                    confirmed: true,
                },
            )
            .unwrap();
            assert_eq!(root_status(&home, id).unwrap()["available"], true);
            assert!(allocate_workspace(&home, kind, "20261210-aabbccdd")
                .unwrap()
                .is_some());
        }
    }

    #[test]
    fn storage_temp_root_rebind_requires_confirmation_for_replaced_directory_and_moved_home() {
        let (fixture, home, root, id) = Fixture::new();
        fs::rename(&root, fixture.0.join("old-root")).unwrap();
        let missing = open_temp_at(&home, &id).err().unwrap();
        assert_eq!(missing.code, "directory_unavailable");
        assert_eq!(missing.details()["recoveryActions"], json!(["resetSessions"]));
        files::create_archive_directory(&root).unwrap();
        let unavailable = open_temp_at(&home, &id).err().unwrap();
        assert_eq!(unavailable.code, "directory_changed");
        assert_eq!(unavailable.details()["rootId"], id);
        assert_eq!(
            unavailable.details()["recoveryActions"],
            json!(["rebind", "resetSessions"])
        );
        assert_eq!(
            rebind(
                &home,
                &id,
                Rebind {
                    expected_revision: 1,
                    confirmed: false
                }
            )
            .unwrap_err()
            .code,
            "directory_invalid"
        );
        assert_eq!(
            rebind(
                &home,
                &id,
                Rebind {
                    expected_revision: 0,
                    confirmed: true
                }
            )
            .unwrap_err()
            .code,
            "directory_settings_conflict"
        );
        rebind(
            &home,
            &id,
            Rebind {
                expected_revision: 1,
                confirmed: true,
            },
        )
        .unwrap();
        assert!(open_temp_at(&home, &id).is_ok());
        let moved_home = fixture.0.join("moved");
        fs::rename(&home, &moved_home).unwrap();
        assert!(open_temp_at(&moved_home, &id).is_err());
        rebind(
            &moved_home,
            &id,
            Rebind {
                expected_revision: 2,
                confirmed: true,
            },
        )
        .unwrap();
        assert_eq!(
            load(&moved_home).unwrap().selected[&Kind::RuntimeTempRoot],
            id
        );
        assert!(open_temp_at(&moved_home, &id).is_ok());
        // A different registration at the retained path still owns its marker.
        fs::rename(&root, fixture.0.join("rebound-root")).unwrap();
        let other_home = fixture.0.join("other");
        files::create_archive_directory(&other_home).unwrap();
        let other_id = configure_temp_for_test(&other_home, &root);
        assert_eq!(
            rebind(
                &moved_home,
                &id,
                Rebind {
                    expected_revision: 3,
                    confirmed: true
                }
            )
            .unwrap_err()
            .code,
            "directory_in_use"
        );
        assert!(open_temp_at(&other_home, &other_id).is_ok());
    }

    #[test]
    fn storage_temp_root_reset_is_atomic_and_only_changes_selected_offline_sessions() {
        let (_fixture, home, _root, id) = Fixture::new();
        let file = home.join("cutex-sessions.json");
        let mut sessions = CutexSessionStore::default();
        for (session, pending) in [
            ("cutex.fix-a", None),
            ("cutex.fix-b", Some("launch".into())),
        ] {
            let mut row = CutexSessionRecord::new(
                session.into(),
                None,
                "fixture".into(),
                home.to_string_lossy().into(),
                None,
            )
            .unwrap();
            row.runtime_temp_root_id = Some(id.clone());
            row.runtime_generation = 7;
            row.pending_launch_id = pending;
            sessions.sessions.insert(session.into(), row);
        }
        store::save_cutex_session_store_to_path(&file, &sessions).unwrap();
        let before = affected(&home, &id, None).unwrap();
        assert_eq!(before["sessions"][0]["resettable"], true);
        assert_eq!(before["sessions"][1]["resettable"], false);
        assert_eq!(
            affected(&home, &id, Some("cutex.fix-a")).unwrap()["sessions"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        let request = |sessions: &[(&str, u64)], confirmed| ResetSessions {
            confirmed,
            sessions: sessions
                .iter()
                .map(|(session, generation)| ResetSession {
                    session_id: (*session).into(),
                    expected_runtime_generation: *generation,
                })
                .collect(),
        };
        let first = "cutex.fix-a";
        let second = "cutex.fix-b";
        assert!(reset(&home, &id, request(&[(first, 7)], false)).is_err());
        assert!(reset(&home, &id, request(&[(first, 6)], true)).is_err());
        assert_eq!(
            reset(&home, &id, request(&[(first, 7), (second, 7)], true))
                .unwrap_err()
                .code,
            "directory_session_busy"
        );
        assert_eq!(
            store::load_cutex_session_store_from_path(&file)
                .unwrap()
                .sessions[first]
                .runtime_temp_root_id
                .as_deref(),
            Some(id.as_str())
        );
        assert_eq!(
            reset(&home, &id, request(&[(first, 7)], true)).unwrap()["updated"],
            1
        );
        let saved = store::load_cutex_session_store_from_path(&file).unwrap();
        assert!(saved.sessions[first].runtime_temp_root_id.is_none());
        assert_eq!(saved.sessions[first].runtime_generation, 7);
        assert_eq!(
            saved.sessions[second].runtime_temp_root_id.as_deref(),
            Some(id.as_str())
        );
    }

    #[test]
    fn storage_temp_root_reset_respects_workspace_migration_hold() {
        let (_fixture, home, _, id) = Fixture::new();
        let file = home.join("cutex-sessions.json");
        let mut sessions = CutexSessionStore::default();
        let session = "cutex.migration-hold";
        let mut row = CutexSessionRecord::new(
            session.into(),
            None,
            "fixture".into(),
            home.to_string_lossy().into(),
            None,
        )
        .unwrap();
        let migration = uuid::Uuid::new_v4();
        row.runtime_temp_root_id = Some(id.clone());
        row.workspace_migration_id = Some(migration);
        sessions.sessions.insert(session.into(), row);
        store::save_cutex_session_store_to_path(&file, &sessions).unwrap();

        assert_eq!(
            affected(&home, &id, None).unwrap()["sessions"][0]["resettable"],
            false
        );
        let error = reset(
            &home,
            &id,
            ResetSessions {
                confirmed: true,
                sessions: vec![ResetSession {
                    session_id: session.into(),
                    expected_runtime_generation: 0,
                }],
            },
        )
        .unwrap_err();
        assert_eq!(error.code, "directory_session_busy");
        let saved = store::load_cutex_session_store_from_path(&file).unwrap();
        assert_eq!(
            saved.sessions[session].workspace_migration_id,
            Some(migration)
        );
        assert_eq!(
            saved.sessions[session].runtime_temp_root_id.as_deref(),
            Some(id.as_str())
        );
    }
}
