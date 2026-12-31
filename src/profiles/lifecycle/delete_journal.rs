//! Owner account deletion spans the session, account and configuration stores.
//! Persist the reviewed identity and targets before detaching any sessions.
use super::*;
use std::collections::BTreeMap;

const FENCES_DIR: &str = "profiles/.deletion-fences";
const RECEIPT_PREFIX: &str = ".deletion-receipt-";

fn fence_path(home: &Path, reference: &str, exact_id: bool) -> PathBuf {
    use sha2::Digest;
    let key = if exact_id { format!("id:{reference}") } else {
        format!("name:{}", crate::agent_names::profile_name_key(reference))
    };
    home.join(FENCES_DIR).join(format!("{:x}.json", sha2::Sha256::digest(key)))
}

fn fence_removed_account(home: &Path, scope: &DeleteReferenceScope<'_>) -> anyhow::Result<()> {
    let account = scope.account;
    let names = scope.directory.prior_names_for(&account.id);
    let keys = [(account.id.as_str(), true), (account.name.as_str(), false)]
        .into_iter().chain(names.map(|name| (name, false)));
    for (reference, exact_id) in keys {
        let path = fence_path(home, reference, exact_id);
        create_private_dir_all(path.parent().expect("account deletion fence directory"))?;
        write_private_pretty_json_atomic(&path, &true, "account removal fence")?;
    }
    Ok(())
}

/// A name fence survives a failed or deferred backup. A retry of the
/// original account's own removal may already have written both fences.
pub(super) fn name_fenced_by_other_removal(id: &str, name: &str) -> anyhow::Result<bool> {
    let home = crate::config::paths::config_dir()?;
    if !fence_path(&home, name, false).try_exists()? {
        return Ok(false);
    }
    if !fence_path(&home, id, true).try_exists()? {
        return Ok(true);
    }

    let name_key = crate::agent_names::profile_name_key(name);
    for entry in std::fs::read_dir(home.join("profiles"))? {
        let entry = entry?;
        let filename = entry.file_name();
        let Some(other_id) = filename.to_str().and_then(|name| name.strip_prefix(RECEIPT_PREFIX)) else {
            continue;
        };
        if other_id == id || !fence_path(&home, other_id, true).try_exists()? {
            continue;
        }
        if load(other_id)?.is_some_and(|receipt| {
            receipt.ready_to_remove && crate::agent_names::profile_name_key(&receipt.account.name) == name_key
        }) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Called under the session writer fence. Old/imported references are left
/// alone, but a new reference to an account deleted under that same fence
/// cannot commit from an earlier account snapshot.
pub(crate) fn validate_new_profile_references(home: &Path, before: Option<&CutexSessionRecord>, after: &CutexSessionRecord) -> anyhow::Result<()> {
    fn references(row: &CutexSessionRecord) -> [Option<(&str, bool)>; 4] {
        let launched = row.app_server_runtime.as_ref();
        let workflow_id = row.workflow_profile_id().map(String::as_str);
        [
            row.profile.as_deref().filter(|reference| Some(*reference) != workflow_id).map(|name| (name, false)),
            workflow_id.or_else(|| row.profile_binding.as_ref().map(|binding| binding.profile_id.as_str())).map(|id| (id, true)),
            launched.and_then(|value| value.launched_profile_id.as_deref()).map(|id| (id, true)),
            launched.filter(|value| value.launched_profile_id.is_none()).and_then(|value| value.launched_profile.as_deref()).map(|name| (name, false)),
        ]
    }
    let current = references(after);
    if current.iter().all(Option::is_none) || before.is_some_and(|before| before.host_id == after.host_id && references(before) == current) {
        return Ok(());
    }
    let host = crate::platform::host::current_host_name();
    let is_local = |row: &CutexSessionRecord| crate::runtime::lifecycle::cutex_session_host_is_local(&row.host_id, &host);
    if !is_local(after) { return Ok(()); }
    let previous = before.filter(|row| is_local(row)).map_or([None; 4], references);
    for (reference, prior) in current.into_iter().zip(previous) {
        if reference == prior {
            continue;
        }
        let Some((key, exact_id)) = reference else { continue; };
        let exact_fence = fence_path(home, key, true).try_exists()?;
        let fenced = exact_fence || (!exact_id && fence_path(home, key, false).try_exists()?);
        if fenced {
            anyhow::ensure!(crate::profiles::store::account_reference_exists_at(&home.join("accounts.json"), key, exact_id || exact_fence)?,
                "the selected account was removed before the session binding committed");
        }
    }
    Ok(())
}

#[derive(Serialize, serde::Deserialize)]
struct Journal {
    account: StoredAccount,
    archived: ArchivedReferences,
    /// Referencing sessions and the original revision of configured bindings.
    detach_plan: BTreeMap<String, DetachTarget>,
    detached_sessions: Vec<String>,
    ready_to_remove: bool,
    backup_name: String,
    backup_saved: bool,
    global_config_changed: bool,
    quick_state_changed: bool,
}

#[derive(Serialize, serde::Deserialize)]
pub(super) struct DetachTarget {
    pub(super) configured_revision: Option<u64>,
    occurrence: Option<ArchivedOccurrence>,
}

#[derive(PartialEq, Eq, Serialize, serde::Deserialize)]
struct ArchivedOccurrence {
    runtime_generation: u64,
    pid: u32,
    started_at: String,
}

impl DetachTarget {
    fn occurrence(row: &CutexSessionRecord, reference: &SessionRef) -> Option<ArchivedOccurrence> {
        row.app_server_runtime.as_ref().filter(|_| reference.launched).map(|binding| ArchivedOccurrence {
            runtime_generation: row.runtime_generation, pid: binding.pid, started_at: binding.started_at.clone(),
        })
    }

    pub(super) fn permits(&self, row: &CutexSessionRecord, reference: &SessionRef) -> bool {
        (!reference.configured || self.configured_revision == Some(row.durable_revision()))
            && Self::occurrence(row, reference) == self.occurrence
    }
}

fn journal_path(id: &str) -> anyhow::Result<PathBuf> {
    anyhow::ensure!(!id.is_empty() && id.len() <= 128 && id.bytes().all(|byte|
        byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_'), "invalid account ID");
    // r339 recognizes this basename inside a direct profile child both by
    // path and by file identity. Reuse its format for protected locations.
    Ok(crate::config::paths::config_dir()?.join("profiles")
        .join(format!("{RECEIPT_PREFIX}{id}")).join("profile.json"))
}

fn load(id: &str) -> anyhow::Result<Option<Journal>> {
    let Some(text) = read_optional_text(&journal_path(id)?)? else { return Ok(None) };
    let journal: Journal = serde_json::from_str(&text)?;
    anyhow::ensure!(journal.account.id == id, "account deletion receipt identity mismatch");
    anyhow::ensure!(journal.backup_name.ends_with(&format!("-{id}")) && journal.backup_name.bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_'), "invalid account backup receipt path");
    Ok(Some(journal))
}

fn save(journal: &Journal) -> anyhow::Result<()> {
    let path = journal_path(&journal.account.id)?;
    create_private_dir_all(path.parent().expect("deletion receipt directory"))?;
    write_private_pretty_json_atomic(&path, journal, "account deletion receipt")
}

pub(super) fn delete(target: &str, expected_id: Option<&str>, archived: ArchivedReferences) -> Result<DeleteOutcome, LifecycleError> {
    delete_with_review(target, expected_id, archived, None, || Ok(()))
}

#[cfg(test)]
fn delete_using(target: &str, expected_id: Option<&str>, archived: ArchivedReferences,
    before_remove: impl FnOnce() -> anyhow::Result<()>,
) -> Result<DeleteOutcome, LifecycleError> {
    delete_with_review(target, expected_id, archived, None, before_remove)
}

fn plan_for(sessions: &CutexSessionStore, refs: &[SessionRef]) -> BTreeMap<String, DetachTarget> {
    let by_id: BTreeMap<_, _> = sessions.sessions.values().map(|row| (row.cutex_session_id.as_str(), row)).collect();
    refs.iter().map(|reference| {
        let row = by_id[reference.cutex_session_id.as_str()];
        let target = DetachTarget { configured_revision: reference.configured.then(|| row.durable_revision()),
            occurrence: DetachTarget::occurrence(row, reference) };
        (reference.cutex_session_id.clone(), target)
    }).collect()
}

pub(super) fn covers_references(plan: &BTreeMap<String, DetachTarget>, sessions: &CutexSessionStore, refs: &[SessionRef]) -> bool {
    if refs.is_empty() { return true; }
    let by_id: BTreeMap<_, _> = sessions.sessions.values().map(|row| (row.cutex_session_id.as_str(), row)).collect();
    refs.iter().all(|reference| {
        plan.get(&reference.cutex_session_id).zip(by_id.get(reference.cutex_session_id.as_str()))
            .is_some_and(|(target, row)| target.permits(row, reference))
    })
}

pub(super) fn review_token(account_id: &str, archived: ArchivedReferences, sessions: &CutexSessionStore, refs: &[SessionRef]) -> anyhow::Result<String> {
    use sha2::Digest;
    let data = serde_json::to_vec(&(account_id, archived, plan_for(sessions, refs)))?;
    Ok(format!("{:x}", sha2::Sha256::digest(data)))
}

pub(super) fn delete_with_review(target: &str, expected_id: Option<&str>, archived: ArchivedReferences,
    replace_review: Option<&str>, before_remove: impl FnOnce() -> anyhow::Result<()>,
) -> Result<DeleteOutcome, LifecycleError> {
    let _guard = lock();
    let config_update = crate::config::store::begin_codez_config_update()?;
    let mut accounts = load_store()?;
    let account = match expected_id {
        Some(id) => accounts.accounts.iter().find(|account| account.id == id),
        None => find(&accounts, target),
    }.cloned();
    let id = expected_id.or_else(|| account.as_ref().map(|account| account.id.as_str())).ok_or(LifecycleError::NotFound)?.to_string();
    let mut journal = load(&id)?;
    if account.is_none() && journal.is_none() && expected_id.is_some() && find(&accounts, target).is_some() {
        return Err(LifecycleError::DeleteIdentityChanged);
    }
    if journal.as_ref().is_some_and(|saved| saved.archived != archived
        || (account.is_none() && target != id && target != saved.account.name)) {
        return Err(LifecycleError::DeleteIdentityChanged);
    }
    if let Some(account) = account {
        if (expected_id.is_some() && target != id && target != account.name)
            || journal.as_ref().is_some_and(|saved| saved.backup_saved)
        {
            return Err(LifecycleError::DeleteIdentityChanged);
        }
        if config_update.current().default_profile.as_deref() == Some(account.name.as_str()) {
            return Err(LifecycleError::IsDefault(account.name));
        }
        let scope = DeleteReferenceScope::new(&account);
        if journal.is_none() || replace_review.is_some() {
            let sessions = crate::session::store::shared_cutex_session_store()?;
            let refs = checked_delete_references(&sessions, &scope, archived)?;
            if let Some(expected) = replace_review {
                let actual = review_token(&id, archived, &sessions, &refs)?;
                if expected != actual {
                    return Err(LifecycleError::DeletePlanChanged { sessions: refs, review_token: actual });
                }
            }
            let saved = journal.get_or_insert_with(|| Journal {
                backup_name: format!("{}-{}", chrono::Utc::now().format("%Y%m%dT%H%M%SZ"), account.id),
                account: account.clone(), archived, detach_plan: BTreeMap::new(), detached_sessions: Vec::new(),
                ready_to_remove: false, backup_saved: false, global_config_changed: false, quick_state_changed: false,
            });
            saved.detach_plan = plan_for(&sessions, &refs);
            save(saved)?;
        }
        let saved = journal.as_mut().expect("deletion planned");
        let detached = detach_or_refuse(&scope, archived, &saved.detach_plan)?;
        saved.account = account.clone();
        saved.detached_sessions.extend(detached);
        saved.detached_sessions.sort();
        saved.detached_sessions.dedup();
        save(saved)?;

        // Finish anything keyed by name while this account still owns its name.
        config_update.commit_then(|config| Ok(remove_global_profile_references(config, &account.name)), |changed| {
            saved.global_config_changed |= changed;
            let mut quick_state = load_quick_state();
            if remove_profile_references(&mut quick_state, &account.name) {
                save_quick_state(&quick_state)?;
                saved.quick_state_changed = true;
            }
            saved.ready_to_remove = true;
            save(saved)?;
            before_remove()?;
            let path = crate::session::store::cutex_sessions_path()?;
            crate::session::store::with_locked_session_rows(&path, |rows| {
                let refs = scope.references(rows.committed());
                if refs.iter().any(|reference| reference.configured || reference.lifecycle != "retired" || reference.identity_ambiguous)
                    || !covers_references(&saved.detach_plan, rows.committed(), &refs) {
                    return Err(LifecycleError::InUse(refs).into());
                }
                fence_removed_account(&crate::config::paths::config_dir()?, &scope)?;
                accounts.accounts.retain(|candidate| candidate.id != account.id);
                if accounts.active_account_id.as_deref() == Some(account.id.as_str()) {
                    accounts.active_account_id = accounts.accounts.first().map(|next| next.id.clone());
                }
                save_store(&accounts)
            })
        }).map_err(|error| match error.downcast::<LifecycleError>() {
            Ok(error) => error,
            Err(error) => LifecycleError::Store(error),
        })?;
    } else {
        drop(config_update);
    }
    let mut journal = journal.filter(|saved| saved.ready_to_remove).ok_or(LifecycleError::NotFound)?;
    let backup = crate::config::paths::config_dir()?.join(DELETED_PROFILES_DIR).join(&journal.backup_name);
    let (backup_path, backup_error) = if journal.backup_saved {
        (Some(backup), None)
    } else {
        crate::profiles::avatar::remove_default(&journal.account.id);
        if let Err(error) = crate::profiles::stored_keys::purge(&journal.account.id) {
            eprintln!("profile delete: stored key of {} not removed: {error:#}", journal.account.id);
        }
        match move_to_deleted(&journal.account, &backup) {
            Ok(()) => {
                journal.backup_saved = true;
                save(&journal)?;
                (Some(backup), None)
            }
            Err(error) => (None, Some(format!("{error:#}"))),
        }
    };
    Ok(DeleteOutcome {
        removed: journal.account,
        backup_path,
        backup_error,
        references: ProfileReferenceChanges {
            quick_state_changed: journal.quick_state_changed,
            global_config_changed: journal.global_config_changed,
            session_keys: journal.detached_sessions.clone(),
        },
        detached_sessions: journal.detached_sessions,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::{archive::commit_restore, model::CutexSessionArchiveState, store};

    fn account() -> StoredAccount {
        create_profile(&NewProfile {name:"resume-delete".into(), kind:NewProfileKind::Claude,
            preset:None, base_url:None, model:None, api_key:None}).unwrap()
    }

    #[test]
    fn own_removal_fence_does_not_hide_an_earlier_owner_of_the_name() {
        let _home = super::super::tests::TestHome::new();
        let home = crate::config::paths::config_dir().unwrap();
        let original = account();
        fence_removed_account(&home, &DeleteReferenceScope::new(&original)).unwrap();
        assert!(!name_fenced_by_other_removal(&original.id, &original.name).unwrap());
        delete_profile_by_id(&original.id).unwrap();

        let replacement = account();
        assert!(name_fenced_by_other_removal(&replacement.id, &replacement.name).unwrap());
        fence_removed_account(&home, &DeleteReferenceScope::new(&replacement)).unwrap();
        assert!(name_fenced_by_other_removal(&replacement.id, &replacement.name).unwrap());
    }

    #[test]
    fn detach_delete_resumes_after_account_save_fails_without_rewriting_restored_session() {
        let home = super::super::tests::TestHome::new();
        let account = account();
        let id = "cutex.detach-delete-recovery";
        let mut row = CutexSessionRecord::new(id.into(), None, crate::platform::host::current_host_name(),
            home.root().display().to_string(), Some(account.name.clone())).unwrap();
        row.archive_state = CutexSessionArchiveState::Retired;
        row.retired_at = Some("2026-01-01T00:00:00Z".into());
        let mut sessions = CutexSessionStore::default();
        sessions.sessions.insert(id.into(), row);
        store::save_cutex_session_store(&sessions).unwrap();
        let failure = delete_using(&account.id, Some(&account.id), ArchivedReferences::Detach,
            || anyhow::bail!("injected account store failure")).unwrap_err();
        assert!(failure.to_string().contains("injected account store failure"));
        let detached = store::shared_session_row(id).unwrap().unwrap();
        assert!(detached.profile.is_none());
        assert!(crate::profiles::store::account_by_id(&account.id).unwrap().is_some());
        let saved = load(&account.id).unwrap().unwrap();
        assert_eq!(saved.detached_sessions, [id]);
        let mut before = CutexSessionStore::default();
        before.sessions.insert(id.into(), (*detached).clone());
        let mut after = before.clone();
        let row = after.sessions.get_mut(id).unwrap();
        commit_restore(row, before.sessions[id].durable_revision(), "2026-01-02T00:00:00Z".into()).unwrap();
        store::save_cutex_session_record(&before, &after, id).unwrap();
        let restored = store::shared_session_row(id).unwrap().unwrap();
        let outcome = delete_profile_reviewed(&account.id, &account.id, ArchivedReferences::Detach).unwrap();
        assert_eq!(outcome.detached_sessions, [id]);
        assert_eq!(*store::shared_session_row(id).unwrap().unwrap(), *restored);
        assert!(crate::profiles::store::account_by_id(&account.id).unwrap().is_none());
    }

    #[test]
    fn deleted_account_backup_can_be_retried_by_stable_id() {
        let _home = super::super::tests::TestHome::new();
        let account = account();
        let root = crate::config::paths::config_dir().unwrap().join(DELETED_PROFILES_DIR);
        std::fs::write(&root, "block backup directory").unwrap();
        let outcome = delete_profile_by_id(&account.id).unwrap();
        assert!(outcome.backup_path.is_none());
        assert!(outcome.backup_error.is_some());
        assert!(crate::profiles::store::account_by_id(&account.id).unwrap().is_none());
        let saved = load(&account.id).unwrap().unwrap();
        assert!(saved.ready_to_remove && !saved.backup_saved);
        std::fs::remove_file(&root).unwrap();
        let replay = delete_profile_by_id(&account.id).unwrap();
        assert_eq!(replay.backup_path.unwrap(), root.join(saved.backup_name));
        assert!(replay.backup_error.is_none());
    }
}

#[cfg(test)]
mod astra_review {
    use super::*;
    use crate::profiles::lifecycle::tests::TestHome;
    use crate::session::{store, model::CutexSessionArchiveState};
    fn make()->StoredAccount {
        create_profile(&NewProfile {name:"previous-name".into(),kind:NewProfileKind::Claude,preset:None,base_url:None,model:None,api_key:None}).unwrap()
    }
    fn interrupt(account:&StoredAccount) {
        let failure=delete_using(&account.id,Some(&account.id),ArchivedReferences::Detach,||anyhow::bail!("test-injected")).unwrap_err();
        assert!(failure.to_string().contains("test-injected"));
    }
    #[test]
    fn backup_must_describe_account_at_removal() {
        let _home=TestHome::new();
        let account=make();
        interrupt(&account);
        let mut s=load_store().unwrap();
        s.accounts.iter_mut().find(|a|a.id==account.id).unwrap().plan_label=Some("changed since interruption".into());
        save_store(&s).unwrap();
        let outcome=delete_profile_reviewed(&account.id,&account.id,ArchivedReferences::Detach).unwrap();
        let backup:StoredAccount=serde_json::from_slice(&std::fs::read(outcome.backup_path.unwrap().join("profile.json")).unwrap()).unwrap();
        assert_eq!(backup.plan_label.as_deref(), Some("changed since interruption"));
    }
    #[test]
    fn renamed_after_interruption_then_name_reused() {
        let _home=TestHome::new();
        let account=make();
        interrupt(&account);
        rename_profile(&account.id,"current-name").unwrap();
        let replacement=make();
        let retry=delete_profile_reviewed(&account.id,&account.id,ArchivedReferences::Detach);
        assert!(crate::profiles::store::account_by_id(&replacement.id).unwrap().is_some());
        assert!(retry.is_ok(),"cannot resume by id after rename and old name reused: {:?}",retry.err());
    }
    #[test]
    fn detach_must_not_clear_later_binding() {
        let home=TestHome::new();
        let account=make();
        let id="cutex.rebound";
        let mut row=CutexSessionRecord::new(id.into(),None,crate::platform::host::current_host_name(),home.root().display().to_string(),Some(account.name.clone())).unwrap();
        row.archive_state=CutexSessionArchiveState::Retired;
        row.retired_at=Some("2026-11-01T00:00:00Z".into());
        let mut rows=store::load_cutex_session_store().unwrap();
        rows.sessions.insert(id.into(),row);
        store::save_cutex_session_store(&rows).unwrap();
        interrupt(&account);
        let mut rows=store::load_cutex_session_store().unwrap();
        let row=rows.sessions.get_mut(id).unwrap();
        assert!(row.profile.is_none());
        let rev=row.durable_revision();
        crate::session::archive::commit_restore(row,rev,"2026-11-02T00:00:00Z".into()).unwrap();
        row.profile=Some(account.name.clone());
        row.bump_durable_revision().unwrap();
        crate::session::archive::commit_retire(row,row.durable_revision(),row.runtime_generation,true,"2026-11-03T00:00:00Z".into()).unwrap();
        store::save_cutex_session_store(&rows).unwrap();
        let result=delete_profile_reviewed(&account.id,&account.id,ArchivedReferences::Detach);
        assert!(store::shared_session_row(id).unwrap().unwrap().profile.is_some(),"retry removed a new binding, success={}",result.is_ok());
        let Err(LifecycleError::DeletePlanChanged { sessions, review_token }) = result else {
            panic!("the owner must be able to review the changed binding");
        };
        assert_eq!(sessions[0].cutex_session_id, id);
        let confirmed = delete_profile_with_updated_review(&account.id, &account.id, ArchivedReferences::Detach, &review_token).unwrap();
        assert_eq!(confirmed.detached_sessions, [id]);
    }
}

#[cfg(test)]
#[test]
fn astra_review_new_binding_before_account_commit() {
    use crate::session::{store, service};
    let home=crate::profiles::lifecycle::tests::TestHome::new();
    let account=create_profile(&NewProfile {name:"binding-target".into(),kind:NewProfileKind::Claude,preset:None,base_url:None,model:None,api_key:None}).unwrap();
    let id="cutex.active-concurrent";
    let row=CutexSessionRecord::new(id.into(),None,crate::platform::host::current_host_name(),home.root().display().to_string(),None).unwrap();
    let mut rows=store::load_cutex_session_store().unwrap();
    rows.sessions.insert(id.into(),row);
    store::save_cutex_session_store(&rows).unwrap();
    let outcome=delete_using(&account.id,Some(&account.id),ArchivedReferences::Refuse,||{
        let mut rows=store::load_cutex_session_store()?;
        let rev=rows.sessions[id].durable_revision();
        let profile=crate::profiles::store::account_by_id(&account.id)?.unwrap();
        service::set_cutex_session_profile_by_key_with_expected_revision(&mut rows,id,Some(profile.name),rev)?;
        service::persist_cutex_session_store_and_im_record(&rows,id)
    });
    assert!(store::shared_session_row(id).unwrap().unwrap().profile.as_deref()==Some(account.name.as_str()));
    assert!(crate::profiles::store::account_by_id(&account.id).unwrap().is_some(),"account removed despite committed active binding, success={}",outcome.is_ok());
}

#[cfg(test)]
#[test]
fn deletion_fence_rejects_session_binding_prepared_before_account_removal() {
    use crate::session::store;
    let home = crate::profiles::lifecycle::tests::TestHome::new();
    let account = create_profile(&NewProfile { name: "stale-binding".into(), kind: NewProfileKind::Claude,
        preset: None, base_url: None, model: None, api_key: None }).unwrap();
    let id = "cutex.stale-binding";
    let row = CutexSessionRecord::new(id.into(), None, crate::platform::host::current_host_name(),
        home.root().display().to_string(), None).unwrap();
    let path = store::cutex_sessions_path().unwrap();
    store::with_locked_session_rows(&path, |rows| {
        rows.insert_session(id, row.clone());
        rows.commit().map(drop)
    }).unwrap();
    let mut pending = row;
    pending.profile = Some(account.name.clone());
    delete_profile_by_id(&account.id).unwrap();
    let error = store::with_locked_session_rows(&path, |rows| {
        rows.insert_session(id, pending.clone());
        rows.commit().map(drop)
    }).unwrap_err();
    assert!(format!("{error:#}").contains("selected account was removed"));
    assert!(store::shared_session_row(id).unwrap().unwrap().profile.is_none());
    pending.host_id = "unrelated-host-for-fixture".into();
    store::with_locked_session_rows(&path, |rows| {
        rows.insert_session(id, pending);
        rows.commit().map(drop)
    }).unwrap();
}

#[cfg(test)]
#[test]
fn astra_review_active_workflow_with_exact_id_must_block_delete() {
    use crate::session::{store,model::SessionCreatedBy};
    let home=crate::profiles::lifecycle::tests::TestHome::new();
    let account=create_profile(&NewProfile {name:"workflow-target".into(),kind:NewProfileKind::Claude,preset:None,base_url:None,model:None,api_key:None}).unwrap();
    let id="cutex.active-workflow";
    let mut row=CutexSessionRecord::new(id.into(),None,crate::platform::host::current_host_name(),home.root().display().to_string(),Some(account.id.clone())).unwrap();
    row.created_by=Some(SessionCreatedBy::System);
    row.agent_enabled=false;
    row.profile_binding=Some(crate::profiles::runtime_variants::plan(&account,None).unwrap().binding(None,None,None));
    assert_eq!(row.workflow_profile_id(),Some(&account.id));
    assert!(row.is_active());
    let mut rows=store::load_cutex_session_store().unwrap();
    rows.sessions.insert(id.into(),row);
    store::save_cutex_session_store(&rows).unwrap();
    let result=delete_profile_by_id(&account.id);
    let row=store::shared_session_row(id).unwrap().unwrap();
    assert_eq!(row.workflow_profile_id(),Some(&account.id));
    assert!(crate::profiles::store::account_by_id(&account.id).unwrap().is_some(),"deleted account with active workflow binding, success={}",result.is_ok());
}
