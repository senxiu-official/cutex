//! Accounts/profile store persistence helpers.

use std::fs;
use std::path::Path;

use anyhow::Context;

use crate::config::atomic::write_pretty_json_atomic;
use crate::config::paths::accounts_path;
use crate::profiles::model::AccountsStore;
use crate::profiles::model::StoredAccount;
use crate::profiles::model::STORE_VERSION;

pub fn save_store(store: &AccountsStore) -> anyhow::Result<()> {
    let path = accounts_path()?;
    write_pretty_json_atomic(&path, store, "accounts file")
}

/// Read profile names from any version that uses the accounts array. Profile
/// options and credentials are not deserialized.
pub(crate) fn read_profile_names() -> anyhow::Result<Vec<String>> {
    #[derive(serde::Deserialize)]
    struct Name {
        name: String,
    }
    #[derive(serde::Deserialize)]
    struct Names {
        accounts: Vec<Name>,
    }

    let path = accounts_path()?;
    let input = match fs::File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error).context("profile store could not be opened"),
    };
    let names: Names = serde_json::from_reader(std::io::BufReader::new(input))
        .with_context(|| format!("Failed to parse accounts file: {}", path.display()))?;
    Ok(names.accounts.into_iter().map(|account| account.name).collect())
}

/// Read the current selection and account IDs in store order without loading
/// the profile options or credential references of unrelated accounts.
#[derive(Default)]
pub(crate) struct AccountSelection {
    pub ids: Vec<String>,
    pub active_id: Option<String>,
}

pub(crate) fn read_account_selection() -> anyhow::Result<AccountSelection> {
    #[derive(serde::Deserialize)]
    struct Id {
        id: String,
    }
    #[derive(serde::Deserialize)]
    struct Selection {
        version: u32,
        accounts: Vec<Id>,
        active_account_id: Option<String>,
    }

    let path = accounts_path()?;
    let input = match fs::File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(AccountSelection::default());
        }
        Err(error) => return Err(error).context("profile store could not be opened"),
    };
    let selection: Selection = serde_json::from_reader(std::io::BufReader::new(input))
        .with_context(|| format!("Failed to parse accounts file: {}", path.display()))?;
    anyhow::ensure!(selection.version >= STORE_VERSION,
        "accounts file version {} must be migrated by the cutex CLI first", selection.version);
    Ok(AccountSelection {
        ids: selection.accounts.into_iter().map(|account| account.id).collect(),
        active_id: selection.active_account_id,
    })
}

pub fn canonicalize_store(
    mut store: AccountsStore,
    mut detect_source: impl FnMut(&StoredAccount) -> Option<String>,
) -> AccountsStore {
    if store.version != STORE_VERSION {
        store.version = STORE_VERSION;
    }
    for account in &mut store.accounts {
        if account.source.is_none() {
            account.source = detect_source(account);
        }
    }
    let active_exists = store.active_account_id.as_ref().is_some_and(|active_id| {
        store
            .accounts
            .iter()
            .any(|account| account.id.as_str() == active_id.as_str())
    });
    if !active_exists {
        store.active_account_id = store.accounts.first().map(|account| account.id.clone());
    }
    store
}

pub fn backup_legacy_accounts_file(accounts_file_path: &Path) -> anyhow::Result<()> {
    let backup_path = accounts_file_path.with_file_name("accounts.v2.backup.json");
    if backup_path.exists() {
        return Ok(());
    }
    fs::copy(accounts_file_path, &backup_path).with_context(|| {
        format!(
            "Failed to create legacy accounts backup {} -> {}",
            accounts_file_path.display(),
            backup_path.display()
        )
    })?;
    Ok(())
}

// r290 P13: a preflight needs one profile, not another materialized AccountsStore.
// Accounts are config JSON; scan the array through serde while retaining only
// the first matching row. The existing writer still loads its authoritative
// store under the lifecycle lock before committing any changes.
pub fn account_by_key(profile: &str) -> anyhow::Result<Option<StoredAccount>> {
    read_matching_account(ProfileMatch { key: profile, exact_id: false })
}

/// A verified workflow id must never match the display name of another row.
pub fn account_by_id(id: &str) -> anyhow::Result<Option<StoredAccount>> {
    read_matching_account(ProfileMatch { key: id, exact_id: true })
}

fn read_matching_account(selection: ProfileMatch<'_>) -> anyhow::Result<Option<StoredAccount>> {
    read_matching_account_at(&accounts_path()?, selection)
}

pub(crate) fn account_reference_exists_at(path: &Path, reference: &str, exact_id: bool) -> anyhow::Result<bool> {
    Ok(read_matching_account_at(path, ProfileMatch { key: reference, exact_id })?.is_some())
}

fn read_matching_account_at(path: &Path, selection: ProfileMatch<'_>) -> anyhow::Result<Option<StoredAccount>> {
    crate::management::v2::feature_profiles::require_agent_id(selection.key)?;
    use serde::de::DeserializeSeed;
    let file = match fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).context("profile store could not be opened"),
    };
    let mut input = serde_json::Deserializer::from_reader(std::io::BufReader::new(file));
    let (version, account) = selection
        .deserialize(&mut input)
        .with_context(|| format!("Failed to parse accounts file: {}", path.display()))?;
    input.end().context("trailing data in accounts file")?;
    anyhow::ensure!(
        version >= STORE_VERSION,
        "accounts file version {} must be migrated by the cutex CLI first",
        version
    );
    Ok(account)
}

#[derive(Clone, Copy)]
struct ProfileMatch<'a> {
    key: &'a str,
    exact_id: bool,
}
struct AccountMatch<'a>(ProfileMatch<'a>);
impl<'de> serde::de::DeserializeSeed<'de> for ProfileMatch<'_> {
    type Value = (u32, Option<StoredAccount>);
    fn deserialize<D: serde::Deserializer<'de>>(self, input: D) -> Result<Self::Value, D::Error> {
        input.deserialize_map(self)
    }
}
impl<'de> serde::de::Visitor<'de> for ProfileMatch<'_> {
    type Value = (u32, Option<StoredAccount>);
    fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("a profile store object")
    }
    fn visit_map<M: serde::de::MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
        use serde::de::{Error, IgnoredAny};
        let (mut version, mut account, mut active_seen) = (None, None, false);
        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                "version" => {
                    if version.is_some() {
                        return Err(M::Error::duplicate_field("version"));
                    }
                    version = Some(map.next_value::<u32>()?);
                }
                "accounts" => {
                    if account.is_some() {
                        return Err(M::Error::duplicate_field("accounts"));
                    }
                    account = Some(map.next_value_seed(AccountMatch(self))?);
                }
                "active_account_id" => {
                    if active_seen {
                        return Err(M::Error::duplicate_field("active_account_id"));
                    }
                    active_seen = true;
                    let _ = map.next_value::<Option<String>>()?;
                }
                _ => {
                    let _ = map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok((
            version.ok_or_else(|| M::Error::missing_field("version"))?,
            account.ok_or_else(|| M::Error::missing_field("accounts"))?,
        ))
    }
}
impl<'de> serde::de::DeserializeSeed<'de> for AccountMatch<'_> {
    type Value = Option<StoredAccount>;
    fn deserialize<D: serde::Deserializer<'de>>(self, input: D) -> Result<Self::Value, D::Error> {
        input.deserialize_seq(self)
    }
}
impl<'de> serde::de::Visitor<'de> for AccountMatch<'_> {
    type Value = Option<StoredAccount>;
    fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("a profile array")
    }
    fn visit_seq<S: serde::de::SeqAccess<'de>>(self, mut rows: S) -> Result<Self::Value, S::Error> {
        let mut found = None;
        while let Some(account) = rows.next_element::<StoredAccount>()? {
            if found.is_none() && (account.id == self.0.key || (!self.0.exact_id && account.name == self.0.key)) {
                found = Some(account);
            }
        }
        Ok(found)
    }
}

#[cfg(test)]
mod keyed_tests {
    use super::*;
    #[test]
    fn context_preflight_keyed_lookup_is_read_only_strict_and_matches_id_or_name() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        assert!(account_by_key("missing").unwrap().is_none());
        let rows: Vec<StoredAccount> = (0..128)
            .map(|n| {
                serde_json::from_value(serde_json::json!({
                    "id":format!("id-{n}"),"name":format!("profile-{n}")
                }))
                .unwrap()
            })
            .collect();
        let mut store = AccountsStore {
            accounts: rows,
            ..Default::default()
        };
        save_store(&store).unwrap();
        let path = accounts_path().unwrap();
        let before = fs::read(&path).unwrap();
        assert_eq!(
            account_by_key("id-127").unwrap().unwrap().name,
            "profile-127"
        );
        assert_eq!(account_by_key("profile-0").unwrap().unwrap().id, "id-0");
        assert!(account_by_key("missing").unwrap().is_none());
        assert_eq!(fs::read(&path).unwrap(), before);
        let mut reused = store.clone();
        reused.accounts[0].name = "id-127".into();
        save_store(&reused).unwrap();
        assert_eq!(account_by_id("id-127").unwrap().unwrap().name, "profile-127");
        reused.accounts.pop();
        save_store(&reused).unwrap();
        assert!(account_by_id("id-127").unwrap().is_none());
        store.version = STORE_VERSION - 1;
        save_store(&store).unwrap();
        assert!(account_by_key("id-0").is_err());
        let collision = crate::agent_names::check_profile_collision("PROFILE-0", || Ok(Vec::new())).unwrap_err();
        assert_eq!(collision.downcast_ref::<crate::agent_names::NameError>().unwrap().code, "name_is_profile");
        fs::write(
            &path,
            format!("{} trailing", String::from_utf8(before.clone()).unwrap()),
        )
        .unwrap();
        assert!(account_by_key("id-0").is_err());
        assert!(crate::agent_names::check_profile_collision("profile-0", || Ok(Vec::new())).is_ok());
        // A malformed later row must not be hidden by an earlier match.
        fs::write(
            &path,
            format!(
                r#"{{"version":3,"accounts":[{},{{"id":4}}]}}"#,
                serde_json::to_string(&store.accounts[0]).unwrap()
            ),
        )
        .unwrap();
        assert!(account_by_key("id-0").is_err());
    }
}
