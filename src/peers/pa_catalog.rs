//! Narrow owner-pair catalog used to evaluate a remote shard of PA scope rules.
use super::{
    store::{Peer, Store},
    Error, Result,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Entry {
    pub name: String,
    pub director: crate::personal_assistants::Seat,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    epoch: String,
    destination_instance_id: String,
    after: Option<String>,
    digest: Option<String>,
}

pub(crate) fn page(store: &Store, peer: &Peer, body: Value) -> Result<Value> {
    let q: Query = serde_json::from_value(body)?;
    if q.destination_instance_id != super::instance_id() || q.after.is_some() != q.digest.is_some()
    {
        return Err(Error::new("invalid_request", 400));
    }
    let check =
        || store.with(|state| super::pa_scope::current_pair(state, peer, &q.epoch).map(|_| ()));
    check()?;
    let all = crate::personal_assistants::project_scope::export_catalog()?;
    let digest = crate::asks::sha256_hex(&serde_json::to_vec(&all)?);
    if q.digest.is_some_and(|old| old != digest) {
        return Err(Error::new("catalog_changed", 409));
    }
    let mut iter = all
        .into_iter()
        .filter(|(id, _)| q.after.as_ref().is_none_or(|after| id > after));
    let items: BTreeMap<_, _> = iter.by_ref().take(128).collect();
    let next = iter.next().and_then(|_| items.keys().next_back().cloned());
    check()?;
    Ok(
        json!({"instanceId":q.destination_instance_id,"epoch":q.epoch,"items":items,"digest":digest,"next":next}),
    )
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FolderQuery {
    epoch: String,
    catalog_instance_id: String,
    group_id: String,
    member_instance_id: String,
    revision: Option<u64>,
    after: Option<String>,
}

/// Resolve only one configured folder's members on the requested destination.
pub(crate) fn folder_page(store: &Store, peer: &Peer, body: Value) -> Result<Value> {
    let q: FolderQuery = serde_json::from_value(body)?;
    if q.catalog_instance_id != super::instance_id()
        || q.group_id.is_empty()
        || q.group_id.len() > 100
        || q.member_instance_id.is_empty()
        || q.member_instance_id.len() > 100
        || q.after.is_some() != q.revision.is_some()
    {
        return Err(Error::new("invalid_request", 400));
    }
    let check =
        || store.with(|state| super::pa_scope::current_pair(state, peer, &q.epoch).map(|_| ()));
    check()?;
    let snapshot = crate::personal_assistants::Store::open_default()?.project_folders()?;
    if q.revision.is_some_and(|r| r != snapshot.revision) {
        return Err(Error::new("catalog_changed", 409));
    }
    let folder = snapshot.folders.iter().find(|f| f.id == q.group_id);
    let mut selected = folder
        .into_iter()
        .flat_map(|f| f.members.iter())
        .filter(|r| {
            r.instance_id == q.member_instance_id
                && q.after.as_ref().is_none_or(|a| r.project_id > *a)
        })
        .map(|r| &r.project_id);
    let projects: Vec<_> = selected.by_ref().take(128).collect();
    let next = selected.next().and_then(|_| projects.last().copied());
    check()?;
    Ok(
        json!({"catalogInstanceId":q.catalog_instance_id,"epoch":q.epoch,"groupId":q.group_id,
        "memberInstanceId":q.member_instance_id,"revision":snapshot.revision,"exists":folder.is_some(),
        "projects":projects,"next":next}),
    )
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FolderPage {
    catalog_instance_id: String,
    member_instance_id: String,
    epoch: String,
    group_id: String,
    revision: u64,
    exists: bool,
    projects: Vec<String>,
    next: Option<String>,
}

pub(crate) fn folder_members(
    store: &Store,
    catalog: &Peer,
    group: &str,
    destination: &str,
) -> Result<(u64, Option<std::collections::BTreeSet<String>>)> {
    let epoch = catalog
        .owner_pair_epoch
        .as_deref()
        .ok_or_else(|| Error::new("owner_pair_mismatch", 403))?;
    let check =
        || store.with(|state| super::pa_scope::current_pair(state, catalog, epoch).map(|_| ()));
    check()?;
    let result = collect_folder(&catalog.peer_id, epoch, group, destination, |body| {
        let reply = super::client::call(store, catalog, "POST", "/peer/v1/pa/folder", Some(&body))?;
        serde_json::from_value(reply).map_err(|_| Error::new("invalid_response", 502))
    })?;
    check()?;
    Ok(result)
}

fn collect_folder(
    catalog: &str,
    epoch: &str,
    group: &str,
    destination: &str,
    mut fetch: impl FnMut(Value) -> Result<FolderPage>,
) -> Result<(u64, Option<std::collections::BTreeSet<String>>)> {
    let mut members = std::collections::BTreeSet::new();
    let mut revision = None;
    let mut after: Option<String> = None;
    loop {
        let page = fetch(
            json!({"epoch":epoch,"catalogInstanceId":catalog,"groupId":group,
            "memberInstanceId":destination,"revision":revision,"after":after}),
        )?;
        if page.epoch != epoch
            || page.catalog_instance_id != catalog
            || page.group_id != group
            || page.member_instance_id != destination
            || revision.is_some_and(|r| r != page.revision)
            || page.projects.len() > 128
            || members.len() + page.projects.len() > 16384
            || page.projects.windows(2).any(|pair| pair[0] >= pair[1])
            || page.projects.iter().any(|p| {
                crate::agent_management::ProjectId::new(p).is_err()
                    || after.as_ref().is_some_and(|last| p <= last)
            })
            || page
                .next
                .as_ref()
                .is_some_and(|next| Some(next) != page.projects.last())
            || (!page.exists
                && (after.is_some() || !page.projects.is_empty() || page.next.is_some()))
        {
            return Err(Error::new("catalog_changed", 409));
        }
        members.extend(page.projects);
        let Some(next) = page.next else {
            return Ok((page.revision, page.exists.then_some(members)));
        };
        after = Some(next);
        revision = Some(page.revision);
    }
}

#[cfg(test)]
mod folder_tests {
    use super::*;

    #[test]
    fn folder_pages_bind_versions_and_preserve_missing_vs_empty() {
        let read = |version, exists, projects: Vec<&str>, next: Option<&str>| FolderPage {
            catalog_instance_id: "b".into(),
            member_instance_id: "a".into(),
            epoch: "pair".into(),
            group_id: "g".into(),
            revision: version,
            exists,
            projects: projects.into_iter().map(str::to_owned).collect(),
            next: next.map(str::to_owned),
        };
        for exists in [false, true] {
            let (_, members) =
                collect_folder("b", "pair", "g", "a", |_| Ok(read(3, exists, vec![], None)))
                    .unwrap();
            assert_eq!(members.is_some(), exists);
        }
        for second in [3, 4] {
            let result = collect_folder("b", "pair", "g", "a", |q| {
                if q["after"].is_null() {
                    Ok(read(3, true, vec!["p"], Some("p")))
                } else {
                    assert_eq!(q["after"], "p");
                    assert_eq!(q["revision"], 3);
                    Ok(read(second, true, vec!["q"], None))
                }
            });
            if second == 3 {
                assert_eq!(result.unwrap().1.unwrap().len(), 2)
            } else {
                assert!(result.is_err())
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Snapshot {
    pub digest: String,
    pub observed_at: chrono::DateTime<chrono::Utc>,
    pub(crate) items: BTreeMap<String, Entry>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Page {
    instance_id: String,
    epoch: String,
    items: BTreeMap<String, Entry>,
    digest: String,
    next: Option<String>,
}

pub(crate) fn refresh(store: &Store, peer: &Peer) -> Result<()> {
    let Some(epoch) = peer.owner_pair_epoch.as_deref() else {
        return Ok(());
    };
    if !peer.owner_pair_confirmed
        || !peer
            .negotiated_features
            .iter()
            .any(|s| s == super::pa_scope::FEATURE)
        || peer
            .pa_catalog
            .as_ref()
            .is_some_and(|s| (0..30).contains(&(chrono::Utc::now() - s.observed_at).num_seconds()))
    {
        return Ok(());
    }
    if !crate::personal_assistants::Store::present()? {
        return Ok(());
    }
    let pa = crate::personal_assistants::Store::open_default()?;
    if pa.list("", 1)?.is_empty() {
        return Ok(());
    }
    let mut items = BTreeMap::new();
    let mut digest: Option<String> = None;
    let mut after: Option<String> = None;
    loop {
        let body = json!({"epoch":epoch,"destinationInstanceId":peer.peer_id,"after":after,"digest":digest});
        let page: Page = serde_json::from_value(super::client::call(
            store,
            peer,
            "POST",
            "/peer/v1/pa/catalog",
            Some(&body),
        )?)?;
        if page.instance_id != peer.peer_id
            || page.epoch != epoch
            || page.digest.len() != 64
            || digest.as_ref().is_some_and(|old| old != &page.digest)
            || page.items.len() > 128
            || page.items.keys().any(|id| {
                after.as_ref().is_some_and(|a| id <= a)
                    || crate::agent_management::ProjectId::new(id).is_err()
            })
            || page
                .next
                .as_ref()
                .is_some_and(|n| page.items.keys().next_back() != Some(n))
        {
            return Err(Error::new("catalog_changed", 409));
        }
        items.extend(page.items);
        after = page.next;
        digest = Some(page.digest);
        if after.is_none() {
            break;
        }
        if items.len() > 16384 {
            return Err(Error::new("catalog_capacity_exceeded", 409));
        }
    }
    let digest = digest.ok_or_else(|| Error::new("catalog_changed", 409))?;
    if crate::asks::sha256_hex(&serde_json::to_vec(&items)?) != digest {
        return Err(Error::new("catalog_changed", 409));
    }
    store.with(|state| {
        let current = super::pa_scope::current_pair(state, peer, epoch)?;
        if current.pa_catalog != peer.pa_catalog {
            return Ok(());
        }
        current.pa_catalog = Some(Snapshot {
            digest,
            observed_at: chrono::Utc::now(),
            items,
        });
        Ok(())
    })
}
